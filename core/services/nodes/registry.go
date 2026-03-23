package nodes

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/mudler/xlog"
	"gorm.io/gorm"
)

// BackendNode represents a remote worker node.
// Workers are generic — they don't have a fixed backend type.
// The SmartRouter dynamically installs backends via NATS backend.install events.
type BackendNode struct {
	ID            string    `gorm:"primaryKey;size:36" json:"id"`
	Name          string    `gorm:"uniqueIndex;size:255" json:"name"`
	Address       string    `gorm:"size:255" json:"address"`             // host:port for gRPC
	HTTPAddress   string    `gorm:"size:255" json:"http_address"`        // host:port for HTTP file transfer
	Status        string    `gorm:"size:32;default:registering" json:"status"` // registering, healthy, unhealthy, draining
	TokenHash     string    `gorm:"size:64" json:"-"`                    // SHA-256 of registration token
	LastHeartbeat time.Time `json:"last_heartbeat"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// NodeModel tracks which models are loaded on which nodes.
type NodeModel struct {
	ID        string    `gorm:"primaryKey;size:36" json:"id"`
	NodeID    string    `gorm:"index;size:36" json:"node_id"`
	ModelName string    `gorm:"index;size:255" json:"model_name"`
	State     string    `gorm:"size:32;default:idle" json:"state"` // loading, loaded, unloading, idle
	InFlight  int       `json:"in_flight"`                         // number of active requests
	LastUsed  time.Time `json:"last_used"`
	LoadingBy string    `gorm:"size:36" json:"loading_by,omitempty"` // frontend ID that triggered loading
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// NodeRegistry manages backend node registration and lookup in PostgreSQL.
type NodeRegistry struct {
	db *gorm.DB
}

// NewNodeRegistry creates a NodeRegistry and auto-migrates the schema.
func NewNodeRegistry(db *gorm.DB) (*NodeRegistry, error) {
	if err := db.AutoMigrate(&BackendNode{}, &NodeModel{}); err != nil {
		return nil, fmt.Errorf("migrating node tables: %w", err)
	}
	return &NodeRegistry{db: db}, nil
}

// Register adds or updates a backend node.
func (r *NodeRegistry) Register(node *BackendNode) error {
	node.Status = "healthy"
	node.LastHeartbeat = time.Now()

	// Try to find existing node by name
	var existing BackendNode
	err := r.db.Where("name = ?", node.Name).First(&existing).Error
	if err == nil {
		// Update existing node
		node.ID = existing.ID
		if err := r.db.Model(&existing).Updates(node).Error; err != nil {
			return fmt.Errorf("updating node %s: %w", node.Name, err)
		}
		// Clear stale model records — the node restarted and has nothing loaded
		if err := r.db.Where("node_id = ?", existing.ID).Delete(&NodeModel{}).Error; err != nil {
			xlog.Warn("Failed to clear stale model records on re-register", "node", node.Name, "error", err)
		}
	} else {
		// Create new node
		if node.ID == "" {
			node.ID = uuid.New().String()
		}
		if err := r.db.Create(node).Error; err != nil {
			return fmt.Errorf("creating node %s: %w", node.Name, err)
		}
	}

	xlog.Info("Node registered", "name", node.Name, "address", node.Address)
	return nil
}

// Deregister removes a backend node and its model associations.
func (r *NodeRegistry) Deregister(nodeID string) error {
	tx := r.db.Begin()
	if err := tx.Where("node_id = ?", nodeID).Delete(&NodeModel{}).Error; err != nil {
		tx.Rollback()
		return fmt.Errorf("deleting node models for %s: %w", nodeID, err)
	}
	if err := tx.Where("id = ?", nodeID).Delete(&BackendNode{}).Error; err != nil {
		tx.Rollback()
		return fmt.Errorf("deleting node %s: %w", nodeID, err)
	}
	return tx.Commit().Error
}

// Heartbeat updates the heartbeat timestamp and status for a node.
func (r *NodeRegistry) Heartbeat(nodeID string) error {
	result := r.db.Model(&BackendNode{}).Where("id = ?", nodeID).Updates(map[string]any{
		"last_heartbeat": time.Now(),
		"status":         "healthy",
	})
	if result.Error != nil {
		return fmt.Errorf("heartbeat for %s: %w", nodeID, result.Error)
	}
	if result.RowsAffected == 0 {
		return fmt.Errorf("node %s not found", nodeID)
	}
	return nil
}

// List returns all registered nodes.
func (r *NodeRegistry) List() ([]BackendNode, error) {
	var nodes []BackendNode
	if err := r.db.Order("name").Find(&nodes).Error; err != nil {
		return nil, fmt.Errorf("listing nodes: %w", err)
	}
	return nodes, nil
}

// Get returns a single node by ID.
func (r *NodeRegistry) Get(nodeID string) (*BackendNode, error) {
	var node BackendNode
	if err := r.db.First(&node, "id = ?", nodeID).Error; err != nil {
		return nil, fmt.Errorf("getting node %s: %w", nodeID, err)
	}
	return &node, nil
}

// GetByName returns a single node by name.
func (r *NodeRegistry) GetByName(name string) (*BackendNode, error) {
	var node BackendNode
	if err := r.db.First(&node, "name = ?", name).Error; err != nil {
		return nil, fmt.Errorf("getting node by name %s: %w", name, err)
	}
	return &node, nil
}

// MarkUnhealthy sets a node status to unhealthy.
func (r *NodeRegistry) MarkUnhealthy(nodeID string) error {
	return r.db.Model(&BackendNode{}).Where("id = ?", nodeID).
		Update("status", "unhealthy").Error
}

// MarkDraining sets a node status to draining (no new requests).
func (r *NodeRegistry) MarkDraining(nodeID string) error {
	return r.db.Model(&BackendNode{}).Where("id = ?", nodeID).
		Update("status", "draining").Error
}

// FindStaleNodes returns nodes that haven't sent a heartbeat within the given threshold.
func (r *NodeRegistry) FindStaleNodes(threshold time.Duration) ([]BackendNode, error) {
	var nodes []BackendNode
	cutoff := time.Now().Add(-threshold)
	if err := r.db.Where("last_heartbeat < ? AND status != ?", cutoff, "unhealthy").
		Find(&nodes).Error; err != nil {
		return nil, fmt.Errorf("finding stale nodes: %w", err)
	}
	return nodes, nil
}

// --- NodeModel operations ---

// SetNodeModel records that a model is loaded on a node.
func (r *NodeRegistry) SetNodeModel(nodeID, modelName, state string) error {
	nm := &NodeModel{
		ID:        uuid.New().String(),
		NodeID:    nodeID,
		ModelName: modelName,
		State:     state,
		LastUsed:  time.Now(),
	}
	result := r.db.Where("node_id = ? AND model_name = ?", nodeID, modelName).
		Assign(nm).FirstOrCreate(nm)
	return result.Error
}

// RemoveNodeModel removes a model association from a node.
func (r *NodeRegistry) RemoveNodeModel(nodeID, modelName string) error {
	return r.db.Where("node_id = ? AND model_name = ?", nodeID, modelName).
		Delete(&NodeModel{}).Error
}

// FindNodesWithModel returns nodes that have the given model loaded.
func (r *NodeRegistry) FindNodesWithModel(modelName string) ([]BackendNode, error) {
	var nodes []BackendNode
	if err := r.db.Joins("JOIN node_models ON node_models.node_id = backend_nodes.id").
		Where("node_models.model_name = ? AND node_models.state = ? AND backend_nodes.status = ?",
			modelName, "loaded", "healthy").
		Order("node_models.in_flight ASC").
		Find(&nodes).Error; err != nil {
		return nil, fmt.Errorf("finding nodes with model %s: %w", modelName, err)
	}
	return nodes, nil
}

// FindLeastLoadedNode returns the healthy node with the fewest in-flight requests.
func (r *NodeRegistry) FindLeastLoadedNode() (*BackendNode, error) {
	var node BackendNode
	query := r.db.Where("status = ?", "healthy")
	// Order by total in-flight across all models on the node
	subquery := r.db.Model(&NodeModel{}).
		Select("node_id, COALESCE(SUM(in_flight), 0) as total_inflight").
		Group("node_id")

	err := query.Joins("LEFT JOIN (?) AS load ON load.node_id = backend_nodes.id", subquery).
		Order("COALESCE(load.total_inflight, 0) ASC").
		First(&node).Error
	if err != nil {
		return nil, fmt.Errorf("finding least loaded node: %w", err)
	}
	return &node, nil
}

// FindIdleNode returns a healthy node with zero in-flight requests and zero loaded models.
// Used by the scheduler to prefer truly idle nodes for new backend assignments.
func (r *NodeRegistry) FindIdleNode() (*BackendNode, error) {
	var node BackendNode
	loadedModels := r.db.Model(&NodeModel{}).
		Select("node_id").
		Where("state = ?", "loaded").
		Group("node_id")
	err := r.db.Where("status = ? AND id NOT IN (?)", "healthy", loadedModels).
		First(&node).Error
	if err != nil {
		return nil, err
	}
	return &node, nil
}

// IncrementInFlight atomically increments the in-flight counter for a model on a node.
func (r *NodeRegistry) IncrementInFlight(nodeID, modelName string) error {
	return r.db.Model(&NodeModel{}).
		Where("node_id = ? AND model_name = ?", nodeID, modelName).
		UpdateColumn("in_flight", gorm.Expr("in_flight + 1")).
		UpdateColumn("last_used", time.Now()).Error
}

// DecrementInFlight atomically decrements the in-flight counter for a model on a node.
func (r *NodeRegistry) DecrementInFlight(nodeID, modelName string) error {
	return r.db.Model(&NodeModel{}).
		Where("node_id = ? AND model_name = ? AND in_flight > 0", nodeID, modelName).
		UpdateColumn("in_flight", gorm.Expr("in_flight - 1")).Error
}

// GetNodeModels returns all models loaded on a given node.
func (r *NodeRegistry) GetNodeModels(nodeID string) ([]NodeModel, error) {
	var models []NodeModel
	if err := r.db.Where("node_id = ?", nodeID).Find(&models).Error; err != nil {
		return nil, fmt.Errorf("getting models for node %s: %w", nodeID, err)
	}
	return models, nil
}

// ListAllLoadedModels returns all models that are loaded on healthy nodes.
// Used by DistributedModelStore.Range() to discover models not in local cache.
func (r *NodeRegistry) ListAllLoadedModels() ([]NodeModel, error) {
	var models []NodeModel
	err := r.db.Joins("JOIN backend_nodes ON backend_nodes.id = node_models.node_id").
		Where("node_models.state = ? AND backend_nodes.status = ?", "loaded", "healthy").
		Find(&models).Error
	if err != nil {
		return nil, fmt.Errorf("listing all loaded models: %w", err)
	}
	return models, nil
}

// FindNodeForModel returns the first healthy node that has the given model loaded.
// Returns the node and true if found, nil and false otherwise.
func (r *NodeRegistry) FindNodeForModel(modelName string) (*BackendNode, bool) {
	nodes, err := r.FindNodesWithModel(modelName)
	if err != nil || len(nodes) == 0 {
		return nil, false
	}
	return &nodes[0], true
}

// FindLRUModel returns the least-recently-used model on a node.
func (r *NodeRegistry) FindLRUModel(nodeID string) (*NodeModel, error) {
	var nm NodeModel
	err := r.db.Where("node_id = ? AND state = ? AND in_flight = 0", nodeID, "loaded").
		Order("last_used ASC").First(&nm).Error
	if err != nil {
		return nil, fmt.Errorf("finding LRU model on node %s: %w", nodeID, err)
	}
	return &nm, nil
}
