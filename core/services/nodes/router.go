package nodes

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	grpc "github.com/mudler/LocalAI/pkg/grpc"
	pb "github.com/mudler/LocalAI/pkg/grpc/proto"
	"github.com/mudler/LocalAI/core/services/storage"
	"github.com/mudler/xlog"
)

// SmartRouter routes inference requests to the best available backend node.
// It uses the NodeRegistry (PostgreSQL) for routing decisions.
type SmartRouter struct {
	registry      *NodeRegistry
	unloader      *RemoteUnloaderAdapter // optional, for NATS-driven load/unload
	fileStager    FileStager             // optional, for distributed file transfer
	galleriesJSON string                 // backend gallery config for dynamic installation
}

// NewSmartRouter creates a new SmartRouter backed by the given NodeRegistry.
func NewSmartRouter(registry *NodeRegistry) *SmartRouter {
	return &SmartRouter{registry: registry}
}

// SetUnloader sets the remote unloader for NATS-driven model lifecycle.
func (r *SmartRouter) SetUnloader(u *RemoteUnloaderAdapter) {
	r.unloader = u
}

// SetFileStager sets the file stager for distributed file transfer.
func (r *SmartRouter) SetFileStager(fs FileStager) {
	r.fileStager = fs
}

// SetGalleriesJSON sets the backend gallery config for dynamic backend installation.
func (r *SmartRouter) SetGalleriesJSON(g string) { r.galleriesJSON = g }

// RouteResult contains the routing decision.
type RouteResult struct {
	Node    *BackendNode
	Client  grpc.Backend
	Release func() // Must be called when the request is done (decrements in-flight)
}

// Route finds the best node for the given model and backend type.
// It tries:
// 1. Nodes that already have the model loaded (least loaded first) — verified via gRPC health check
// 2. Idle-first scheduling: pick an idle node, then fall back to least-loaded.
//    Sends backend.install via NATS to ensure the right backend is running.
// Returns a RouteResult with a release function that must be called when done.
//
// modelID is the logical model identifier used for DB tracking (e.g. "qwen_qwen3.5-0.8b").
// modelName is the model file path used for gRPC LoadModel (e.g. "llama-cpp/models/Qwen_...gguf").
// When modelID is empty, modelName is used for both purposes (backward compat).
func (r *SmartRouter) Route(ctx context.Context, modelID, modelName, backendType string, modelOpts *pb.ModelOptions, parallel bool) (*RouteResult, error) {
	// Use modelID for DB tracking; fall back to modelName if empty
	trackingKey := modelID
	if trackingKey == "" {
		trackingKey = modelName
	}

	// Step 1: Find nodes that already have this model loaded
	nodes, err := r.registry.FindNodesWithModel(trackingKey)
	if err == nil && len(nodes) > 0 {
		// Pick the least loaded among them
		node := r.pickLeastLoaded(nodes)
		if node != nil {
			// Verify the backend process is actually running via gRPC health check
			client := grpc.NewClient(node.Address, false, nil, false)
			checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			if ok, _ := client.HealthCheck(checkCtx); !ok {
				// Stale — clear and fall through to Step 2
				xlog.Warn("Backend not reachable for cached model, falling through to reload",
					"node", node.Name, "model", modelName)
				r.registry.RemoveNodeModel(node.ID, trackingKey)
			} else {
				// Node is alive, use it
				if err := r.registry.IncrementInFlight(node.ID, trackingKey); err != nil {
					xlog.Warn("Failed to increment in-flight", "node", node.Name, "model", trackingKey, "error", err)
				}
				grpcClient := r.buildClient(node, parallel)
				return &RouteResult{
					Node:   node,
					Client: grpcClient,
					Release: func() {
						r.registry.DecrementInFlight(node.ID, trackingKey)
					},
				}, nil
			}
		}
	}

	// Step 2: Model not loaded anywhere — find a node and install the backend
	node, err := r.scheduleNewModel(ctx, backendType)
	if err != nil {
		return nil, fmt.Errorf("no available nodes: %w", err)
	}

	// Pre-stage model files via FileStager before loading
	if r.fileStager != nil && modelOpts != nil {
		stagedOpts, err := r.stageModelFiles(ctx, node, modelOpts)
		if err != nil {
			return nil, fmt.Errorf("staging model files for node %s: %w", node.Name, err)
		}
		modelOpts = stagedOpts
	}

	client := r.buildClient(node, parallel)

	// Load the model on this node
	if modelOpts != nil {
		xlog.Info("Loading model on remote node", "node", node.Name, "model", modelName)

		loadCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		defer cancel()

		res, err := client.LoadModel(loadCtx, modelOpts)
		if err != nil {
			return nil, fmt.Errorf("loading model %s on node %s: %w", modelName, node.Name, err)
		}
		if !res.Success {
			return nil, fmt.Errorf("loading model %s on node %s: %s", modelName, node.Name, res.Message)
		}
	}

	// Record the model as loaded on this node (use trackingKey = modelID)
	if err := r.registry.SetNodeModel(node.ID, trackingKey, "loaded"); err != nil {
		xlog.Warn("Failed to record model on node", "node", node.Name, "model", trackingKey, "error", err)
	}

	if err := r.registry.IncrementInFlight(node.ID, trackingKey); err != nil {
		xlog.Warn("Failed to increment in-flight", "node", node.Name, "model", trackingKey, "error", err)
	}

	return &RouteResult{
		Node:   node,
		Client: client,
		Release: func() {
			r.registry.DecrementInFlight(node.ID, trackingKey)
		},
	}, nil
}

// scheduleNewModel picks the best node for loading a new model.
// Strategy: idle-first, then least-loaded.
// Sends backend.install via NATS so the chosen node has the right backend running.
func (r *SmartRouter) scheduleNewModel(ctx context.Context, backendType string) (*BackendNode, error) {
	// 1. Prefer truly idle nodes (no loaded models, no in-flight)
	node, err := r.registry.FindIdleNode()
	if err != nil {
		// 2. Fall back to least-loaded node
		node, err = r.registry.FindLeastLoadedNode()
		if err != nil {
			return nil, fmt.Errorf("no healthy nodes available: %w", err)
		}
	}

	// Send backend.install — the worker installs the backend if needed and starts the gRPC process
	if err := r.installBackendOnNode(ctx, node, backendType); err != nil {
		return nil, fmt.Errorf("installing backend on node %s: %w", node.Name, err)
	}

	return node, nil
}

// installBackendOnNode sends a NATS backend.install request-reply to the node.
// The worker installs the backend from gallery (if not already installed),
// starts the gRPC process, and replies when ready.
func (r *SmartRouter) installBackendOnNode(ctx context.Context, node *BackendNode, backendType string) error {
	if r.unloader == nil {
		return fmt.Errorf("no NATS connection for backend installation")
	}

	reply, err := r.unloader.InstallBackend(node.ID, backendType, r.galleriesJSON)
	if err != nil {
		return err
	}
	if !reply.Success {
		return fmt.Errorf("worker replied with error: %s", reply.Error)
	}
	return nil
}

// buildClient creates a gRPC client for a node, optionally wrapping it with
// a FileStagingClient for transparent file transfer.
func (r *SmartRouter) buildClient(node *BackendNode, parallel bool) grpc.Backend {
	client := grpc.NewClient(node.Address, parallel, nil, false)

	// Wrap with file staging if configured
	if r.fileStager != nil {
		return NewFileStagingClient(client, r.fileStager, node.ID)
	}
	return client
}

// stageModelFiles uploads model files to S3 and tells the backend node to
// download them via the FileStager. Returns the ModelOptions with paths
// rewritten to the backend's local cache paths.
func (r *SmartRouter) stageModelFiles(ctx context.Context, node *BackendNode, opts *pb.ModelOptions) (*pb.ModelOptions, error) {
	xlog.Debug("Staging model files for remote node", "node", node.Name, "modelFile", opts.ModelFile)
	// Stage each model file path field
	type pathField struct {
		name string
		val  *string
	}
	fields := []pathField{
		{"ModelFile", &opts.ModelFile},
		{"MMProj", &opts.MMProj},
		{"LoraAdapter", &opts.LoraAdapter},
		{"DraftModel", &opts.DraftModel},
		{"CLIPModel", &opts.CLIPModel},
		{"Tokenizer", &opts.Tokenizer},
		{"AudioPath", &opts.AudioPath},
	}

	for _, f := range fields {
		if *f.val == "" {
			continue
		}
		// Skip non-existent files
		if _, err := os.Stat(*f.val); os.IsNotExist(err) {
			xlog.Debug("Skipping staging for non-existent path", "field", f.name, "path", *f.val)
			*f.val = ""
			continue
		}
		basename := filepath.Base(*f.val)
		key := storage.ModelKey(basename)
		remotePath, err := r.fileStager.EnsureRemote(ctx, node.ID, *f.val, key)
		if err != nil {
			// ModelFile is required — fail the whole operation
			if f.name == "ModelFile" {
				return nil, fmt.Errorf("staging model file: %w", err)
			}
			// Optional files: clear the path so the backend doesn't try a non-existent frontend path
			xlog.Warn("Failed to stage model file, clearing field", "field", f.name, "path", *f.val, "error", err)
			*f.val = ""
			continue
		}
		xlog.Debug("Staged model field", "field", f.name, "remotePath", remotePath)
		*f.val = remotePath
	}

	// Handle LoraAdapters (array)
	staged := opts.LoraAdapters[:0]
	for _, adapter := range opts.LoraAdapters {
		if adapter == "" {
			continue
		}
		if _, err := os.Stat(adapter); os.IsNotExist(err) {
			xlog.Debug("Skipping staging for non-existent lora adapter", "path", adapter)
			continue
		}
		basename := filepath.Base(adapter)
		key := storage.ModelKey(basename)
		remotePath, err := r.fileStager.EnsureRemote(ctx, node.ID, adapter, key)
		if err != nil {
			xlog.Warn("Failed to stage lora adapter, skipping", "path", adapter, "error", err)
			continue
		}
		staged = append(staged, remotePath)
	}
	opts.LoraAdapters = staged

	return opts, nil
}

// UnloadModel sends a NATS unload event to the node hosting the model.
// The worker process handles Free() + kill + deregister.
func (r *SmartRouter) UnloadModel(nodeID, modelName string) error {
	if r.unloader == nil {
		return fmt.Errorf("no remote unloader configured")
	}
	return r.unloader.UnloadRemoteModel(modelName)
}

// EvictLRU evicts the least-recently-used model from a node to make room.
// Returns the name of the evicted model, or empty string if nothing could be evicted.
func (r *SmartRouter) EvictLRU(nodeID string) (string, error) {
	lru, err := r.registry.FindLRUModel(nodeID)
	if err != nil {
		return "", fmt.Errorf("finding LRU model on node %s: %w", nodeID, err)
	}

	if err := r.UnloadModel(nodeID, lru.ModelName); err != nil {
		return "", err
	}
	return lru.ModelName, nil
}

// pickLeastLoaded selects the node with the fewest in-flight requests from a list.
func (r *SmartRouter) pickLeastLoaded(nodes []BackendNode) *BackendNode {
	if len(nodes) == 0 {
		return nil
	}
	// Simple: just pick the first one (they come from the DB query which can be ordered)
	return &nodes[0]
}
