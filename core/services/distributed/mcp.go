package distributed

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

// MCPSessionRecord tracks MCP session ownership across frontends.
// Live TCP connections stay local per frontend; this table tracks metadata
// for session affinity and re-election when an owner disconnects.
type MCPSessionRecord struct {
	ID              string    `gorm:"primaryKey;size:36" json:"id"`
	ModelName       string    `gorm:"index;size:255" json:"model_name"`
	ServerName      string    `gorm:"size:255" json:"server_name"`
	ServerType      string    `gorm:"size:32" json:"server_type"` // "remote", "stdio"
	ServerURL       string    `gorm:"size:512" json:"server_url,omitempty"`
	OwnerFrontendID string    `gorm:"index;size:36" json:"owner_frontend_id"`
	Status          string    `gorm:"size:32;default:active" json:"status"` // active, disconnected
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

func (MCPSessionRecord) TableName() string { return "mcp_sessions" }

// MCPSessionStore manages MCP session metadata in PostgreSQL.
type MCPSessionStore struct {
	db *gorm.DB
}

// NewMCPSessionStore creates a new MCPSessionStore and auto-migrates.
func NewMCPSessionStore(db *gorm.DB) (*MCPSessionStore, error) {
	if err := db.AutoMigrate(&MCPSessionRecord{}); err != nil {
		return nil, fmt.Errorf("migrating mcp_sessions: %w", err)
	}
	return &MCPSessionStore{db: db}, nil
}

// Register records a session owned by this frontend.
func (s *MCPSessionStore) Register(rec *MCPSessionRecord) error {
	if rec.ID == "" {
		rec.ID = uuid.New().String()
	}
	rec.CreatedAt = time.Now()
	rec.UpdatedAt = rec.CreatedAt
	rec.Status = "active"
	return s.db.Create(rec).Error
}

// Deregister removes sessions for a model owned by a frontend.
func (s *MCPSessionStore) Deregister(modelName, frontendID string) error {
	return s.db.Where("model_name = ? AND owner_frontend_id = ?", modelName, frontendID).
		Delete(&MCPSessionRecord{}).Error
}

// FindOwner returns the frontend that owns sessions for a model.
func (s *MCPSessionStore) FindOwner(modelName string) (*MCPSessionRecord, error) {
	var rec MCPSessionRecord
	err := s.db.Where("model_name = ? AND status = ?", modelName, "active").
		First(&rec).Error
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

// ListByFrontend returns all sessions owned by a frontend.
func (s *MCPSessionStore) ListByFrontend(frontendID string) ([]MCPSessionRecord, error) {
	var recs []MCPSessionRecord
	return recs, s.db.Where("owner_frontend_id = ?", frontendID).Find(&recs).Error
}

// MarkDisconnected marks all sessions for a frontend as disconnected.
func (s *MCPSessionStore) MarkDisconnected(frontendID string) error {
	return s.db.Model(&MCPSessionRecord{}).
		Where("owner_frontend_id = ? AND status = ?", frontendID, "active").
		Update("status", "disconnected").Error
}

// CleanDisconnected removes sessions that have been disconnected longer than threshold.
func (s *MCPSessionStore) CleanDisconnected(threshold time.Duration) error {
	cutoff := time.Now().Add(-threshold)
	return s.db.Where("status = ? AND updated_at < ?", "disconnected", cutoff).
		Delete(&MCPSessionRecord{}).Error
}
