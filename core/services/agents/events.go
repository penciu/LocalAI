package agents

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/mudler/LocalAI/core/services/messaging"
	"github.com/mudler/xlog"
	"github.com/nats-io/nats.go"
)

// AgentEvent is the NATS message payload for agent SSE events.
type AgentEvent struct {
	AgentName string `json:"agent_name"`
	UserID    string `json:"user_id"`
	EventType string `json:"event_type"` // "message", "status", "error", "observable"
	Sender    string `json:"sender,omitempty"`
	Content   string `json:"content,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	Metadata  string `json:"metadata,omitempty"` // JSON metadata
	Timestamp int64  `json:"timestamp"`
}

// AgentExecuteEvent is the NATS message payload for agent execution requests.
type AgentExecuteEvent struct {
	AgentName  string `json:"agent_name"`
	UserID     string `json:"user_id"`
	Message    string `json:"message"`
	MessageID  string `json:"message_id"`
	Background bool   `json:"background"` // background mode (no SSE connection)
}

// AgentCancelEvent is the NATS message payload for cancelling agent execution.
type AgentCancelEvent struct {
	AgentName string `json:"agent_name"`
	UserID    string `json:"user_id"`
}

// EventBridge bridges agent events between NATS and SSE connections.
// It enables cross-instance SSE: user connects to Frontend 1, agent runs on Frontend 2.
type EventBridge struct {
	nats       *messaging.Client
	store      *AgentStore
	instanceID string

	// Cancel registry for running agent executions
	cancelRegistry sync.Map // "agentName:userID" -> context.CancelFunc
}

// NewEventBridge creates a new EventBridge.
func NewEventBridge(nc *messaging.Client, store *AgentStore, instanceID string) *EventBridge {
	return &EventBridge{
		nats:       nc,
		store:      store,
		instanceID: instanceID,
	}
}

// PublishEvent publishes an agent event to NATS for SSE bridging.
func (b *EventBridge) PublishEvent(agentName, userID string, evt AgentEvent) error {
	evt.Timestamp = time.Now().UnixNano()
	subject := messaging.SubjectAgentEvents(agentName, userID)
	return b.nats.Publish(subject, evt)
}

// PublishMessage publishes a chat message event and persists it.
func (b *EventBridge) PublishMessage(agentName, userID, sender, content, messageID string) error {
	// Persist to database
	if b.store != nil {
		b.store.AppendMessage(&ConversationRecord{
			AgentName: agentName,
			UserID:    userID,
			Sender:    sender,
			Content:   content,
			CreatedAt: time.Now(),
		})
	}

	return b.PublishEvent(agentName, userID, AgentEvent{
		AgentName: agentName,
		UserID:    userID,
		EventType: "message",
		Sender:    sender,
		Content:   content,
		MessageID: messageID,
	})
}

// PublishStatus publishes a status event (processing, completed, error).
func (b *EventBridge) PublishStatus(agentName, userID, status string) error {
	return b.PublishEvent(agentName, userID, AgentEvent{
		AgentName: agentName,
		UserID:    userID,
		EventType: "status",
		Content:   status,
	})
}

// SubscribeEvents subscribes to agent events for a specific agent+user.
func (b *EventBridge) SubscribeEvents(agentName, userID string, handler func(AgentEvent)) (*nats.Subscription, error) {
	subject := messaging.SubjectAgentEvents(agentName, userID)
	return b.nats.Subscribe(subject, func(data []byte) {
		var evt AgentEvent
		if json.Unmarshal(data, &evt) == nil {
			handler(evt)
		}
	})
}

// EnqueueExecution publishes an agent execution request to NATS for distributed processing.
func (b *EventBridge) EnqueueExecution(evt AgentExecuteEvent) error {
	subject := messaging.SubjectAgentExecute
	if evt.Background {
		subject = messaging.SubjectAgentExecuteBG
	}
	return b.nats.Publish(subject, evt)
}

// CancelExecution publishes a cancel event and also checks the local registry.
func (b *EventBridge) CancelExecution(agentName, userID string) error {
	// Try local cancel first
	key := agentName + ":" + userID
	if fn, ok := b.cancelRegistry.LoadAndDelete(key); ok {
		fn.(context.CancelFunc)()
		xlog.Info("Cancelled agent execution locally", "agent", agentName, "user", userID)
	}

	// Also publish via NATS for other instances
	return b.nats.Publish(messaging.SubjectAgentCancel(agentName), AgentCancelEvent{
		AgentName: agentName,
		UserID:    userID,
	})
}

// RegisterCancel registers a cancel function for a running agent execution.
func (b *EventBridge) RegisterCancel(agentName, userID string, cancel context.CancelFunc) {
	key := agentName + ":" + userID
	b.cancelRegistry.Store(key, cancel)
}

// DeregisterCancel removes a cancel function from the registry.
func (b *EventBridge) DeregisterCancel(agentName, userID string) {
	key := agentName + ":" + userID
	b.cancelRegistry.Delete(key)
}

// StartCancelListener subscribes to NATS cancel events (broadcast to all instances).
func (b *EventBridge) StartCancelListener() (*nats.Subscription, error) {
	return b.nats.Subscribe("agent.*.cancel", func(data []byte) {
		var evt AgentCancelEvent
		if json.Unmarshal(data, &evt) != nil {
			return
		}
		key := evt.AgentName + ":" + evt.UserID
		if fn, ok := b.cancelRegistry.LoadAndDelete(key); ok {
			fn.(context.CancelFunc)()
			xlog.Info("Cancelled agent via NATS", "agent", evt.AgentName, "user", evt.UserID)
		}
	})
}

// SSEHandler returns an Echo handler that bridges NATS agent events to SSE.
// This is the distributed version of the SSE endpoint.
func (b *EventBridge) SSEHandler() echo.HandlerFunc {
	return func(c echo.Context) error {
		agentName := c.Param("name")
		userID := c.QueryParam("user_id")
		if agentName == "" {
			return c.JSON(http.StatusBadRequest, map[string]string{"error": "agent name required"})
		}

		// Set SSE headers
		c.Response().Header().Set("Content-Type", "text/event-stream")
		c.Response().Header().Set("Cache-Control", "no-cache")
		c.Response().Header().Set("Connection", "keep-alive")
		c.Response().WriteHeader(http.StatusOK)

		flusher, ok := c.Response().Writer.(http.Flusher)
		if !ok {
			return c.JSON(http.StatusInternalServerError, map[string]string{"error": "streaming not supported"})
		}

		var mu sync.Mutex
		sendEvent := func(event string, data any) {
			jsonData, _ := json.Marshal(data)
			mu.Lock()
			defer mu.Unlock()
			fmt.Fprintf(c.Response(), "event: %s\ndata: %s\n\n", event, jsonData)
			flusher.Flush()
		}

		// Send conversation history first (replay missed events)
		if b.store != nil {
			history, err := b.store.GetConversation(agentName, userID, 100)
			if err == nil {
				for _, msg := range history {
					sendEvent("message", AgentEvent{
						AgentName: agentName,
						UserID:    userID,
						EventType: "message",
						Sender:    msg.Sender,
						Content:   msg.Content,
						Timestamp: msg.CreatedAt.UnixNano(),
					})
				}
			}
		}

		// Subscribe to live events
		sub, err := b.SubscribeEvents(agentName, userID, func(evt AgentEvent) {
			sendEvent(evt.EventType, evt)
		})
		if err != nil {
			return c.JSON(http.StatusInternalServerError, map[string]string{"error": "failed to subscribe"})
		}
		defer sub.Unsubscribe()

		// Wait for client disconnect
		<-c.Request().Context().Done()
		return nil
	}
}
