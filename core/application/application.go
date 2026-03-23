package application

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/mudler/LocalAI/core/config"
	mcpTools "github.com/mudler/LocalAI/core/http/endpoints/mcp"
	"github.com/mudler/LocalAI/core/services"
	"github.com/mudler/LocalAI/core/services/agents"
	"github.com/mudler/LocalAI/core/services/distributed"
	"github.com/mudler/LocalAI/core/services/jobs"
	"github.com/mudler/LocalAI/core/services/messaging"
	"github.com/mudler/LocalAI/core/services/nodes"
	"github.com/mudler/LocalAI/core/services/storage"
	"github.com/mudler/LocalAI/core/templates"
	"github.com/mudler/LocalAI/pkg/model"
	"github.com/mudler/xlog"
	"gorm.io/gorm"
)

type Application struct {
	backendLoader      *config.ModelConfigLoader
	modelLoader        *model.ModelLoader
	applicationConfig  *config.ApplicationConfig
	startupConfig      *config.ApplicationConfig // Stores original config from env vars (before file loading)
	templatesEvaluator *templates.Evaluator
	galleryService     *services.GalleryService
	agentJobService    *services.AgentJobService
	agentPoolService   atomic.Pointer[services.AgentPoolService]
	authDB             *gorm.DB
	watchdogMutex      sync.Mutex
	watchdogStop       chan bool
	p2pMutex           sync.Mutex
	p2pCtx             context.Context
	p2pCancel          context.CancelFunc
	agentJobMutex      sync.Mutex

	// Distributed mode services (nil when not in distributed mode)
	natsClient     *messaging.Client
	objectStore    storage.ObjectStore
	nodeRegistry   *nodes.NodeRegistry
	smartRouter    *nodes.SmartRouter
	healthMon      *nodes.HealthMonitor
	jobStore       *jobs.JobStore
	jobDispatcher  *jobs.Dispatcher
	agentStore     *agents.AgentStore
	agentBridge    *agents.EventBridge
	distStores     *distributed.Stores
	fileManager    *storage.FileManager
}

func newApplication(appConfig *config.ApplicationConfig) *Application {
	ml := model.NewModelLoader(appConfig.SystemState)

	// Close MCP sessions when a model is unloaded (watchdog eviction, manual shutdown, etc.)
	ml.OnModelUnload(func(modelName string) {
		mcpTools.CloseMCPSessions(modelName)
	})

	return &Application{
		backendLoader:      config.NewModelConfigLoader(appConfig.SystemState.Model.ModelsPath),
		modelLoader:        ml,
		applicationConfig:  appConfig,
		templatesEvaluator: templates.NewEvaluator(appConfig.SystemState.Model.ModelsPath),
	}
}

func (a *Application) ModelConfigLoader() *config.ModelConfigLoader {
	return a.backendLoader
}

func (a *Application) ModelLoader() *model.ModelLoader {
	return a.modelLoader
}

func (a *Application) ApplicationConfig() *config.ApplicationConfig {
	return a.applicationConfig
}

func (a *Application) TemplatesEvaluator() *templates.Evaluator {
	return a.templatesEvaluator
}

func (a *Application) GalleryService() *services.GalleryService {
	return a.galleryService
}

func (a *Application) AgentJobService() *services.AgentJobService {
	return a.agentJobService
}

func (a *Application) AgentPoolService() *services.AgentPoolService {
	return a.agentPoolService.Load()
}

// AuthDB returns the auth database connection, or nil if auth is not enabled.
func (a *Application) AuthDB() *gorm.DB {
	return a.authDB
}

// StartupConfig returns the original startup configuration (from env vars, before file loading)
func (a *Application) StartupConfig() *config.ApplicationConfig {
	return a.startupConfig
}

// NatsClient returns the NATS messaging client, or nil if not in distributed mode.
func (a *Application) NatsClient() *messaging.Client {
	return a.natsClient
}

// ObjectStore returns the object storage backend, or nil if not in distributed mode.
func (a *Application) ObjectStore() storage.ObjectStore {
	return a.objectStore
}

// NodeRegistry returns the node registry, or nil if not in distributed mode.
func (a *Application) NodeRegistry() *nodes.NodeRegistry {
	return a.nodeRegistry
}

// SmartRouter returns the smart router, or nil if not in distributed mode.
func (a *Application) SmartRouter() *nodes.SmartRouter {
	return a.smartRouter
}

// JobStore returns the distributed job store, or nil if not in distributed mode.
func (a *Application) JobStore() *jobs.JobStore {
	return a.jobStore
}

// JobDispatcher returns the distributed job dispatcher, or nil if not in distributed mode.
func (a *Application) JobDispatcher() *jobs.Dispatcher {
	return a.jobDispatcher
}

// AgentStore returns the distributed agent store, or nil if not in distributed mode.
func (a *Application) AgentStore() *agents.AgentStore {
	return a.agentStore
}

// AgentEventBridge returns the agent event bridge, or nil if not in distributed mode.
func (a *Application) AgentEventBridge() *agents.EventBridge {
	return a.agentBridge
}

// DistributedStores returns the Phase 4 distributed stores, or nil if not in distributed mode.
func (a *Application) DistributedStores() *distributed.Stores {
	return a.distStores
}

// FileManager returns the file manager for object storage, or nil if not in distributed mode.
func (a *Application) FileManager() *storage.FileManager {
	return a.fileManager
}

// IsDistributed returns true if the application is running in distributed mode.
func (a *Application) IsDistributed() bool {
	return a.applicationConfig.Distributed.Enabled
}

// InstanceID returns the unique identifier for this frontend instance.
func (a *Application) InstanceID() string {
	return a.applicationConfig.Distributed.InstanceID
}

func (a *Application) start() error {
	galleryService := services.NewGalleryService(a.ApplicationConfig(), a.ModelLoader())
	err := galleryService.Start(a.ApplicationConfig().Context, a.ModelConfigLoader(), a.ApplicationConfig().SystemState)
	if err != nil {
		return err
	}

	a.galleryService = galleryService

	// Initialize agent job service (Start() is deferred to after distributed wiring)
	agentJobService := services.NewAgentJobService(
		a.ApplicationConfig(),
		a.ModelLoader(),
		a.ModelConfigLoader(),
		a.TemplatesEvaluator(),
	)

	a.agentJobService = agentJobService

	return nil
}

// StartAgentPool initializes and starts the agent pool service (LocalAGI integration).
// This must be called after the HTTP server is listening, because backends like
// PostgreSQL need to call the embeddings API during collection initialization.
func (a *Application) StartAgentPool() {
	if !a.applicationConfig.AgentPool.Enabled {
		return
	}
	aps, err := services.NewAgentPoolService(a.applicationConfig)
	if err != nil {
		xlog.Error("Failed to create agent pool service", "error", err)
		return
	}
	if a.authDB != nil {
		aps.SetAuthDB(a.authDB)
	}
	if a.distStores != nil && a.distStores.Skills != nil {
		aps.SetSkillStore(a.distStores.Skills)
	}
	if err := aps.Start(a.applicationConfig.Context); err != nil {
		xlog.Error("Failed to start agent pool", "error", err)
		return
	}

	// Wire per-user scoped services so collections, skills, and jobs are isolated per user
	usm := services.NewUserServicesManager(
		aps.UserStorage(),
		a.applicationConfig,
		a.modelLoader,
		a.backendLoader,
		a.templatesEvaluator,
	)
	aps.SetUserServicesManager(usm)

	a.agentPoolService.Store(aps)
}
