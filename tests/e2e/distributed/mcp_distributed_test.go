package distributed_test

import (
	"context"
	"time"

	"github.com/mudler/LocalAI/core/config"
	"github.com/mudler/LocalAI/core/services/distributed"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	pgdriver "gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

var _ = Describe("MCP Distributed Sessions", Label("Distributed"), func() {
	var (
		ctx         context.Context
		pgContainer *tcpostgres.PostgresContainer
		db          *gorm.DB
		mcpStore    *distributed.MCPSessionStore
	)

	BeforeEach(func() {
		ctx = context.Background()

		var err error
		pgContainer, err = tcpostgres.Run(ctx, "postgres:16-alpine",
			tcpostgres.WithDatabase("localai_mcp_dist_test"),
			tcpostgres.WithUsername("test"),
			tcpostgres.WithPassword("test"),
			testcontainers.WithWaitStrategy(
				wait.ForLog("database system is ready to accept connections").
					WithOccurrence(2).
					WithStartupTimeout(30*time.Second),
			),
		)
		Expect(err).ToNot(HaveOccurred())

		pgURL, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
		Expect(err).ToNot(HaveOccurred())

		db, err = gorm.Open(pgdriver.Open(pgURL), &gorm.Config{
			Logger: logger.Default.LogMode(logger.Silent),
		})
		Expect(err).ToNot(HaveOccurred())

		mcpStore, err = distributed.NewMCPSessionStore(db)
		Expect(err).ToNot(HaveOccurred())
	})

	AfterEach(func() {
		if pgContainer != nil {
			pgContainer.Terminate(ctx)
		}
	})

	Context("Session ownership registration", func() {
		It("should register MCP session ownership in PostgreSQL", func() {
			rec := &distributed.MCPSessionRecord{
				ModelName:       "llama3",
				ServerName:      "weather-api",
				ServerType:      "remote",
				ServerURL:       "http://mcp-weather:8080",
				OwnerFrontendID: "frontend-1",
			}
			Expect(mcpStore.Register(rec)).To(Succeed())
			Expect(rec.ID).ToNot(BeEmpty())
			Expect(rec.Status).To(Equal("active"))

			// Register a second session on same frontend
			rec2 := &distributed.MCPSessionRecord{
				ModelName:       "llama3",
				ServerName:      "code-api",
				ServerType:      "stdio",
				OwnerFrontendID: "frontend-1",
			}
			Expect(mcpStore.Register(rec2)).To(Succeed())

			// List sessions by frontend
			sessions, err := mcpStore.ListByFrontend("frontend-1")
			Expect(err).ToNot(HaveOccurred())
			Expect(sessions).To(HaveLen(2))
		})
	})

	Context("Cross-frontend session discovery", func() {
		It("should find session owner across frontends", func() {
			// Frontend-1 registers sessions
			mcpStore.Register(&distributed.MCPSessionRecord{
				ModelName: "llama3", ServerName: "s1", ServerType: "remote",
				ServerURL: "http://mcp:8080", OwnerFrontendID: "frontend-1",
			})

			// Frontend-2 queries for the owner
			owner, err := mcpStore.FindOwner("llama3")
			Expect(err).ToNot(HaveOccurred())
			Expect(owner.OwnerFrontendID).To(Equal("frontend-1"))
			Expect(owner.ServerName).To(Equal("s1"))
		})

		It("should re-elect owner when current owner disconnects", func() {
			mcpStore.Register(&distributed.MCPSessionRecord{
				ModelName: "model1", ServerName: "s1", ServerType: "remote",
				OwnerFrontendID: "f1",
			})
			mcpStore.Register(&distributed.MCPSessionRecord{
				ModelName: "model1", ServerName: "s1", ServerType: "remote",
				OwnerFrontendID: "f2",
			})

			// Mark f1 as disconnected
			Expect(mcpStore.MarkDisconnected("f1")).To(Succeed())

			// f2 should become the owner
			owner, err := mcpStore.FindOwner("model1")
			Expect(err).ToNot(HaveOccurred())
			Expect(owner.OwnerFrontendID).To(Equal("f2"))
		})

		It("should deregister sessions when frontend shuts down", func() {
			mcpStore.Register(&distributed.MCPSessionRecord{
				ModelName: "m1", ServerName: "s1", ServerType: "remote",
				OwnerFrontendID: "f1",
			})
			mcpStore.Register(&distributed.MCPSessionRecord{
				ModelName: "m1", ServerName: "s2", ServerType: "stdio",
				OwnerFrontendID: "f1",
			})

			Expect(mcpStore.Deregister("m1", "f1")).To(Succeed())

			_, err := mcpStore.FindOwner("m1")
			Expect(err).To(HaveOccurred()) // no active owner
		})

		It("should clean disconnected sessions after threshold", func() {
			rec := &distributed.MCPSessionRecord{
				ModelName: "m1", ServerName: "s1", ServerType: "remote",
				OwnerFrontendID: "stale-frontend",
			}
			mcpStore.Register(rec)

			// Mark disconnected and set updated_at to the past
			mcpStore.MarkDisconnected("stale-frontend")
			db.Model(&distributed.MCPSessionRecord{}).
				Where("owner_frontend_id = ?", "stale-frontend").
				Update("updated_at", time.Now().Add(-10*time.Minute))

			Expect(mcpStore.CleanDisconnected(5 * time.Minute)).To(Succeed())

			sessions, _ := mcpStore.ListByFrontend("stale-frontend")
			Expect(sessions).To(BeEmpty())
		})
	})

	Context("Without --distributed", func() {
		It("should skip session tracking without --distributed", func() {
			appCfg := config.NewApplicationConfig()
			Expect(appCfg.Distributed.Enabled).To(BeFalse())

			// Without distributed mode, MCP sessions are managed locally
			// per-frontend. No cross-frontend session discovery needed.
			Expect(appCfg.Distributed.NatsURL).To(BeEmpty())
		})
	})
})
