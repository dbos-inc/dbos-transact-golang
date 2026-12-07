package dbos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"
)

const conductorClientFeature = "A Client with a ConductorAPIKey"

// ConductorRequestError is a request that Conductor refused or could not relay, or that an executor failed; the Client never sends it again itself.
type ConductorRequestError struct {
	Message   string
	Code      int  // Conductor's error code; 0 for an executor's own error
	Retriable bool // Whether the same request may succeed later
}

func (e *ConductorRequestError) Error() string { return e.Message }

// newConductorClient is NewClient for a Client that reaches its application through Conductor.
func newConductorClient(ctx context.Context, config ClientConfig) (Client, error) {
	switch {
	case config.DatabaseURL != "" || config.SystemDBPool != nil || config.SQLiteSystemDB != nil:
		return nil, models.NewInitializationError("a Client takes either a ConductorAPIKey or a system database, not both")
	case config.ConductorAPIKey == "":
		return nil, models.NewInitializationError("a ConductorURL requires a ConductorAPIKey")
	case config.AppName == "":
		return nil, models.NewInitializationError("a Client with a ConductorAPIKey requires the AppName of the application it reaches")
	case config.Sharding:
		return nil, models.NewInitializationError("Sharding is not supported with a ConductorAPIKey")
	}
	factory := registeredConductorClientFactory()
	if factory == nil {
		return nil, enterpriseUnavailableError(conductorClientFeature)
	}
	conductorURL := config.ConductorURL
	if conductorURL == "" {
		conductorURL = defaultConductorURL()
	}
	logger := config.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	}
	if ctx == nil {
		ctx = context.Background()
	}
	transport, err := factory(ConductorClientOptions{
		AppName: config.AppName,
		URL:     conductorURL,
		APIKey:  config.ConductorAPIKey,
		Logger:  logger,
	})
	if err != nil {
		return nil, models.NewInitializationError(fmt.Sprintf("failed to initialize the Conductor connection: %v", err))
	}
	base, cancel := context.WithCancelCause(ctx)
	c := &dbosContext{
		ctx:                         base,
		rootCtx:                     base,
		ctxCancelFunc:               cancel,
		root:                        true,
		launched:                    &atomic.Bool{},
		launchStarted:               &atomic.Bool{},
		kafkaRegistration:           &kafkaRegistration{},
		workflowsWg:                 &sync.WaitGroup{},
		workflowRegistry:            &sync.Map{},
		workflowCustomNametoFQN:     &sync.Map{},
		activeExecutions:            &sync.Map{},
		dataSources:                 &dataSourceRegistry{},
		workflowScheduler:           cron.New(cron.WithSeconds()),
		scheduleEntryIDs:            make(map[string]cron.EntryID),
		scheduleInstalledSignatures: make(map[string]scheduleSignature),
		config: &Config{
			AppName:      config.AppName,
			Logger:       logger,
			Serializer:   config.Serializer,
			ConductorURL: conductorURL,
			ExecutorID:   "local",
			isClient:     true,
		},
		logger:          logger,
		serializer:      config.Serializer,
		executorID:      "local",
		conductorClient: transport,
	}
	if err := c.CheckConnection(c); err != nil {
		if shutdownErr := transport.Shutdown(5 * time.Second); shutdownErr != nil {
			logger.Warn("Failed to stop the Conductor connection", "error", shutdownErr)
		}
		cancel(err)
		return nil, err
	}
	return c, nil
}

// conductorRefusal is the error of an operation a Client cannot carry through Conductor.
func conductorRefusal(operation string) error {
	return models.NewInvalidOptionError(fmt.Sprintf("%s is not supported on a Client that reaches its application through Conductor", operation))
}

// conductorShardKeys is the shard key bound on c for each workflow ID, "" where none is.
func (c *dbosContext) conductorShardKeys(workflowIDs []string) []string {
	keys := make([]string, len(workflowIDs))
	for i, id := range workflowIDs {
		keys[i] = sysdb.BoundShardKey(c, id)
	}
	return keys
}

// listThroughConductor lists workflows as stored; IDs all bound to shard keys narrow the listing to those keys.
func (c *dbosContext) listThroughConductor(ctx context.Context, input sysdb.ListWorkflowsDBInput) ([]WorkflowStatus, error) {
	if len(input.WorkflowIDs) > 0 && input.ShardKeys == nil {
		keys := c.conductorShardKeys(input.WorkflowIDs)
		if !slices.Contains(keys, "") {
			slices.Sort(keys)
			input.ShardKeys = slices.Compact(keys)
		}
	}
	return c.conductorClient.ListWorkflows(ctx, ConductorListInput{
		WorkflowIDs:        input.WorkflowIDs,
		WorkflowName:       input.WorkflowName,
		QueueName:          input.QueueName,
		QueuesOnly:         input.QueuesOnly,
		WorkflowIDPrefix:   input.WorkflowIDPrefix,
		AuthenticatedUser:  input.AuthenticatedUser,
		StartTime:          input.StartTime,
		EndTime:            input.EndTime,
		Status:             input.Status,
		ApplicationVersion: input.ApplicationVersion,
		ExecutorIDs:        input.ExecutorIDs,
		ForkedFrom:         input.ForkedFrom,
		ParentWorkflowID:   input.ParentWorkflowID,
		CompletedAfter:     input.CompletedAfter,
		CompletedBefore:    input.CompletedBefore,
		DequeuedAfter:      input.DequeuedAfter,
		DequeuedBefore:     input.DequeuedBefore,
		WasForkedFrom:      input.WasForkedFrom,
		IsFork:             input.IsFork,
		HasParent:          input.HasParent,
		Attributes:         input.Attributes,
		ScheduleName:       input.ScheduleName,
		ApplicationName:    input.ApplicationName,
		ShardKeys:          input.ShardKeys,
		ParentShardKeys:    input.ParentShardKeys,
		Limit:              input.Limit,
		Offset:             input.Offset,
		SortDesc:           input.SortDesc,
		LoadInput:          input.LoadInput,
		LoadOutput:         input.LoadOutput,
	})
}

func (c *dbosContext) CheckConnection(_ Client) error {
	if host, _ := c.boundWorkflow(); host != nil {
		return refusedInWorkflowBody("checkConnection")
	}
	if c.conductorClient != nil {
		return c.conductorClient.CheckConnection(c)
	}
	return c.systemDB.Pool().Ping(c)
}

// CheckConnection fails unless ctx reaches its system database, or for a Client created with a
// ConductorAPIKey, Conductor. Call it outside a workflow body, or from a step.
func CheckConnection(ctx Client) error {
	if ctx == nil {
		return fmt.Errorf("ctx cannot be nil")
	}
	return ctx.CheckConnection(ctx)
}
