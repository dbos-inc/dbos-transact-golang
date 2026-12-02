package dbos

import (
	"fmt"
	"sync"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
)

// Kafka consumers: the commercial module's integration, started at launch when a consumer is registered.

// kafkaRegistration holds the Kafka consumers and configuration of a root Context, opaque to
// core, and the integration Launch builds from them. Derived contexts share it.
type kafkaRegistration struct {
	mu          sync.Mutex
	consumers   []any
	config      any
	integration KafkaIntegration
}

// RegisterKafkaConsumer adds a Kafka consumer; refused once Launch has started.
// Launch sets launchStarted before it takes the lock to read the consumers, so a
// registration is either handed over or refused.
func (c *dbosContext) RegisterKafkaConsumer(consumer any) error {
	r := c.kafkaRegistration
	r.mu.Lock()
	defer r.mu.Unlock()
	if c.launchStarted.Load() {
		return models.NewInitializationError("Kafka consumers cannot be registered after DBOS is launched")
	}
	r.consumers = append(r.consumers, consumer)
	return nil
}

// ConfigureKafka sets the Kafka configuration; refused once Launch has started.
func (c *dbosContext) ConfigureKafka(config any) error {
	r := c.kafkaRegistration
	r.mu.Lock()
	defer r.mu.Unlock()
	if c.launchStarted.Load() {
		return models.NewInitializationError("Kafka must be configured before DBOS is launched")
	}
	r.config = config
	return nil
}

// startKafkaIntegration builds the Kafka integration from the registrations, when a consumer
// is registered, and starts it.
func (c *dbosContext) startKafkaIntegration() error {
	r := c.kafkaRegistration
	r.mu.Lock()
	consumers, config := r.consumers, r.config
	r.mu.Unlock()
	if len(consumers) == 0 {
		return nil
	}
	if err := requireEnterprise([]enterpriseFeature{messageQueueIntegrationFeature}, c.config.TransactEnterpriseKey, c.config.ConductorAPIKey, c.config.ConductorURL); err != nil {
		return err
	}
	// Only the commercial module registers consumers, and its init registers the factory.
	integration := registeredKafkaIntegrationFactory()(c, consumers, config)
	// Set before Start, so a launch failing in Start still stops what it started.
	r.mu.Lock()
	r.integration = integration
	r.mu.Unlock()
	if err := integration.Start(); err != nil {
		return models.NewInitializationError(fmt.Sprintf("failed to start the Kafka integration: %v", err))
	}
	c.logger.Debug("Kafka integration started")
	return nil
}

// stopKafkaIntegration stops the Kafka integration, if Launch started one, once: a Shutdown
// that timed out runs again.
func (c *dbosContext) stopKafkaIntegration(timeout time.Duration) {
	r := c.kafkaRegistration
	r.mu.Lock()
	integration := r.integration
	r.integration = nil
	r.mu.Unlock()
	if integration == nil {
		return
	}
	c.logger.Debug("Stopping the Kafka integration")
	integration.Stop(timeout)
}
