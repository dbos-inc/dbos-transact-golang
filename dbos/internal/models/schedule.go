package models

import (
	"encoding/json"
	"time"

	"github.com/robfig/cron/v3"
)

type ScheduleStatus string

const (
	ScheduleStatusActive ScheduleStatus = "ACTIVE"
	ScheduleStatusPaused ScheduleStatus = "PAUSED"
)

type WorkflowSchedule struct {
	ScheduleID        string          `json:"schedule_id"`
	ScheduleName      string          `json:"schedule_name"`
	WorkflowName      string          `json:"workflow_name"`
	WorkflowClassName string          `json:"workflow_class_name,omitempty"`
	Schedule          string          `json:"schedule"`
	Status            ScheduleStatus  `json:"status"`
	Context           json.RawMessage `json:"context,omitempty"`
	LastFiredAt       *time.Time      `json:"last_fired_at,omitempty"`
	AutomaticBackfill bool            `json:"automatic_backfill"`
	CronTimezone      string          `json:"cron_timezone,omitempty"`
	QueueName         string          `json:"queue_name,omitempty"`
	ApplicationName   string          `json:"application_name,omitempty"`
	ShardKey          string          `json:"shard_key,omitempty"`
	ObjectName        string          `json:"object_name,omitempty"`         // The durable object type the scheduled method runs on
	ObjectID          string          `json:"object_id,omitempty"`           // The ID of the durable object the scheduled method runs on
	QueuePartitionKey string          `json:"queue_partition_key,omitempty"` // The queue partition the schedule's runs are enqueued under
}

// ScheduledWorkflowInput's docs live on its public alias in dbos/aliases.go.
type ScheduledWorkflowInput struct {
	ScheduledTime time.Time       `json:"scheduled_time"`
	Context       json.RawMessage `json:"context,omitempty"`
}

// NewScheduleCronParser returns the cron parser used for DBOS schedules.
func NewScheduleCronParser() cron.Parser {
	return cron.NewParser(cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
}
