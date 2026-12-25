package models

import (
	"time"
)

type ListWorkflowsInput struct {
	WorkflowIDs      []string
	Status           []WorkflowStatusType
	StartTime        time.Time
	EndTime          time.Time
	Name             []string
	AppVersion       []string
	User             []string
	Limit            *int
	Offset           *int
	SortDesc         bool
	WorkflowIDPrefix []string
	LoadInput        bool
	LoadOutput       bool
	QueueName        []string
	QueuesOnly       bool
	ExecutorIDs      []string
	ForkedFrom       []string
	ParentWorkflowID []string
	DeduplicationID  []string
	CompletedAfter   time.Time
	CompletedBefore  time.Time
	DequeuedAfter    time.Time
	DequeuedBefore   time.Time
	WasForkedFrom    *bool
	IsFork           *bool
	HasParent        *bool
	Attributes       map[string]any
	ScheduleName     []string
	ApplicationName  []string
	IsDebounced      *bool
	ShardKeys        []string
	ParentShardKeys  []string
	ObjectName       []string
	ObjectID         []string

	SkipSerialization bool // Input, output and error as stored, not decoded
}

// Docs for the exported option and input types below live on their public
// aliases in dbos/aliases.go.

type ListWorkflowsOption func(*ListWorkflowsInput)

type ListSchedulesInput struct {
	Statuses             []ScheduleStatus
	WorkflowNames        []string
	ScheduleNames        []string
	ScheduleNamePrefixes []string
	ApplicationNames     []string
}

type ListSchedulesOption func(*ListSchedulesInput)

type GetWorkflowStepsInput struct {
	LoadOutput *bool
	Limit      *int
	Offset     *int
}

type GetWorkflowStepsOption func(*GetWorkflowStepsInput)

type ResumeWorkflowInput struct {
	QueueName         string
	QueuePartitionKey string
}

type ResumeWorkflowOption func(*ResumeWorkflowInput)

type RewindWorkflowInput struct {
	WorkflowID         string // Required: The UUID of the workflow to rewind
	StartStep          uint   // Optional: Step to rewind to; history from this step onwards is dropped (default: 0, the whole history)
	ApplicationVersion string // Optional: Application version to replay under (keeps the recorded one if empty)
	QueueName          string // Optional: Queue to re-enqueue the rewound workflow on (defaults to the internal queue)
	QueuePartitionKey  string // Optional: Partition key when re-enqueueing onto a partitioned queue
	DataSources        []any  // Optional: *dbos.DataSource values (models cannot import dbos) whose checkpoints to drop
	KeepMessages       bool   // Optional: mark messages the dropped steps took as unread again, and keep unread ones (default: delete both)
}

type RewindWorkflowOption func(*RewindWorkflowInput)

type CancelWorkflowInput struct {
	CancelChildren bool
}

type CancelWorkflowOption func(*CancelWorkflowInput)

type ForkWorkflowInput struct {
	OriginalWorkflowID  string            // Required: The UUID of the original workflow to fork from
	ForkedWorkflowID    string            // Optional: Custom workflow ID for the forked workflow (auto-generated if empty)
	StartStep           uint              // Optional: Step to start the forked workflow from (default: 0)
	ApplicationVersion  string            // Optional: Application version for the forked workflow (inherits from original if empty)
	QueueName           string            // Optional: Queue to enqueue the forked workflow on (inherits from original if empty, else the internal queue)
	QueuePartitionKey   string            // Optional: Partition key to enqueue the forked workflow under (inherits from original if empty)
	Timeout             time.Duration     // Optional: Timeout for the forked workflow (inherits from original if zero)
	ReplacementChildren map[string]string // Optional: maps original child workflow IDs to replacement IDs.
}

type GetWorkflowAggregatesInput struct {
	GroupByStatus             bool
	GroupByName               bool
	GroupByQueueName          bool
	GroupByExecutorID         bool
	GroupByApplicationVersion bool
	GroupByApplicationName    bool
	GroupByObjectName         bool

	// Select* flags choose which aggregates to compute. At least one must be true.
	// MinCreatedAt is an epoch-ms timestamp; the latency fields are in milliseconds.
	SelectCount             bool
	SelectMinCreatedAt      bool
	SelectMaxQueueWaitMs    bool
	SelectMaxTotalLatencyMs bool

	// When non-zero, groups results by created_at time bucket of this size.
	TimeBucketSize time.Duration

	// Filters
	Status             []WorkflowStatusType
	StartTime          time.Time
	EndTime            time.Time
	CompletedAfter     time.Time
	CompletedBefore    time.Time
	DequeuedAfter      time.Time
	DequeuedBefore     time.Time
	Name               []string
	ApplicationVersion []string
	ExecutorID         []string
	QueueName          []string
	WorkflowIDPrefix   []string
	WorkflowIDs        []string
	AuthenticatedUser  []string
	ForkedFrom         []string
	ParentWorkflowID   []string
	ApplicationName    []string
	ObjectName         []string
	ObjectID           []string
	WasForkedFrom      *bool
	IsFork             *bool
	HasParent          *bool

	Attributes map[string]any
}

type GetStepAggregatesInput struct {
	GroupByFunctionName bool
	GroupByStatus       bool

	SelectCount         bool
	SelectMaxDurationMs bool

	// When non-zero, groups results by completed_at time bucket of this size.
	TimeBucketSize time.Duration

	// Filters
	Status           []string
	FunctionName     []string
	WorkflowIDPrefix []string
	CompletedAfter   time.Time
	CompletedBefore  time.Time
	ApplicationName  []string
}

type StepInfo struct {
	StepID          int       `json:"function_id"`                 // The sequential ID of the step within the workflow
	StepName        string    `json:"function_name"`               // The name of the step function
	Output          any       `json:"output,omitempty"`            // The output returned by the step (if any)
	Error           error     `json:"error,omitempty"`             // The error returned by the step (if any)
	ChildWorkflowID string    `json:"child_workflow_id,omitempty"` // The ID of a child workflow spawned by this step (if applicable)
	ChildShardKey   string    `json:"child_shard_key,omitempty"`   // That child workflow's shard key; empty on an unsharded system database
	StartedAt       time.Time `json:"started_at,omitzero"`         // When the step execution started
	CompletedAt     time.Time `json:"completed_at,omitzero"`       // When the step execution completed
}

// AlertHandler is a function that handles alerts received from DBOS Conductor.
type AlertHandler func(name string, message string, metadata map[string]string)

type SetWorkflowAttributesInput struct {
	Merge bool
}

type SetWorkflowAttributesOption func(*SetWorkflowAttributesInput)

// EnqueueSerializedInput is an enqueue whose input arrives already serialized.
type EnqueueSerializedInput struct {
	Input            *string
	Serialization    string
	ParentWorkflowID string
	ParentShardKey   string
	CreatorXID       string // Empty draws a fresh one
}

type DeduplicationPolicy int

const (
	DeduplicationPolicyReject DeduplicationPolicy = iota
	DeduplicationPolicyReturnExisting
)

type WorkflowIDReusePolicy int

const (
	WorkflowIDReusePolicyReturnExisting WorkflowIDReusePolicy = iota
	WorkflowIDReusePolicyReject
)

type EnqueueOptions struct {
	WorkflowName        string
	WorkflowID          string
	WorkflowIDReuse     WorkflowIDReusePolicy
	ApplicationVersion  string
	ApplicationName     string
	DeduplicationID     string
	DeduplicationPolicy DeduplicationPolicy
	Priority            uint
	WorkflowTimeout     time.Duration
	WorkflowInput       any
	QueuePartitionKey   string
	ClassName           string
	ConfigName          *string
	Object              *EnqueueObject // Durable object the workflow method runs on
	DelayDuration       time.Duration
	AuthenticatedUser   string
	AssumedRole         string
	AuthenticatedRoles  []string
	Attributes          map[string]any
	DebounceDeadline    time.Time
	IsDebounced         bool
	IsPortableWorkflow  bool
	Tx                  any
	TxSet               bool
	ShardKey            *string
	Parent              *EnqueueParent
	Serialized          *EnqueueSerializedInput // set by EnqueueSerialized
}

// EnqueueParent is the workflow a bound client enqueues from, in another system database.
type EnqueueParent struct {
	WorkflowID string
	ShardKey   string
	CreatorXID string
}

type EnqueueObject struct {
	Name string // Durable object type
	ID   string
}

type EnqueueOption func(*EnqueueOptions)
