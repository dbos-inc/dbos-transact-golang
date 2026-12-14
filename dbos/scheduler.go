package dbos

import (
	"container/heap"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"

	"github.com/robfig/cron/v3"
)

/*******************************/
/******* SCHEDULE TYPES ********/
/*******************************/

// ScheduleSpec describes a workflow schedule. It is the input to
// CreateSchedule and ApplySchedules, usable from both a Context and a
// Client.
//
// The target workflow is identified by WorkflowName — the name under which the
// workflow is registered — allowing schedules to be managed for workflows
// owned by any process or language. From a Context, Workflow can be set
// instead to reference a registered Go workflow function directly; when set,
// it takes precedence over WorkflowName. A durable object's workflow method
// runs on the object that ObjectName and ObjectID name. From a Context, give
// Workflow its method expression, such as (*Ticker).Tick: a method value, such
// as ticker.Tick, is refused. From a Client, give WorkflowName its registered
// name. A sharded system database refuses a schedule on a durable object.
type ScheduleSpec struct {
	ScheduleName      string // Required: unique name of the schedule
	Schedule          string // Required: cron expression driving the schedule
	WorkflowName      string // Name of the target workflow (required unless Workflow is set)
	Workflow          any    // Registered scheduled workflow function (Context only; takes precedence over WorkflowName)
	WorkflowClassName string // Optional class/namespace name for cross-language dispatch
	Context           any    // Optional user-defined context (serialized as JSON) passed to each scheduled invocation; decode with DecodeScheduleContext
	AutomaticBackfill bool   // Backfill missed ticks when the schedule is reloaded after downtime
	CronTimezone      string // Optional IANA timezone used to interpret the cron expression
	QueueName         string // Optional queue to route scheduled invocations to (defaults to the internal queue)
	ApplicationName   string // Optional application that owns the schedule and runs its workflows (defaults to the caller's application)
	ShardKey          string // The shard key the schedule's workflows run under: required on a sharded system database, an error otherwise
	ObjectName        string // The durable object type whose workflow method the schedule runs; given with ObjectID, never with WorkflowClassName
	ObjectID          string // The ID of the durable object the scheduled method runs on
	QueuePartitionKey string // The queue partition the schedule's runs are enqueued under: requires QueueName, and required on a partitioned queue
}

const (
	_DEFAULT_SCHEDULE_POLL_INTERVAL = 30 * time.Second
	// Schedules registered around launch are armed promptly.
	_SCHEDULE_STARTUP_FAST_POLL_DURATION = 60 * time.Second
	_SCHEDULE_STARTUP_FAST_POLL_INTERVAL = time.Second
	// How long a standby keeps a tick no poll has shown fired, or three polling intervals if longer.
	_SCHEDULE_BUFFER_MIN = time.Hour
	// How far back a starting process arms each schedule, so a tick missed while its leader died still fires.
	_SCHEDULE_STARTUP_LOOKBACK = 30 * time.Second
	// How often a process that isn't firing checks whether it has taken over.
	_SCHEDULE_STANDBY_CHECK = time.Second
)

func validateCronSchedule(spec, cronTimezone string) error {
	if spec == "" {
		return models.NewInvalidOptionError("schedule is required")
	}
	full := spec
	if cronTimezone != "" {
		full = "CRON_TZ=" + cronTimezone + " " + spec
	}
	if _, err := models.NewScheduleCronParser().Parse(full); err != nil {
		return models.NewInvalidOptionError(fmt.Sprintf("invalid cron schedule %q: %v", spec, err))
	}
	return nil
}

// ScheduledWorkflowFunc is the signature DB-backed scheduled workflow
// functions must conform to. Each tick the scheduler invokes the function
// with a ScheduledWorkflowInput carrying the cron tick time and the
// user-defined context attached to the schedule.
type ScheduledWorkflowFunc func(ctx Context, input ScheduledWorkflowInput) (any, error)

// DecodeScheduleContext decodes the schedule's user-defined context carried by
// a ScheduledWorkflowInput into T — typically the same type that was set as
// ScheduleSpec.Context when the schedule was created. Returns the zero value
// of T if the schedule has no context.
//
// Example:
//
//	type ReportConfig struct {
//	    Region    string `json:"region"`
//	    BatchSize int    `json:"batch_size"`
//	}
//
//	func reportWorkflow(ctx dbos.Context, input dbos.ScheduledWorkflowInput) (any, error) {
//	    cfg, err := dbos.DecodeScheduleContext[ReportConfig](input)
//	    ...
//	}
func DecodeScheduleContext[T any](input ScheduledWorkflowInput) (T, error) {
	var v T
	if len(input.Context) == 0 {
		return v, nil
	}
	if err := json.Unmarshal(input.Context, &v); err != nil {
		return v, fmt.Errorf("failed to decode schedule context: %w", err)
	}
	return v, nil
}

/************************************/
/******* SCHEDULE MANAGEMENT ********/
/************************************/

// scheduleSignature holds definition fields used to detect when an armed
// schedule must be re-armed. Identity, lifecycle, and runtime fields
// (schedule_id, status, last_fired_at, automatic_backfill, application_name)
// are intentionally omitted.
type scheduleSignature struct {
	WorkflowName      string
	WorkflowClassName string
	Schedule          string
	ContextJSON       string
	CronTimezone      string
	QueueName         string
	ShardKey          string
	ObjectName        string
	ObjectID          string
	QueuePartitionKey string
}

func (c *dbosContext) calculateSignature(s WorkflowSchedule) scheduleSignature {
	return scheduleSignature{
		WorkflowName:      s.WorkflowName,
		WorkflowClassName: s.WorkflowClassName,
		Schedule:          s.Schedule,
		ContextJSON:       string(s.Context),
		CronTimezone:      s.CronTimezone,
		QueueName:         s.QueueName,
		ShardKey:          s.ShardKey,
		ObjectName:        s.ObjectName,
		ObjectID:          s.ObjectID,
		QueuePartitionKey: s.QueuePartitionKey,
	}
}

// scheduleEntry is an armed schedule and its next tick.
type scheduleEntry struct {
	schedule  WorkflowSchedule // As armed; its runs are enqueued with this definition
	signature scheduleSignature
	cron      cron.Schedule
	next      time.Time
	seq       uint64 // Heap order among entries due at the same time
}

func (c *dbosContext) newScheduleEntry(schedule WorkflowSchedule, after time.Time) (*scheduleEntry, error) {
	spec := schedule.Schedule
	if schedule.CronTimezone != "" {
		spec = "CRON_TZ=" + schedule.CronTimezone + " " + spec
	}
	parsed, err := models.NewScheduleCronParser().Parse(spec)
	if err != nil {
		return nil, fmt.Errorf("invalid cron schedule %q: %w", schedule.Schedule, err)
	}
	if len(schedule.Context) > 0 && !json.Valid(schedule.Context) {
		return nil, errors.New("its context is not valid JSON")
	}
	// Ticks are in the host's time zone, which a scheduled run's workflow ID renders.
	entry := &scheduleEntry{schedule: schedule, signature: c.calculateSignature(schedule), cron: parsed, next: after.In(time.Local)}
	if err := entry.advance(); err != nil {
		return nil, err
	}
	return entry, nil
}

func (e *scheduleEntry) advance() error {
	next := e.cron.Next(e.next)
	if next.IsZero() {
		return fmt.Errorf("cron schedule %q has no tick in the next five years", e.schedule.Schedule)
	}
	e.next = next
	return nil
}

func (e *scheduleEntry) advancePast(lastFired time.Time) error {
	for !e.next.After(lastFired) {
		if err := e.advance(); err != nil {
			return err
		}
	}
	return nil
}

type scheduleHeap []*scheduleEntry

func (h scheduleHeap) Len() int { return len(h) }
func (h scheduleHeap) Less(i, j int) bool {
	if !h[i].next.Equal(h[j].next) {
		return h[i].next.Before(h[j].next)
	}
	return h[i].seq < h[j].seq
}
func (h scheduleHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *scheduleHeap) Push(x any)   { *h = append(*h, x.(*scheduleEntry)) }
func (h *scheduleHeap) Pop() any {
	old := *h
	entry := old[len(old)-1]
	*h = old[:len(old)-1]
	return entry
}

// scheduler fires every active schedule from one goroutine, enqueueing ticks in batches.
type scheduler struct {
	c         *dbosContext
	batchSize int
	// Armed schedules keyed by schedule ID, and one heap item per entry, rebuilt by every poll.
	entries map[string]*scheduleEntry
	heap    scheduleHeap
	seq     uint64
	// Whether a poll has armed the schedules this process started with.
	started bool
	// Test hook, called on the scheduler's goroutine after each poll.
	afterPoll func()
}

func newScheduler(c *dbosContext) *scheduler {
	return &scheduler{c: c, batchSize: sysdb.ScheduleFireBatchSize, entries: make(map[string]*scheduleEntry)}
}

func (s *scheduler) push(entry *scheduleEntry) {
	s.seq++
	entry.seq = s.seq
	heap.Push(&s.heap, entry)
}

// poll syncs the armed schedules with the database, then rebuilds the heap from them.
func (s *scheduler) poll() error {
	defer func() {
		// Even after a partial reconcile, so the heap never holds dropped entries or misses one.
		s.heap = s.heap[:0]
		for _, entry := range s.entries {
			s.seq++
			entry.seq = s.seq
			s.heap = append(s.heap, entry)
		}
		heap.Init(&s.heap)
		if s.afterPoll != nil {
			s.afterPoll()
		}
	}()
	return s.reconcile()
}

func (s *scheduler) reconcile() error {
	c := s.c
	schedules, err := sysdb.RetryWithResult(c, func() ([]WorkflowSchedule, error) {
		return c.systemDB.ListSchedules(c, sysdb.ListSchedulesDBInput{})
	}, sysdb.WithRetrierLogger(c.logger))
	if err != nil {
		return err
	}
	current := make(map[string]bool, len(schedules))
	for _, schedule := range schedules {
		current[schedule.ScheduleID] = true
	}
	for id := range s.entries {
		if !current[id] {
			delete(s.entries, id)
		}
	}
	for _, schedule := range schedules {
		entry, running := s.entries[schedule.ScheduleID]
		if schedule.Status != ScheduleStatusActive {
			// Paused: drop it; resuming re-arms it, backfilling if enabled.
			delete(s.entries, schedule.ScheduleID)
			continue
		}
		if running {
			// Running: re-arm on a changed definition, without backfill.
			if entry.signature != c.calculateSignature(schedule) {
				delete(s.entries, schedule.ScheduleID)
				s.arm(schedule, time.Now())
			} else {
				s.skipFired(entry, schedule)
			}
			continue
		}
		// Not running: arm it, then backfill missed executions if enabled; a broken one is retried next poll.
		after := time.Now()
		if !s.started {
			after = startupAfter(schedule)
		}
		if s.arm(schedule, after) == nil {
			continue
		}
		if schedule.AutomaticBackfill && schedule.LastFiredAt != nil {
			now := time.Now()
			if schedule.LastFiredAt.Before(now) {
				if _, err := sysdb.RetryWithResult(c, func() ([]string, error) {
					return c.systemDB.BackfillSchedule(c, sysdb.BackfillScheduleDBInput{
						ScheduleName: schedule.ScheduleName,
						StartTime:    schedule.LastFiredAt.In(time.Local),
						EndTime:      now,
					})
				}, sysdb.WithRetrierLogger(c.logger)); err != nil && c.Err() == nil {
					c.logger.Warn("Exception during automatic backfill", "schedule", schedule.ScheduleName, "error", err)
				}
			}
		}
	}
	s.started = true
	return nil
}

// startupAfter is where a starting process arms a schedule.
func startupAfter(schedule WorkflowSchedule) time.Time {
	now := time.Now()
	if schedule.LastFiredAt == nil {
		return now
	}
	floor := now.Add(-_SCHEDULE_STARTUP_LOOKBACK)
	if schedule.LastFiredAt.After(floor) {
		return *schedule.LastFiredAt
	}
	return floor
}

// skipFired passes over the ticks last_fired_at shows enqueued; an unreadable one reads as none.
func (s *scheduler) skipFired(entry *scheduleEntry, schedule WorkflowSchedule) {
	if schedule.LastFiredAt == nil {
		return
	}
	if err := entry.advancePast(*schedule.LastFiredAt); err != nil {
		s.drop(entry, err)
	}
}

// arm registers a new entry for this schedule, or logs why it can't run and returns nil.
func (s *scheduler) arm(schedule WorkflowSchedule, after time.Time) *scheduleEntry {
	entry, err := s.c.newScheduleEntry(schedule, after)
	if err != nil {
		s.c.logger.Error("Cannot run schedule", "schedule", schedule.ScheduleName, "error", err)
		return nil
	}
	s.entries[schedule.ScheduleID] = entry
	return entry
}

// untilDue is how long until the earliest tick is lag old, the longest duration if none.
func (s *scheduler) untilDue(lag time.Duration) time.Duration {
	if len(s.heap) == 0 {
		return math.MaxInt64
	}
	return time.Until(s.heap[0].next.Add(lag))
}

// fireDue fires every due tick, batch by batch, until stop is done.
func (s *scheduler) fireDue(stop context.Context) {
	now := time.Now()
	var due []*scheduleEntry
	for len(s.heap) > 0 && !s.heap[0].next.After(now) {
		due = append(due, heap.Pop(&s.heap).(*scheduleEntry))
	}
	fired := 0
	for fired < len(due) && stop.Err() == nil {
		s.fire(due[fired:min(fired+s.batchSize, len(due))])
		fired = min(fired+s.batchSize, len(due))
	}
	for _, entry := range due[:fired] {
		s.advance(entry)
	}
	// Left unstamped, so the process that takes over fires them.
	for _, entry := range due[fired:] {
		s.push(entry)
	}
}

// skipDue passes over ticks at or before before without firing them.
func (s *scheduler) skipDue(before time.Time) {
	for len(s.heap) > 0 && !s.heap[0].next.After(before) {
		s.advance(heap.Pop(&s.heap).(*scheduleEntry))
	}
}

func (s *scheduler) advance(entry *scheduleEntry) {
	// A late tick's successor may already be due; it fires on the next pass.
	if err := entry.advance(); err != nil {
		s.drop(entry, err)
		return
	}
	s.push(entry)
}

// drop disarms an entry; the next poll tries to arm it again.
func (s *scheduler) drop(entry *scheduleEntry, err error) {
	delete(s.entries, entry.schedule.ScheduleID)
	s.c.logger.Error("Cannot run schedule", "schedule", entry.schedule.ScheduleName, "error", err)
}

func (s *scheduler) fire(batch []*scheduleEntry) {
	ticks := make([]sysdb.ScheduledTick, len(batch))
	for i, entry := range batch {
		ticks[i] = sysdb.ScheduledTick{Schedule: entry.schedule, At: entry.next}
	}
	// Inputs are encoded with this context's serializer.
	_, err := s.c.systemDB.EnqueueScheduledWorkflows(s.c, sysdb.EnqueueScheduledWorkflowsDBInput{Ticks: ticks, StampLastFired: true})
	if err == nil || s.c.Err() != nil {
		return // Stopping: what failed is left unstamped.
	}
	if len(batch) == 1 {
		s.c.logger.Warn("Exception in schedule", "schedule", batch[0].schedule.ScheduleName, "error", err)
		return
	}
	// Logged here, as the per-schedule retries may succeed and never show it.
	s.c.logger.Warn(fmt.Sprintf("Exception enqueueing %d scheduled workflows, retrying each schedule alone", len(batch)), "error", err)
	// One failing schedule must not hold back the rest of its batch.
	for _, entry := range batch {
		s.fire([]*scheduleEntry{entry})
	}
}

// run polls schedules until stop is done, firing only while leading(). A standby keeps
// each tick until a poll shows it fired, so a taker fires all its predecessor missed.
func (s *scheduler) run(stop context.Context, pollingInterval time.Duration, leading func() bool) {
	buffer := max(_SCHEDULE_BUFFER_MIN, 3*pollingInterval)
	startupDeadline := time.Now().Add(_SCHEDULE_STARTUP_FAST_POLL_DURATION)
	pollTimeout := func() time.Duration {
		if time.Now().Before(startupDeadline) {
			return min(_SCHEDULE_STARTUP_FAST_POLL_INTERVAL, pollingInterval)
		}
		return pollingInterval
	}
	nextPoll := time.Now()
	for stop.Err() == nil {
		if !time.Now().Before(nextPoll) {
			if err := s.poll(); err != nil && s.c.Err() == nil {
				s.c.logger.Warn("Exception polling schedules", "error", err)
			}
			nextPoll = time.Now().Add(pollTimeout())
		}
		// Checked once per pass: a holder losing the lease mid-pass still fires all it took.
		firing := leading()
		var wait time.Duration
		if firing {
			s.fireDue(stop)
			wait = min(time.Until(nextPoll), s.untilDue(0))
		} else {
			s.skipDue(time.Now().Add(-buffer))
			wait = min(time.Until(nextPoll), s.untilDue(buffer), _SCHEDULE_STANDBY_CHECK)
		}
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-stop.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
}

// runScheduler runs this process's scheduler, firing while it holds the background lease.
func (c *dbosContext) runScheduler() {
	interval := c.config.SchedulerPollingInterval
	if interval <= 0 {
		interval = _DEFAULT_SCHEDULE_POLL_INTERVAL
	}
	c.scheduler.run(c, interval, c.backgroundLease.held)
}
