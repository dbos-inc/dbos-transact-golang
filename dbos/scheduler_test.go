package dbos

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// enqueueSpyDB runs before ahead of every scheduled enqueue, failing it on an error.
type enqueueSpyDB struct {
	sysdb.SystemDatabase
	before func(input sysdb.EnqueueScheduledWorkflowsDBInput) error
}

func (s *enqueueSpyDB) EnqueueScheduledWorkflows(ctx context.Context, input sysdb.EnqueueScheduledWorkflowsDBInput) ([]string, error) {
	if err := s.before(input); err != nil {
		return nil, err
	}
	return s.SystemDatabase.EnqueueScheduledWorkflows(ctx, input)
}

func spyOnEnqueues(ctx Context, before func(input sysdb.EnqueueScheduledWorkflowsDBInput) error) {
	c := ctx.(*dbosContext)
	c.systemDB = &enqueueSpyDB{SystemDatabase: c.systemDB, before: before}
}

func tickWorkflowIDs(input sysdb.EnqueueScheduledWorkflowsDBInput) []string {
	ids := make([]string, len(input.Ticks))
	for i, tick := range input.Ticks {
		ids[i] = "sched-" + tick.Schedule.ScheduleName + "-" + tick.At.Format(time.RFC3339)
	}
	return ids
}

// startScheduler runs a scheduler on ctx, firing while leading holds, until the test ends.
func startScheduler(t *testing.T, sched *scheduler, leading func() bool) context.CancelFunc {
	t.Helper()
	stop, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		sched.run(stop, time.Second, leading)
	}()
	t.Cleanup(func() { cancel(); <-done })
	return cancel
}

// trackArmed reports the schedules ctx's scheduler holds as of its last poll. Call it before Launch.
func trackArmed(ctx Context) func(name string) (cron.Schedule, bool) {
	var mu sync.Mutex
	armed := make(map[string]cron.Schedule)
	sched := ctx.(*dbosContext).scheduler
	sched.afterPoll = func() {
		mu.Lock()
		defer mu.Unlock()
		clear(armed)
		for _, entry := range sched.entries {
			armed[entry.schedule.ScheduleName] = entry.cron
		}
	}
	return func(name string) (cron.Schedule, bool) {
		mu.Lock()
		defer mu.Unlock()
		schedule, ok := armed[name]
		return schedule, ok
	}
}

// registerVersion does what Launch does for an unlaunched context.
func registerVersion(t *testing.T, ctx Context) {
	t.Helper()
	c := ctx.(*dbosContext)
	require.NoError(t, c.systemDB.CreateApplicationVersion(c, c.applicationVersion, c.requestedOwner("")))
}

func stampLastFired(t *testing.T, ctx Context, name string, at time.Time) {
	t.Helper()
	c := ctx.(*dbosContext)
	require.NoError(t, c.systemDB.UpdateSchedule(c, sysdb.UpdateScheduleDBInput{ScheduleName: name, Status: ScheduleStatusActive, LastFiredAt: &at}))
}

func scheduleOf(t *testing.T, ctx Context, name string) WorkflowSchedule {
	t.Helper()
	schedule, err := GetSchedule(ctx, name)
	require.NoError(t, err)
	return schedule
}

func TestManySchedulesFireFromOneGoroutine(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, testWorkflowForSchedule)
	require.NoError(t, Launch(dbosCtx))

	// On a queue no process listens to, so the runs stay enqueued and start no goroutines.
	const queueName = "many-schedules-unlistened"
	goroutinesBefore := runtime.NumGoroutine()
	specs := make([]ScheduleSpec, 100)
	names := make([]string, 100)
	for i := range specs {
		names[i] = "many-" + uuid.NewString()[:8]
		specs[i] = ScheduleSpec{ScheduleName: names[i], Workflow: testWorkflowForSchedule, Schedule: "* * * * * *", QueueName: queueName}
	}
	require.NoError(t, ApplySchedules(dbosCtx, specs))

	require.Eventually(t, func() bool {
		fired, err := ListWorkflows(dbosCtx, WithFilterQueueName(queueName), WithFilterLoadInput(false), WithFilterLoadOutput(false))
		if err != nil {
			return false
		}
		seen := make(map[string]bool)
		for _, wf := range fired {
			seen[wf.ScheduleName] = true
		}
		return len(seen) == len(names)
	}, 20*time.Second, 200*time.Millisecond, "every schedule should fire")
	schedules, err := ListSchedules(dbosCtx, WithScheduleNames(names...))
	require.NoError(t, err)
	require.Len(t, schedules, len(names))
	for _, schedule := range schedules {
		assert.NotNil(t, schedule.LastFiredAt, schedule.ScheduleName)
	}
	// Schedules share one scheduler goroutine rather than getting a goroutine each.
	assert.Less(t, runtime.NumGoroutine(), goroutinesBefore+10)
}

func TestBrokenSchedulesDoNotStopHealthyOnes(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, testWorkflowForSchedule)
	c := dbosCtx.(*dbosContext)
	db := c.systemDB.(*sysdb.SysDB)
	armed := trackArmed(dbosCtx)
	// "poison" fails every enqueue.
	var staleEnqueued atomic.Bool
	spyOnEnqueues(dbosCtx, func(input sysdb.EnqueueScheduledWorkflowsDBInput) error {
		var err error
		for _, tick := range input.Ticks {
			switch tick.Schedule.ScheduleName {
			case "poison":
				err = errors.New("poisoned tick")
			case "stale":
				staleEnqueued.Store(true)
			}
		}
		return err
	})
	require.NoError(t, Launch(dbosCtx))

	// "stale" has a context that can't be decoded; written directly, as the API encodes it.
	require.NoError(t, db.CreateSchedule(c, sysdb.CreateScheduleDBInput{
		ScheduleID: uuid.NewString(), ScheduleName: "stale", Schedule: "* * * * * *", Context: "{", Status: ScheduleStatusActive,
		WorkflowName: "github.com/dbos-inc/dbos-transact-golang/dbos.testWorkflowForSchedule",
	}))
	require.NoError(t, ApplySchedules(dbosCtx, []ScheduleSpec{
		{ScheduleName: "healthy", Workflow: testWorkflowForSchedule, Schedule: "* * * * * *"},
		{ScheduleName: "poison", Workflow: testWorkflowForSchedule, Schedule: "* * * * * *"},
	}))

	runsOf := func(name string) int {
		wfs, err := ListWorkflows(dbosCtx, WithFilterScheduleName(name))
		require.NoError(t, err)
		return len(wfs)
	}
	require.Eventually(t, func() bool { return runsOf("healthy") >= 2 }, 10*time.Second, 100*time.Millisecond)
	assert.Zero(t, runsOf("poison"))
	assert.Zero(t, runsOf("stale"))
	assert.Nil(t, scheduleOf(t, dbosCtx, "poison").LastFiredAt)
	// Refused when armed, so it never joins a batch.
	_, staleArmed := armed("stale")
	assert.False(t, staleArmed)
	assert.False(t, staleEnqueued.Load())

	// Tried again at every poll, it starts firing once its context decodes.
	query := db.RenderSQL("UPDATE %sworkflow_schedules SET context = $1 WHERE schedule_name = $2", db.Dialect().SchemaPrefix(db.Schema()))
	_, err := db.Pool().Exec(c, query, `{"region":"us"}`, "stale")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return runsOf("stale") >= 1 }, 10*time.Second, 100*time.Millisecond)
}

// A process's first poll arms each schedule after its last fired tick, back at most the
// startup look-back, so a tick missed while its leader died still fires; later arms start now.
func TestAStartingProcessArmsFromTheLastFiredTick(t *testing.T) {
	// Unlaunched, so nothing else stamps these schedules.
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	RegisterWorkflow(dbosCtx, testWorkflowForSchedule)
	c := dbosCtx.(*dbosContext)
	now := time.Now().Truncate(time.Second)
	create := func(name string, lastFired time.Time) {
		require.NoError(t, CreateSchedule(dbosCtx, ScheduleSpec{ScheduleName: name, Workflow: testWorkflowForSchedule, Schedule: "* * * * * *"}))
		stampLastFired(t, dbosCtx, name, lastFired)
	}
	create("lookback-recent", now.Add(-5*time.Second))
	create("lookback-stale", now.Add(-time.Hour))
	sched := newScheduler(c)
	require.NoError(t, sched.poll())
	armed := func(name string) time.Time {
		entry, ok := sched.entries[scheduleOf(t, dbosCtx, name).ScheduleID]
		require.True(t, ok, name)
		return entry.next
	}

	// The tick after the last fired one, though it is already due.
	assert.True(t, armed("lookback-recent").Equal(now.Add(-4*time.Second)), "%v", armed("lookback-recent"))
	// Back no further than the look-back.
	stale := armed("lookback-stale")
	assert.True(t, stale.After(now.Add(-_SCHEDULE_STARTUP_LOOKBACK-2*time.Second)), "%v", stale)
	assert.True(t, stale.Before(now.Add(-20*time.Second)), "%v", stale)
	// Armed on a later poll, as on a create or resume: from now.
	create("lookback-later", now.Add(-5*time.Second))
	require.NoError(t, sched.poll())
	assert.True(t, armed("lookback-later").After(now), "%v", armed("lookback-later"))
}

// Firing stops between batches once stopping, leaving the rest of the pass due and
// unstamped for the process that takes over. The batch in flight commits.
func TestAStoppingSchedulerLeavesTheRestOfItsPassDue(t *testing.T) {
	// Unlaunched, so only the scheduler this test drives fires and stamps.
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	peer := setupDBOS(t, setupDBOSOptions{dropDB: false})
	RegisterWorkflow(dbosCtx, testWorkflowForSchedule)
	registerVersion(t, dbosCtx)
	c := dbosCtx.(*dbosContext)
	names := []string{"stop-pass-0", "stop-pass-1", "stop-pass-2"}
	for _, name := range names {
		require.NoError(t, CreateSchedule(dbosCtx, ScheduleSpec{ScheduleName: name, Workflow: testWorkflowForSchedule, Schedule: "* * * * * *"}))
	}
	var batches []string
	spyOnEnqueues(dbosCtx, func(input sysdb.EnqueueScheduledWorkflowsDBInput) error {
		batches = append(batches, tickWorkflowIDs(input)...)
		// As Shutdown does.
		c.ctxCancelFunc(errShutdown)
		return nil
	})
	sched := newScheduler(c)
	sched.batchSize = 1
	require.NoError(t, sched.poll())
	require.Eventually(t, func() bool {
		for _, entry := range sched.entries {
			if entry.next.After(time.Now()) {
				return false
			}
		}
		return true
	}, 5*time.Second, 50*time.Millisecond)

	sched.fireDue(c)
	assert.Len(t, batches, 1, "%v", batches)
	assert.Len(t, sched.heap, 3)
	var stamped []string
	for _, name := range names {
		if scheduleOf(t, peer, name).LastFiredAt != nil {
			stamped = append(stamped, name)
		}
	}
	assert.Len(t, stamped, 1)
	wfs, err := ListWorkflows(peer, WithFilterScheduleName(names...))
	require.NoError(t, err)
	require.Len(t, wfs, 1, "the batch in flight should commit")
	assert.Equal(t, batches[0], wfs[0].ID)
}

// A batch skips the runs that exist and stamps each schedule with the last tick inserted.
func TestScheduledEnqueueStampsOnlyTheRunsItInserted(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	registerVersion(t, dbosCtx)
	c := dbosCtx.(*dbosContext)
	first := time.Date(2030, 1, 1, 0, 0, 0, 0, time.Local)
	second := first.AddDate(1, 0, 0)
	third := first.AddDate(2, 0, 0)
	tick := func(name string, at time.Time) sysdb.ScheduledTick {
		return sysdb.ScheduledTick{Schedule: scheduleOf(t, dbosCtx, name), At: at}
	}
	for _, name := range []string{"stamp-b", "stamp-A", "stamp-present"} {
		require.NoError(t, CreateSchedule(dbosCtx, ScheduleSpec{ScheduleName: name, WorkflowName: "wf", Schedule: "0 0 0 1 1 *"}))
	}
	// These runs exist already.
	present := []sysdb.ScheduledTick{tick("stamp-b", third), tick("stamp-present", first)}
	_, err := c.systemDB.EnqueueScheduledWorkflows(c, sysdb.EnqueueScheduledWorkflowsDBInput{Ticks: present})
	require.NoError(t, err)
	assert.Nil(t, scheduleOf(t, dbosCtx, "stamp-b").LastFiredAt, "an unstamped enqueue moved last_fired_at")

	ticks := []sysdb.ScheduledTick{
		tick("stamp-b", first), tick("stamp-A", first), tick("stamp-present", first),
		tick("stamp-b", second), tick("stamp-b", third),
	}
	ids, err := c.systemDB.EnqueueScheduledWorkflows(c, sysdb.EnqueueScheduledWorkflowsDBInput{Ticks: ticks, StampLastFired: true})
	require.NoError(t, err)
	assert.Equal(t, tickWorkflowIDs(sysdb.EnqueueScheduledWorkflowsDBInput{Ticks: ticks}), ids)
	for name, want := range map[string]time.Time{"stamp-b": second, "stamp-A": first} {
		stamped := scheduleOf(t, dbosCtx, name).LastFiredAt
		require.NotNil(t, stamped, name)
		assert.True(t, stamped.Equal(want), "%s: last_fired_at %v, want %v", name, stamped, want)
	}
	assert.Nil(t, scheduleOf(t, dbosCtx, "stamp-present").LastFiredAt)

	wfs, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(ids[0]))
	require.NoError(t, err)
	require.Len(t, wfs, 1)
	assert.Equal(t, WorkflowStatusEnqueued, wfs[0].Status)
	assert.Equal(t, "stamp-b", wfs[0].ScheduleName)
	assert.Equal(t, models.InternalQueueName, wfs[0].QueueName)
	assert.Equal(t, c.applicationVersion, wfs[0].ApplicationVersion)
}

// slowTxPool reads the database's clock in each transaction it begins, well after the
// caller asked for it and well before the caller gets it.
type slowTxPool struct {
	sysdb.Pool
	nowSQL string
	txNow  []int64
}

func (p *slowTxPool) BeginTx(ctx context.Context, opts sysdb.TxOptions) (sysdb.Tx, error) {
	time.Sleep(time.Second)
	tx, err := p.Pool.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	var now int64
	if err := tx.QueryRow(ctx, "SELECT "+p.nowSQL).Scan(&now); err != nil {
		return nil, errors.Join(err, tx.Rollback(ctx))
	}
	p.txNow = append(p.txNow, now)
	time.Sleep(time.Second)
	return tx, nil
}

// A scheduled run's created_at, updated_at and input retention_timestamp are the
// database's time, not the firing process's.
func TestScheduledRunsAreStampedFromTheDatabaseClock(t *testing.T) {
	skipIfSqlite(t, "SQLite's clock is the process's")
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	registerVersion(t, dbosCtx)
	c := dbosCtx.(*dbosContext)
	db := c.systemDB.(*sysdb.SysDB)
	pool := db.Pool()
	slow := &slowTxPool{Pool: pool, nowSQL: db.Dialect().NowMsSQL()}
	db.SetPool(slow)
	schedule := WorkflowSchedule{ScheduleName: "clock-tick", WorkflowName: "wf", QueueName: "unpolled"}
	now := time.Now().Truncate(time.Second)
	ids, err := db.EnqueueScheduledWorkflows(c, sysdb.EnqueueScheduledWorkflowsDBInput{Ticks: []sysdb.ScheduledTick{
		{Schedule: schedule, At: now.Add(-3 * time.Second)},
		{Schedule: schedule, At: now.Add(-2 * time.Second)},
		{Schedule: schedule, At: now.Add(-time.Second)},
	}, StampLastFired: true})
	require.NoError(t, err)
	require.Len(t, slow.txNow, 1)
	db.SetPool(pool)

	rows, err := pool.Query(c, db.RenderSQL(`SELECT ws.created_at, ws.updated_at, wi.retention_timestamp
		FROM %[1]sworkflow_status ws JOIN %[1]sworkflow_input wi ON ws.workflow_uuid = wi.workflow_uuid
		WHERE ws.workflow_uuid = ANY($1)`, db.Dialect().SchemaPrefix(db.Schema())), ids)
	require.NoError(t, err)
	defer rows.Close()
	var stamps [][3]int64
	for rows.Next() {
		var stamp [3]int64
		require.NoError(t, rows.Scan(&stamp[0], &stamp[1], &stamp[2]))
		stamps = append(stamps, stamp)
	}
	require.NoError(t, rows.Err())
	var after int64
	require.NoError(t, pool.QueryRow(c, "SELECT "+db.Dialect().NowMsSQL()).Scan(&after))
	require.Len(t, stamps, 3)
	for _, stamp := range stamps {
		for _, ms := range stamp {
			assert.True(t, ms >= slow.txNow[0] && ms <= after, "stamp %d is outside the batch's transaction [%d, %d]", ms, slow.txNow[0], after)
		}
	}
}

// A failed version lookup fails the batch, whose runs stay unwritten and unstamped.
func TestScheduledEnqueueFailsWithoutAnApplicationVersion(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	c := dbosCtx.(*dbosContext)
	require.NoError(t, CreateSchedule(dbosCtx, ScheduleSpec{ScheduleName: "versionless", WorkflowName: "wf", Schedule: "* * * * * *"}))
	_, err := c.systemDB.EnqueueScheduledWorkflows(c, sysdb.EnqueueScheduledWorkflowsDBInput{
		Ticks: []sysdb.ScheduledTick{{Schedule: scheduleOf(t, dbosCtx, "versionless"), At: time.Now()}}, StampLastFired: true,
	})
	require.ErrorContains(t, err, "failed to fetch the latest application version")
	wfs, err := ListWorkflows(dbosCtx, WithFilterScheduleName("versionless"))
	require.NoError(t, err)
	assert.Empty(t, wfs)
	assert.Nil(t, scheduleOf(t, dbosCtx, "versionless").LastFiredAt)
}

// A backfill wider than one batch and one statement enqueues every tick, once.
func TestBackfillScheduleOverSeveralBatches(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	registerVersion(t, dbosCtx)
	require.NoError(t, CreateSchedule(dbosCtx, ScheduleSpec{ScheduleName: "wide", WorkflowName: "wf", Schedule: "* * * * * *"}))
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.Local)
	const ticks = sysdb.ScheduleFireBatchSize + 600
	for range 2 {
		ids, err := BackfillSchedule(dbosCtx, "wide", start, start.Add((ticks+1)*time.Second))
		require.NoError(t, err)
		require.Len(t, ids, ticks)
		assert.Equal(t, "sched-wide-"+start.Add(ticks*time.Second).Format(time.RFC3339), ids[ticks-1])
		wfs, err := ListWorkflows(dbosCtx, WithFilterScheduleName("wide"), WithFilterLoadInput(false), WithFilterLoadOutput(false))
		require.NoError(t, err)
		require.Len(t, wfs, ticks)
	}
}
