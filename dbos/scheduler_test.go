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

type tickAttempt struct {
	process string
	tick    time.Time
	at      time.Time
}

// A second process's scheduler fires nothing while this one holds the lease; taking over
// after an outage, it fires every tick missed and none a poll showed fired.
func TestOnlyTheLeaseHolderFiresAndATakerFiresWhatItMissed(t *testing.T) {
	skipIfSqlite(t, "one process per database")
	local := setupDBOS(t, setupDBOSOptions{dropDB: true})
	peer := setupDBOS(t, setupDBOSOptions{dropDB: false})
	RegisterWorkflow(local, testWorkflowForSchedule)
	const prefix = "sched-lease-ticks-"
	var mu sync.Mutex
	var attempts []tickAttempt
	spy := func(process string) func(sysdb.EnqueueScheduledWorkflowsDBInput) error {
		return func(input sysdb.EnqueueScheduledWorkflowsDBInput) error {
			mu.Lock()
			defer mu.Unlock()
			for _, id := range tickWorkflowIDs(input) {
				if tick, err := time.Parse(time.RFC3339, strings.TrimPrefix(id, prefix)); strings.HasPrefix(id, prefix) && err == nil {
					attempts = append(attempts, tickAttempt{process: process, tick: tick, at: time.Now()})
				}
			}
			return nil
		}
	}
	snapshot := func(process string) []tickAttempt {
		mu.Lock()
		defer mu.Unlock()
		var out []tickAttempt
		for _, a := range attempts {
			if a.process == process {
				out = append(out, a)
			}
		}
		return out
	}
	spyOnEnqueues(local, spy("local"))
	spyOnEnqueues(peer, spy("peer"))
	require.NoError(t, Launch(local))
	var peerLeads atomic.Bool
	startScheduler(t, newScheduler(peer.(*dbosContext)), peerLeads.Load)

	require.NoError(t, CreateSchedule(local, ScheduleSpec{ScheduleName: "lease-ticks", Workflow: testWorkflowForSchedule, Schedule: "* * * * * *"}))
	require.Eventually(t, func() bool {
		return local.(*dbosContext).backgroundLease.held() && len(snapshot("local")) >= 4
	}, 15*time.Second, 200*time.Millisecond)
	assert.Empty(t, snapshot("peer"))

	// This process stops its background jobs and scheduler, giving up the lease.
	require.NoError(t, Shutdown(local, 10*time.Second))
	require.False(t, local.(*dbosContext).backgroundLease.held())
	lostAt := time.Now()
	var localLast time.Time
	for _, a := range snapshot("local") {
		if a.tick.After(localLast) {
			localLast = a.tick
		}
	}
	// An outage: nobody fires for a while, then the peer takes over.
	time.Sleep(5 * time.Second)
	peerLeads.Store(true)

	require.Eventually(t, func() bool {
		for _, a := range snapshot("peer") {
			if a.tick.After(lostAt.Add(6 * time.Second)) {
				return true
			}
		}
		return false
	}, 15*time.Second, 200*time.Millisecond, "the peer should catch up")
	for _, a := range snapshot("local") {
		assert.False(t, a.at.After(lostAt), "local fired after it stopped: %v", a)
	}
	// The peer's polls showed local's ticks fired, so it fired only those after them.
	for _, a := range snapshot("peer") {
		assert.True(t, a.tick.After(localLast), "the peer refired %v (local's last tick %v)", a.tick, localLast)
	}
	wfs, err := ListWorkflows(peer, WithFilterScheduleName("lease-ticks"))
	require.NoError(t, err)
	var fired []time.Time
	for _, wf := range wfs {
		tick, err := time.Parse(time.RFC3339, strings.TrimPrefix(wf.ID, prefix))
		require.NoError(t, err)
		fired = append(fired, tick)
	}
	slices.SortFunc(fired, func(a, b time.Time) int { return a.Compare(b) })
	for i := 1; i < len(fired); i++ {
		assert.Equal(t, time.Second, fired[i].Sub(fired[i-1]), "gap in the fired ticks: %v", fired)
	}
}

// The lease is checked once per pass, so a holder losing it mid-pass still fires every
// tick that pass took.
func TestAHolderLosingTheLeaseMidPassFiresTheRest(t *testing.T) {
	// Unlaunched, so only the scheduler this test runs fires.
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	RegisterWorkflow(dbosCtx, testWorkflowForSchedule)
	registerVersion(t, dbosCtx)
	var leads atomic.Bool
	leads.Store(true)
	var mu sync.Mutex
	var batches []string
	spyOnEnqueues(dbosCtx, func(input sysdb.EnqueueScheduledWorkflowsDBInput) error {
		mu.Lock()
		defer mu.Unlock()
		batches = append(batches, tickWorkflowIDs(input)...)
		leads.Store(false)
		return nil
	})
	names := []string{"mid-pass-0", "mid-pass-1", "mid-pass-2"}
	for _, name := range names {
		require.NoError(t, CreateSchedule(dbosCtx, ScheduleSpec{ScheduleName: name, Workflow: testWorkflowForSchedule, Schedule: "* * * * * *"}))
	}
	sched := newScheduler(dbosCtx.(*dbosContext))
	sched.batchSize = 1

	// Away from a second boundary, so the first poll arms all three for one tick.
	require.Eventually(t, func() bool {
		frac := time.Now().Nanosecond()
		return frac > 100_000_000 && frac < 600_000_000
	}, 2*time.Second, 10*time.Millisecond)
	startScheduler(t, sched, leads.Load)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(batches) >= 3
	}, 10*time.Second, 50*time.Millisecond)
	mu.Lock()
	first := slices.Clone(batches[:3])
	mu.Unlock()
	// One batch per schedule, all for the same tick, though the lease went after the first.
	ticks := make(map[string]bool)
	for _, name := range names {
		var mine []string
		for _, id := range first {
			if strings.HasPrefix(id, "sched-"+name+"-") {
				mine = append(mine, strings.TrimPrefix(id, "sched-"+name+"-"))
			}
		}
		require.Len(t, mine, 1, "%v", first)
		ticks[mine[0]] = true
	}
	assert.Len(t, ticks, 1, "%v", first)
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

// lockedSchedule locks a schedule's row until the returned func is called.
func lockedSchedule(t *testing.T, db *sysdb.SysDB, name string) func() {
	t.Helper()
	tx, err := db.Pool().BeginTx(context.Background(), TxOptions{})
	require.NoError(t, err)
	_, err = tx.Exec(context.Background(), db.RenderSQL("SELECT 1 FROM %sworkflow_schedules WHERE schedule_name = $1 FOR UPDATE",
		db.Dialect().SchemaPrefix(db.Schema())), name)
	require.NoError(t, err)
	return func() { _ = tx.Rollback(context.Background()) }
}

// Shutdown waits for the batch in flight, no longer than its timeout; the batch commits.
func TestShutdownWaitsForTheScheduledBatchInFlight(t *testing.T) {
	skipIfSqlite(t, "no row locks")
	skipIfCockroach(t, "reading the locked schedule waits for its lock")
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	peer := setupDBOS(t, setupDBOSOptions{dropDB: false})
	RegisterWorkflow(dbosCtx, testWorkflowForSchedule)
	require.NoError(t, CreateSchedule(dbosCtx, ScheduleSpec{ScheduleName: "in-flight", Workflow: testWorkflowForSchedule, Schedule: "* * * * * *"}))
	firing := make(chan struct{})
	var once sync.Once
	spyOnEnqueues(dbosCtx, func(sysdb.EnqueueScheduledWorkflowsDBInput) error {
		once.Do(func() { close(firing) })
		return nil
	})
	unlock := lockedSchedule(t, peer.(*dbosContext).systemDB.(*sysdb.SysDB), "in-flight")
	defer unlock()
	require.NoError(t, Launch(dbosCtx))
	<-firing
	time.Sleep(500 * time.Millisecond) // Into the stamp, which the lock blocks.

	started := time.Now()
	err := Shutdown(dbosCtx, time.Second)
	require.ErrorContains(t, err, "workflow scheduler")
	assert.Less(t, time.Since(started), 10*time.Second)
	assert.Nil(t, scheduleOf(t, peer, "in-flight").LastFiredAt)
	unlock()
	require.Eventually(t, func() bool {
		return scheduleOf(t, peer, "in-flight").LastFiredAt != nil
	}, 5*time.Second, 50*time.Millisecond, "the batch in flight should commit")
	wfs, err := ListWorkflows(peer, WithFilterScheduleName("in-flight"))
	require.NoError(t, err)
	assert.Len(t, wfs, 1)
}

// outagePool fails every transaction as a database restart does.
type outagePool struct {
	sysdb.Pool
	begun chan struct{}
}

func (p *outagePool) BeginTx(context.Context, sysdb.TxOptions) (sysdb.Tx, error) {
	select {
	case p.begun <- struct{}{}:
	default:
	}
	return nil, &pgconn.PgError{Code: pgerrcode.AdminShutdown}
}

// A shutdown ends the retries of a batch the database keeps failing.
func TestShutdownEndsAScheduledBatchsRetries(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	registerVersion(t, dbosCtx)
	c := dbosCtx.(*dbosContext)
	db := c.systemDB.(*sysdb.SysDB)
	pool := db.Pool()
	outage := &outagePool{Pool: pool, begun: make(chan struct{}, 1)}
	db.SetPool(outage)
	done := make(chan error, 1)
	go func() {
		_, err := db.EnqueueScheduledWorkflows(c, sysdb.EnqueueScheduledWorkflowsDBInput{Ticks: []sysdb.ScheduledTick{{
			Schedule: WorkflowSchedule{ScheduleName: "outage", WorkflowName: "wf"}, At: time.Now(),
		}}, StampLastFired: true})
		done <- err
	}()
	<-outage.begun
	c.ctxCancelFunc(errShutdown)
	select {
	case err := <-done:
		assert.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Error("the batch is still retrying after the shutdown")
		return
	}
	db.SetPool(pool)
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

// A scheduled run's created_at, updated_at and input retention_timestamp are the database's
// clock at the insert statement, not the transaction's start, which slowTxPool reads a second
// before handing the transaction over, nor the firing process's clock.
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
			assert.True(t, ms > slow.txNow[0] && ms <= after, "stamp %d is not the statement's clock, within (%d, %d]", ms, slow.txNow[0], after)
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

type upsertSpyDB struct {
	sysdb.SystemDatabase
	names []string
}

func (s *upsertSpyDB) UpsertSchedule(ctx context.Context, input sysdb.UpsertScheduleDBInput) error {
	s.names = append(s.names, input.ScheduleName)
	return s.SystemDatabase.UpsertSchedule(ctx, input)
}

func TestApplySchedulesWritesInNameOrder(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	c := dbosCtx.(*dbosContext)
	spy := &upsertSpyDB{SystemDatabase: c.systemDB}
	c.systemDB = spy
	var specs []ScheduleSpec
	for _, name := range []string{"order-c", "order-a", "order-B"} {
		specs = append(specs, ScheduleSpec{ScheduleName: name, WorkflowName: "wf", Schedule: "0 0 0 1 1 *"})
	}
	require.NoError(t, ApplySchedules(dbosCtx, specs))
	assert.Equal(t, []string{"order-B", "order-a", "order-c"}, spy.names)
}

// seedPartitionAhead enqueues a run of workflowName in a queue's partition and stamps it an hour ahead of the
// clock, so a process that has not seen the partition seeds its created_at cursor there. Returns its ID.
func seedPartitionAhead(t *testing.T, ctx Context, queueName, partitionKey, workflowName string, opts ...EnqueueOption) string {
	t.Helper()
	handle, err := Enqueue[string](ctx, queueName, workflowName, ScheduledWorkflowInput{}, append(opts, WithEnqueueQueuePartitionKey(partitionKey))...)
	require.NoError(t, err)
	db := ctx.(*dbosContext).systemDB
	_, err = db.Pool().Exec(context.Background(), db.RenderSQL("UPDATE %sworkflow_status SET created_at = created_at + 3600000 WHERE workflow_uuid = $1",
		db.Dialect().SchemaPrefix(db.Schema())), handle.GetWorkflowID())
	require.NoError(t, err)
	return handle.GetWorkflowID()
}

// Only the lease holder fires, so after another process's backfill runs that process's cursor
// ahead of the clock, the live ticks of a partition keep their tick order.
func TestPartitionedLiveTicksKeepTickOrderAfterAnotherProcesssBackfill(t *testing.T) {
	skipIfSqlite(t, "one process per database")
	local := setupDBOS(t, setupDBOSOptions{dropDB: true})
	peer := setupDBOS(t, setupDBOSOptions{dropDB: false})
	RegisterWorkflow(local, testWorkflowForSchedule)
	RegisterWorkflow(peer, testWorkflowForSchedule)
	// Nothing serves this queue: the runs stay ENQUEUED.
	const unserved, partition, name = "partition-unserved", "p", "partition-ticks"
	const prefix = "sched-" + name + "-"
	var peerFired atomic.Int32
	spyOnEnqueues(peer, func(input sysdb.EnqueueScheduledWorkflowsDBInput) error {
		for _, id := range tickWorkflowIDs(input) {
			if strings.HasPrefix(id, prefix) {
				peerFired.Add(1)
			}
		}
		return nil
	})
	liveTicks := func(after time.Time) []WorkflowStatus {
		wfs, err := ListWorkflows(local, WithFilterScheduleName(name))
		require.NoError(t, err)
		var live []WorkflowStatus
		for _, wf := range wfs {
			tick, err := time.Parse(time.RFC3339, strings.TrimPrefix(wf.ID, prefix))
			require.NoError(t, err)
			if tick.After(after) {
				live = append(live, wf)
			}
		}
		slices.SortFunc(live, func(a, b WorkflowStatus) int { return strings.Compare(a.ID, b.ID) })
		return live
	}

	require.NoError(t, Launch(local))
	require.Eventually(t, local.(*dbosContext).backgroundLease.held, 15*time.Second, 100*time.Millisecond)
	// The peer takes part in the lease, and stands by while local holds it.
	require.NoError(t, Launch(peer))
	require.NoError(t, CreateSchedule(local, ScheduleSpec{
		ScheduleName: name, Schedule: "* * * * * *", Workflow: testWorkflowForSchedule, QueueName: unserved, QueuePartitionKey: partition,
	}))
	started := time.Now()
	require.Eventually(t, func() bool { return len(liveTicks(started.Add(-time.Second))) >= 2 }, 15*time.Second, 100*time.Millisecond,
		"the lease holder fires the schedule")

	// The peer, which has not seen the partition, seeds its cursor an hour ahead and backfills from there.
	seed := seedPartitionAhead(t, local, unserved, partition, funcName(testWorkflowForSchedule))
	start := time.Now().Add(-time.Hour)
	backfilled, err := BackfillSchedule(peer, name, start, start.Add(5*time.Second))
	require.NoError(t, err)
	require.NotEmpty(t, backfilled)
	slices.Sort(backfilled)
	runs, err := ListWorkflows(local, WithFilterWorkflowIDs(append([]string{seed}, backfilled...)...))
	require.NoError(t, err)
	require.Len(t, runs, len(backfilled)+1)
	createdAt := make(map[string]time.Time, len(runs))
	for _, run := range runs {
		createdAt[run.ID] = run.CreatedAt
	}
	previous, previousID := createdAt[seed], seed
	for _, id := range backfilled {
		assert.True(t, createdAt[id].After(previous), "backfilled run %s, created at %v, is not after %s, created at %v",
			id, createdAt[id], previousID, previous)
		previous, previousID = createdAt[id], id
	}

	backfilledAt := time.Now()
	require.Eventually(t, func() bool { return len(liveTicks(backfilledAt)) >= 8 }, 20*time.Second, 100*time.Millisecond)
	require.True(t, local.(*dbosContext).backgroundLease.held(), "local kept the lease")
	assert.False(t, peer.(*dbosContext).backgroundLease.held(), "the peer stood by")
	assert.Zero(t, peerFired.Load(), "the peer, standing by, enqueued live ticks")
	live := liveTicks(started.Add(-time.Second))
	for i := 1; i < len(live); i++ {
		assert.True(t, live[i].CreatedAt.After(live[i-1].CreatedAt), "live tick %s, created at %v, is not after %s, created at %v",
			live[i].ID, live[i].CreatedAt, live[i-1].ID, live[i-1].CreatedAt)
	}
	require.NoError(t, DeleteSchedule(local, name))
}
