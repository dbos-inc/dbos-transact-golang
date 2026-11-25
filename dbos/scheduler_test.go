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
