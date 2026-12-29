package dbos

// wait.go: waiting for other workflows to complete, without reading their results.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
)

// _WAIT_MAX_CONCURRENT_REQUESTS bounds the shards one wait asks at a time.
const _WAIT_MAX_CONCURRENT_REQUESTS = 8

// WaitOption is a functional option for configuring WaitFirst, WaitAll, WaitFirstByID and WaitAllByID.
type WaitOption func(*waitOptions)

type waitOptions struct {
	pollInterval time.Duration
	suspend      bool // the call may park the workflow
}

func resolveWaitOptions(opts []WaitOption) *waitOptions {
	options := &waitOptions{pollInterval: sysdb.DBRetryInterval}
	for _, opt := range opts {
		opt(options)
	}
	return options
}

// WithWaitPollingInterval sets how long a wait pauses between checks of the workflows it waits for.
// If a non-positive interval is provided, the default interval is used.
func WithWaitPollingInterval(interval time.Duration) WaitOption {
	return func(o *waitOptions) {
		if interval > 0 {
			o.pollInterval = interval
		}
	}
}

// WithWaitSuspend lets WaitFirst and WaitFirstByID park the calling workflow in the system
// database while it waits. If the workflow parks, the call returns an error matching
// ErrWorkflowSuspended, which the workflow function must return. The first awaited workflow
// to complete re-enqueues the caller.
//
// Once the workflow is parked, WithWaitSuspend ignores context cancellation and deadlines
// on the context passed to the wait. The workflow's own deadline still applies.
// Use CancelWorkflow to cancel a parked workflow.
//
// WithWaitSuspend requires Config.SuspendMode, a Transact Enterprise feature.
// It is refused by WaitAll and WaitAllByID, on a standalone Client, outside a workflow,
// on a sharded system database, and on CockroachDB.
func WithWaitSuspend() WaitOption {
	return func(o *waitOptions) {
		o.suspend = true
	}
}

// waitGroup is the workflows of a wait that live under one shard key, checked in one request.
type waitGroup struct {
	shardKey    string // Empty unsharded
	workflowIDs []string
}

func (c *dbosContext) WaitFirstByID(_ Client, workflowIDs []string, opts ...WaitOption) (string, error) {
	const operation, stepName = "WaitFirst", "DBOS.waitFirst"
	options := resolveWaitOptions(opts)
	if err := c.refuseWaitInStep(operation, stepName); err != nil {
		return "", err
	}
	if options.suspend {
		if c.config.isClient {
			return "", models.NewInvalidOptionError("WaitFirst with suspend is not supported on a Client: a Client cannot suspend")
		}
		if err := c.refuseAwaitSuspend(operation, stepName); err != nil {
			return "", err
		}
	}
	if len(workflowIDs) == 0 {
		return "", models.NewInvalidOptionError("WaitFirst requires at least one workflow")
	}
	seen := make(map[string]bool, len(workflowIDs))
	for _, id := range workflowIDs {
		if seen[id] {
			return "", models.NewInvalidOptionError(fmt.Sprintf("WaitFirst was given workflow %s more than once", id))
		}
		seen[id] = true
	}
	groups, err := c.waitGroups(operation, workflowIDs)
	if err != nil {
		return "", err
	}

	wfState, _ := c.Value(workflowStateKey).(*workflowState)
	if wfState == nil {
		return c.awaitCompleted(c, groups, true, options.pollInterval)
	}
	stepID := wfState.nextStepID()
	var winner string
	recordedName := stepName
	if host, client := c.boundWorkflow(); host != nil {
		recordedName = "DBOSClient.waitFirst"
		winner, err = clientStep(host, "waitFirst", func() (string, error) {
			return client.awaitCompleted(client, groups, true, options.pollInterval)
		}, withNextStepID(stepID))
	} else {
		var parkErr error
		if options.suspend {
			park, err := c.shouldParkOnFirst(wfState, stepID, stepName)
			if err != nil {
				return "", err
			}
			if park {
				_, parkErr = c.parkOnResults(workflowIDs, time.Time{})
				if errors.Is(parkErr, ErrWorkflowSuspended) || errors.Is(parkErr, ErrConflictingWorkflowID) || errors.Is(parkErr, ErrWorkflowCancelled) {
					return "", parkErr
				}
			}
		}
		winner, err = RunAsStep(c, func(ctx context.Context) (string, error) {
			if parkErr != nil {
				return "", parkErr // Record a failed attempt to park like any other failed wait.
			}
			return c.awaitCompleted(ctx, groups, true, options.pollInterval)
		}, WithStepName(stepName), withNextStepID(stepID))
	}
	if err != nil {
		return "", err
	}
	if !seen[winner] {
		return "", models.NewWaitFirstNondeterminismError(wfState.workflowID, stepID, recordedName, winner)
	}
	return winner, nil
}

func (c *dbosContext) WaitAllByID(_ Client, workflowIDs []string, opts ...WaitOption) error {
	const operation, stepName = "WaitAll", "DBOS.waitAll"
	options := resolveWaitOptions(opts)
	if err := c.refuseWaitInStep(operation, stepName); err != nil {
		return err
	}
	if options.suspend {
		return models.NewInvalidOptionError("WaitAll with suspend is not supported: only WaitFirst can suspend")
	}
	if len(workflowIDs) == 0 {
		return nil
	}
	groups, err := c.waitGroups(operation, workflowIDs)
	if err != nil {
		return err
	}

	if host, client := c.boundWorkflow(); host != nil {
		return clientStepErr(host, "waitAll", func() error {
			_, err := client.awaitCompleted(client, groups, false, options.pollInterval)
			return err
		})
	}
	if wfState, _ := c.Value(workflowStateKey).(*workflowState); wfState != nil {
		_, err := RunAsStep(c, func(ctx context.Context) (any, error) {
			_, err := c.awaitCompleted(ctx, groups, false, options.pollInterval)
			return nil, err
		}, WithStepName(stepName))
		return err
	}
	_, err = c.awaitCompleted(c, groups, false, options.pollInterval)
	return err
}

// refuseWaitInStep is the error of a wait called from a step, or nil.
func (c *dbosContext) refuseWaitInStep(operation, stepName string) error {
	if wfState, _ := c.Value(workflowStateKey).(*workflowState); wfState != nil && wfState.isWithinStep {
		return models.NewStepExecutionError(wfState.workflowID, stepName, fmt.Errorf("cannot call %s within a step", operation))
	}
	return nil
}

// waitGroups groups the workflows, each once, by the shard key they are addressed under, and refuses the calling workflow.
func (c *dbosContext) waitGroups(operation string, workflowIDs []string) ([]waitGroup, error) {
	caller, _ := c.Value(workflowStateKey).(*workflowState)
	if host, _ := c.boundWorkflow(); host != nil && !c.reachesWorkflowsOf(host) {
		caller = nil // The caller's ID names another workflow there, if any.
	}
	var groups []waitGroup
	groupOf := make(map[string]int)
	seen := make(map[string]bool, len(workflowIDs))
	for _, id := range workflowIDs {
		if seen[id] {
			continue
		}
		seen[id] = true
		var key string
		if c.conductorClient != nil {
			key = sysdb.BoundShardKey(c, id) // Unbound, the ID is listed under any key
		} else {
			var err error
			if key, err = c.systemDB.KeyHint(c, id); err != nil {
				return nil, err
			}
		}
		if caller != nil && id == caller.workflowID && (key == caller.shardKey || key == "") {
			return nil, models.NewInvalidOptionError(fmt.Sprintf("%s cannot wait for workflow %s from itself: it would never complete", operation, id))
		}
		i, ok := groupOf[key]
		if !ok {
			i = len(groups)
			groupOf[key] = i
			groups = append(groups, waitGroup{shardKey: key})
		}
		groups[i].workflowIDs = append(groups[i].workflowIDs, id)
	}
	return groups, nil
}

// reachesWorkflowsOf reports whether the client c is known to reach host's workflows: those of its
// application through Conductor, or of the same system database as configured.
func (c *dbosContext) reachesWorkflowsOf(host *dbosContext) bool {
	if c.conductorClient != nil {
		return c.config.AppName == host.config.AppName
	}
	return c.sameWaitTarget(host)
}

// Derived contexts, including bound clients, share their original configuration.
// An application name alone cannot identify a Conductor connection.
func (c *dbosContext) sameWaitTarget(other *dbosContext) bool {
	if c.config == other.config {
		return true
	}
	if c.conductorClient != nil || other.conductorClient != nil {
		return false
	}
	if c.config.DatabaseSchema != other.config.DatabaseSchema {
		return false
	}
	switch {
	case c.config.SystemDatabaseBackend != nil || other.config.SystemDatabaseBackend != nil:
		// Different configurations can point at unrelated stores even with the same dialect.
		return false
	case c.config.SystemDBPool != nil || other.config.SystemDBPool != nil:
		return c.config.SystemDBPool == other.config.SystemDBPool
	case c.config.SQLiteSystemDB != nil || other.config.SQLiteSystemDB != nil:
		return c.config.SQLiteSystemDB == other.config.SQLiteSystemDB
	default:
		// Compare URLs as configured. Identical URLs can still refer to separate
		// databases, as with independent SQLite :memory: connections.
		return c.config.DatabaseURL == other.config.DatabaseURL
	}
}

// Skip parking if the call is already cancelled or replay can use a recorded outcome.
func (c *dbosContext) shouldParkOnFirst(wfState *workflowState, stepID int, stepName string) (bool, error) {
	if c.Err() != nil {
		return false, nil
	}
	recorded, err := sysdb.RetryWithResult(c, func() (*sysdb.RecordedResult, error) {
		return c.systemDB.CheckOperationExecution(context.WithoutCancel(c), sysdb.CheckOperationExecutionDBInput{
			WorkflowID: wfState.workflowID,
			StepID:     stepID,
			StepName:   stepName,
		})
	}, sysdb.WithRetrierLogger(c.logger))
	if err != nil {
		return false, models.NewStepExecutionError(wfState.workflowID, stepName, fmt.Errorf("checking operation execution: %w", err))
	}
	return recorded == nil, nil
}

// awaitCompleted checks the workflows every pollInterval, until one is complete, which it returns, with
// first, and until all are otherwise. A workflow that does not exist yet is waited for.
func (c *dbosContext) awaitCompleted(ctx context.Context, groups []waitGroup, first bool, pollInterval time.Duration) (string, error) {
	for {
		if err := sysdb.ContextInterruptionError(ctx, "", "interrupted waiting for workflows"); err != nil {
			return "", err
		}
		completed, err := c.checkWaitGroups(ctx, groups, first)
		if err != nil {
			if interrupted := sysdb.ContextInterruptionError(ctx, "", "interrupted waiting for workflows"); interrupted != nil {
				return "", interrupted
			}
			return "", err
		}
		var pending []waitGroup
		for i, group := range groups {
			if first && len(completed[i]) > 0 {
				return completed[i][0], nil
			}
			group.workflowIDs = withoutIDs(group.workflowIDs, completed[i])
			if len(group.workflowIDs) > 0 {
				pending = append(pending, group)
			}
		}
		if len(pending) == 0 {
			return "", nil
		}
		groups = pending
		sysdb.WaitForRetry(ctx, pollInterval) // Interrupted, the loop returns at its top
	}
}

// withoutIDs returns ids without those in removed, leaving ids itself unchanged.
func withoutIDs(ids, removed []string) []string {
	if len(removed) == 0 {
		return ids
	}
	drop := make(map[string]bool, len(removed))
	for _, id := range removed {
		drop[id] = true
	}
	return slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return drop[id] })
}

// checkWaitGroups returns the complete workflows of each group, read once, one request per group. The
// first error, or with first the first complete workflow, cancels the other requests; none is left
// running on return.
func (c *dbosContext) checkWaitGroups(ctx context.Context, groups []waitGroup, first bool) ([][]string, error) {
	completed := make([][]string, len(groups))
	if len(groups) == 1 {
		ids, err := c.checkWaitGroup(ctx, groups[0], first)
		completed[0] = ids
		return completed, err
	}
	requestCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	// The first cancellation decides the outcome, even if a late reply succeeds.
	found := errors.New("found a completed workflow")
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(len(groups), _WAIT_MAX_CONCURRENT_REQUESTS) {
		wg.Go(func() {
			for requestCtx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= len(groups) {
					return
				}
				ids, err := c.checkWaitGroup(requestCtx, groups[i], first)
				if err != nil {
					cancel(err) // Keeps the first cause: no effect once a winner or another error cancelled
					return
				}
				completed[i] = ids
				if first && len(ids) > 0 {
					cancel(found)
					return
				}
			}
		})
	}
	wg.Wait()
	if context.Cause(requestCtx) == found {
		return completed, nil
	}
	return completed, context.Cause(requestCtx)
}

// checkWaitGroup returns the complete workflows of one group, or with first at least one of them, read once.
func (c *dbosContext) checkWaitGroup(ctx context.Context, group waitGroup, first bool) ([]string, error) {
	if c.conductorClient != nil {
		listed, err := c.listThroughConductor(ctx, sysdb.ListWorkflowsDBInput{WorkflowIDs: group.workflowIDs, Status: sysdb.CompletedStatuses})
		if err != nil {
			return nil, err
		}
		var completed []string
		for _, workflow := range listed {
			if slices.Contains(sysdb.CompletedStatuses, workflow.Status) {
				completed = append(completed, workflow.ID)
			}
		}
		return completed, nil
	}
	input := sysdb.CheckCompletedDBInput{WorkflowIDs: group.workflowIDs, ShardKey: group.shardKey}
	return sysdb.RetryWithResult(ctx, func() ([]string, error) {
		if !first {
			return c.systemDB.CheckCompletedWorkflowIDs(ctx, input)
		}
		workflowID, found, err := c.systemDB.CheckFirstWorkflowID(ctx, input)
		if err != nil || !found {
			return nil, err
		}
		return []string{workflowID}, nil
	}, sysdb.WithRetrierLogger(c.logger))
}

// bindWaitHandles returns the handles' workflow IDs, and ctx with the shard keys the handles carry bound.
func bindWaitHandles[R any](ctx Client, operation string, handles []WorkflowHandle[R]) (Client, []string, error) {
	if ctx == nil {
		return nil, nil, errors.New("ctx cannot be nil")
	}
	workflowIDs := make([]string, len(handles))
	keys := make(map[string]string, len(handles))
	sharded := false
	target, _ := ctx.(*dbosContext)
	for i, handle := range handles {
		if isNilHandle(handle) {
			return nil, nil, models.NewInvalidOptionError(fmt.Sprintf("%s was given a nil handle at index %d", operation, i))
		}
		source, key := handleSource(handle)
		if target != nil && source != nil && !target.sameWaitTarget(source) {
			return nil, nil, models.NewInvalidOptionError(fmt.Sprintf(
				"%s: handle at index %d belongs to a different system database or Conductor client. Pass the context or client that created the handle", operation, i))
		}
		id := handle.GetWorkflowID()
		if other, ok := keys[id]; ok && other != key {
			return nil, nil, models.NewInvalidOptionError(fmt.Sprintf("%s was given workflow %s under two shard keys, %q and %q: wait for each in its own call", operation, id, other, key))
		}
		workflowIDs[i], keys[id] = id, key
		sharded = sharded || key != ""
	}
	if sharded {
		ctx = BindShardKeys(ctx, keys)
	}
	return ctx, workflowIDs, nil
}

// isNilHandle reports whether handle is nil, or a nil pointer, on which no method can be called.
func isNilHandle(handle any) bool {
	if handle == nil {
		return true
	}
	v := reflect.ValueOf(handle)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

// WaitFirst waits for any one of the workflows to complete and returns its handle. When several are
// complete, it returns any of them. A workflow is complete when its status is SUCCESS, ERROR,
// CANCELLED or MAX_RECOVERY_ATTEMPTS_EXCEEDED; one that does not exist yet is waited for.
//
// WaitFirst only observes: it reads no result, so a workflow that failed is returned like any other
// and its error comes from the handle's GetResult, and the other workflows keep running.
//
// While polling, cancellation or a deadline on ctx returns an error matching context.Canceled
// or context.DeadlineExceeded. Use WithWaitPollingInterval to change the polling interval.
// WithWaitSuspend allows the workflow to park even when ctx has its own cancellation signal
// or deadline. Neither wakes a parked workflow.
//
// Within a workflow, WaitFirst is a durable step named DBOS.waitFirst, which records the ID of the
// workflow it returns: a replay returns the same one without waiting. It cannot be called from a step.
//
// No handles, a nil handle, two handles to one workflow, and the calling workflow's own handle are errors.
// All handles must use the same system database and schema or the same Conductor client as ctx.
// For handles from a bound client, pass that client as ctx.
//
// Example:
//
//	pending := []dbos.WorkflowHandle[string]{primary, fallback}
//	for len(pending) > 0 {
//	    done, err := dbos.WaitFirst(ctx, pending)
//	    if err != nil {
//	        return "", err
//	    }
//	    if result, err := done.GetResult(); err == nil {
//	        return result, nil
//	    }
//	    pending = slices.DeleteFunc(pending, func(h dbos.WorkflowHandle[string]) bool {
//	        return h.GetWorkflowID() == done.GetWorkflowID()
//	    })
//	}
func WaitFirst[R any](ctx Client, handles []WorkflowHandle[R], opts ...WaitOption) (WorkflowHandle[R], error) {
	bound, workflowIDs, err := bindWaitHandles(ctx, "WaitFirst", handles)
	if err != nil {
		return nil, err
	}
	winner, err := bound.WaitFirstByID(bound, workflowIDs, opts...)
	if err != nil {
		return nil, err
	}
	i := slices.Index(workflowIDs, winner)
	if i < 0 {
		return nil, fmt.Errorf("WaitFirstByID returned workflow %s, which no handle given to WaitFirst names", winner)
	}
	return handles[i], nil
}

// WaitAll waits for all of the workflows to complete. A workflow is complete when its status is
// SUCCESS, ERROR, CANCELLED or MAX_RECOVERY_ATTEMPTS_EXCEEDED; one that does not exist yet is waited for.
//
// WaitAll only observes: it reads no result, so it returns nil when workflows failed or were
// cancelled. Read each outcome with the handle's GetResult.
//
// It polls until ctx is cancelled or its deadline passes, and then returns an error matching
// context.Canceled or context.DeadlineExceeded. Configure it with WithWaitPollingInterval;
// WithWaitSuspend is refused.
//
// Within a workflow, WaitAll is a durable step named DBOS.waitAll with no output: a replay returns
// without waiting. It cannot be called from a step. With no handles it returns at once and records nothing.
//
// Several handles to one workflow count once. A nil handle and the calling workflow's own handle are errors.
// All handles must use the same system database and schema or the same Conductor client as ctx.
// For handles from a bound client, pass that client as ctx.
//
// Example:
//
//	if err := dbos.WaitAll(ctx, handles); err != nil {
//	    return err
//	}
//	for _, handle := range handles {
//	    result, err := handle.GetResult() // Does not wait: the workflow is complete
//	    // Handle the result or the error
//	}
func WaitAll[R any](ctx Client, handles []WorkflowHandle[R], opts ...WaitOption) error {
	bound, workflowIDs, err := bindWaitHandles(ctx, "WaitAll", handles)
	if err != nil {
		return err
	}
	return bound.WaitAllByID(bound, workflowIDs, opts...)
}

// WaitFirstByID is WaitFirst for workflows named by ID, whatever their result types: it waits for any
// one of them to complete and returns its ID. On a sharded system database, bind the workflows' shard
// keys with BindShardKeys.
//
// Within a workflow, it is a durable step named DBOS.waitFirst, as WaitFirst is.
//
// Example:
//
//	winner, err := dbos.WaitFirstByID(ctx, []string{"order-1", "order-2"})
//	if err != nil {
//	    return err
//	}
//	log.Printf("Workflow %s completed first", winner)
func WaitFirstByID(ctx Client, workflowIDs []string, opts ...WaitOption) (string, error) {
	if ctx == nil {
		return "", errors.New("ctx cannot be nil")
	}
	return ctx.WaitFirstByID(ctx, workflowIDs, opts...)
}

// WaitAllByID is WaitAll for workflows named by ID, whatever their result types: it waits for all of
// them to complete. On a sharded system database, bind the workflows' shard keys with BindShardKeys.
//
// Within a workflow, it is a durable step named DBOS.waitAll, as WaitAll is.
//
// Example:
//
//	err := dbos.WaitAllByID(ctx, []string{"order-1", "order-2"}, dbos.WithWaitPollingInterval(5*time.Second))
func WaitAllByID(ctx Client, workflowIDs []string, opts ...WaitOption) error {
	if ctx == nil {
		return errors.New("ctx cannot be nil")
	}
	return ctx.WaitAllByID(ctx, workflowIDs, opts...)
}
