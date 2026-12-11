package sysdb

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// ObjectStateValue is one stored state value, still encoded, and its format.
type ObjectStateValue struct {
	Value         string `json:"value"`
	Serialization string `json:"serialization"`
}

type GetObjectStateDBInput struct {
	ObjectName string
	ObjectID   string
	Keys       []string // Unset keys are left out of the result
	Tx         Tx
}

type GetObjectStateKeysDBInput struct {
	ObjectName string
	ObjectID   string
	Tx         Tx
}

type WriteObjectStateDBInput struct {
	ObjectName string
	ObjectID   string
	ClearAll   bool                        // Deletes every key first
	ClearKeys  []string                    // Then deletes these
	Values     map[string]ObjectStateValue // Then upserts these
	Tx         Tx
	// With no Tx, the workflow whose step writes: the write commits only while OwnerXID owns it.
	OwnerWorkflowID string
	OwnerXID        string
}

// objectStateOwner is the application whose state every statement reads and writes.
func (s *SysDB) objectStateOwner() (string, error) {
	if s.sharded {
		return "", unsupportedWhenSharded("Durable object state")
	}
	if s.appName == "" {
		return "", errors.New("durable object state requires an application name")
	}
	return s.appName, nil
}

const objectStateScope = `application_name = $1 AND object_name = $2 AND object_id = $3`

// GetObjectState reads the values stored under the keys of one object, in one statement.
func (s *SysDB) GetObjectState(ctx context.Context, input GetObjectStateDBInput) (map[string]ObjectStateValue, error) {
	values := make(map[string]ObjectStateValue, len(input.Keys))
	if len(input.Keys) == 0 && !s.sharded {
		return values, nil
	}
	owner, err := s.objectStateOwner()
	if err != nil {
		return nil, err
	}
	keys, err := encodeArrayParam(s.dialect, input.Keys)
	if err != nil {
		return nil, fmt.Errorf("get object state: %w", err)
	}
	var q Querier = s.pool
	if input.Tx != nil {
		q = input.Tx
	}
	query := s.RenderSQL(`SELECT key, value, serialization FROM %sdurable_object_state WHERE `+objectStateScope+` AND `+dialectAnyClause(s.dialect, "key", 4),
		s.dialect.SchemaPrefix(s.schema))
	rows, err := q.Query(ctx, query, owner, input.ObjectName, input.ObjectID, keys)
	if err != nil {
		return nil, fmt.Errorf("failed to read object state: %w", err)
	}
	for rows.Next() {
		var key, value string
		var serialization *string
		if err := rows.Scan(&key, &value, &serialization); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("failed to read object state: %w", err)
		}
		stored := ObjectStateValue{Value: value}
		if serialization != nil {
			stored.Serialization = *serialization
		}
		values[key] = stored
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("failed to read object state: %w", err)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read object state: %w", err)
	}
	return values, nil
}

// GetObjectStateKeys returns the keys set on one object, sorted in code.
func (s *SysDB) GetObjectStateKeys(ctx context.Context, input GetObjectStateKeysDBInput) ([]string, error) {
	owner, err := s.objectStateOwner()
	if err != nil {
		return nil, err
	}
	var q Querier = s.pool
	if input.Tx != nil {
		q = input.Tx
	}
	query := s.RenderSQL(`SELECT key FROM %sdurable_object_state WHERE `+objectStateScope, s.dialect.SchemaPrefix(s.schema))
	rows, err := q.Query(ctx, query, owner, input.ObjectName, input.ObjectID)
	if err != nil {
		return nil, fmt.Errorf("failed to list object state keys: %w", err)
	}
	keys := []string{}
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("failed to list object state keys: %w", err)
		}
		keys = append(keys, key)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("failed to list object state keys: %w", err)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to list object state keys: %w", err)
	}
	slices.Sort(keys)
	return keys, nil
}

// WriteObjectState applies one write to an object's state, in Tx or in a transaction of its own.
func (s *SysDB) WriteObjectState(ctx context.Context, input WriteObjectStateDBInput) error {
	owner, err := s.objectStateOwner()
	if err != nil {
		return err
	}
	querier := input.Tx
	if querier == nil {
		tx, err := s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return fmt.Errorf("failed to begin object state transaction: %w", err)
		}
		defer tx.Rollback(ctx)
		querier = tx
	}

	schemaPrefix := s.dialect.SchemaPrefix(s.schema)
	if input.ClearAll {
		query := s.RenderSQL(`DELETE FROM %sdurable_object_state WHERE `+objectStateScope, schemaPrefix)
		if _, err := querier.Exec(ctx, query, owner, input.ObjectName, input.ObjectID); err != nil {
			return fmt.Errorf("failed to clear object state: %w", err)
		}
	}
	if len(input.ClearKeys) > 0 {
		keys, err := encodeArrayParam(s.dialect, input.ClearKeys)
		if err != nil {
			return fmt.Errorf("clear object state: %w", err)
		}
		query := s.RenderSQL(`DELETE FROM %sdurable_object_state WHERE `+objectStateScope+` AND `+dialectAnyClause(s.dialect, "key", 4), schemaPrefix)
		if _, err := querier.Exec(ctx, query, owner, input.ObjectName, input.ObjectID, keys); err != nil {
			return fmt.Errorf("failed to clear object state: %w", err)
		}
	}
	if len(input.Values) > 0 {
		// In key order, so concurrent writers lock rows in one order instead of deadlocking.
		keys := slices.Sorted(maps.Keys(input.Values))
		now := s.dialect.NowMsSQL()
		args := make([]any, 0, 6*len(keys))
		tuples := make([]string, 0, len(keys))
		for _, key := range keys {
			n := len(args)
			tuples = append(tuples, fmt.Sprintf("($%d, $%d, $%d, $%d, $%d, $%d, %s)", n+1, n+2, n+3, n+4, n+5, n+6, now))
			args = append(args, owner, input.ObjectName, input.ObjectID, key, input.Values[key].Value, input.Values[key].Serialization)
		}
		query := s.RenderSQL(`INSERT INTO %sdurable_object_state (application_name, object_name, object_id, key, value, serialization, updated_at)
			VALUES `+strings.Join(tuples, ", ")+`
			ON CONFLICT (application_name, object_name, object_id, key) DO UPDATE SET
			value = EXCLUDED.value, serialization = EXCLUDED.serialization, updated_at = EXCLUDED.updated_at`, schemaPrefix)
		if _, err := querier.Exec(ctx, query, args...); err != nil {
			return fmt.Errorf("failed to write object state: %w", err)
		}
	}

	if input.Tx != nil {
		return nil
	}
	// After the writes, in the order a workflow's own writes lock, so the two cannot deadlock.
	if input.OwnerWorkflowID != "" {
		if err := s.checkOwner(ctx, querier, input.OwnerWorkflowID, input.OwnerXID); err != nil {
			return err
		}
	}
	return querier.Commit(ctx)
}
