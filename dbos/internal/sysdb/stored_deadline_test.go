package sysdb

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/jackc/pgx/v5/pgxpool"
	sqlitelib "modernc.org/sqlite"
)

// newStoredDeadlineSysDB opens a system database on the backend the tests run on:
// SQLite when DBOS_TEST_BACKEND is sqlite, else Postgres or CockroachDB at DBOS_SYSTEM_DATABASE_URL.
func newStoredDeadlineSysDB(t *testing.T) *SysDB {
	t.Helper()
	ctx := context.Background()
	inputs := NewSystemDatabaseInput{
		DatabaseSchema:  "dbos_stored_deadline_test",
		Logger:          slog.New(slog.DiscardHandler),
		DisableListener: true,
	}
	if os.Getenv("DBOS_TEST_BACKEND") == "sqlite" {
		RegisterSQLiteDriver(SQLiteDriver{
			DriverName: "sqlite",
			ErrorCode: func(err error) int {
				var se *sqlitelib.Error
				if errors.As(err, &se) {
					return se.Code()
				}
				return -1
			},
		})
		inputs.DatabaseURL = "sqlite:" + filepath.Join(t.TempDir(), "dbos.db")
	} else {
		databaseURL := os.Getenv("DBOS_SYSTEM_DATABASE_URL")
		if databaseURL == "" {
			password := os.Getenv("PGPASSWORD")
			if password == "" {
				password = "dbos"
			}
			databaseURL = fmt.Sprintf("postgres://postgres:%s@localhost:5432/dbos?sslmode=disable", url.QueryEscape(password))
		}
		inputs.DatabaseURL = databaseURL
		dropSchema := func() {
			pool, err := pgxpool.New(ctx, databaseURL)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			if _, err := pool.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, inputs.DatabaseSchema)); err != nil {
				t.Fatal(err)
			}
		}
		dropSchema()
		t.Cleanup(dropSchema)
	}
	db, err := NewSystemDatabase(ctx, inputs)
	if err != nil {
		t.Fatal(err)
	}
	s, ok := db.(*SysDB)
	if !ok {
		t.Fatalf("the system database is %T, want *SysDB", db)
	}
	t.Cleanup(func() { s.Shutdown(context.Background(), 5*time.Second) })
	return s
}

// The stored delay, deadline and debounce deadline are whole milliseconds. Each must be
// rounded up at the write, so a time with a part below one millisecond is never stored before it.
func TestStoredDeadlinesAreNeverBeforeTheTimeAsked(t *testing.T) {
	ctx := context.Background()
	s := newStoredDeadlineSysDB(t)

	// A time with 0.3 ms and 7 ns past a whole millisecond.
	unrounded := func(offset time.Duration) time.Time {
		return time.UnixMilli(time.Now().Add(offset).UnixMilli()).Add(300*time.Microsecond + 7)
	}
	delayUntil := unrounded(time.Hour)
	deadline := unrounded(2 * time.Hour)
	debounceDeadline := unrounded(3 * time.Hour)

	tx, err := s.pool.BeginTx(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.InsertWorkflowStatus(ctx, InsertWorkflowStatusDBInput{
		Tx: tx,
		Status: models.WorkflowStatus{
			ID:               "stored-deadline-wf",
			Status:           models.WorkflowStatusDelayed,
			Name:             "stored_deadline",
			QueueName:        "stored-deadline-queue",
			ExecutorID:       "local",
			Serialization:    "DBOS_JSON",
			DelayUntil:       delayUntil,
			Deadline:         deadline,
			DebounceDeadline: debounceDeadline,
			IsDebounced:      true,
			DeduplicationID:  "stored-deadline-key",
		},
	})
	if err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	read := func() models.WorkflowStatus {
		t.Helper()
		got, err := s.ListWorkflows(ctx, ListWorkflowsDBInput{WorkflowIDs: []string{"stored-deadline-wf"}})
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 {
			t.Fatalf("got %d workflows, want 1", len(got))
		}
		return got[0]
	}
	notBefore := func(name string, stored, asked time.Time) {
		t.Helper()
		if stored.Before(asked) {
			t.Fatalf("%s stored as %s, before the time asked %s", name, stored.Format(time.RFC3339Nano), asked.Format(time.RFC3339Nano))
		}
	}

	got := read()
	notBefore("DelayUntil", got.DelayUntil, delayUntil)
	notBefore("Deadline", got.Deadline, deadline)
	notBefore("DebounceDeadline", got.DebounceDeadline, debounceDeadline)

	// SetWorkflowDelay writes the delay of a DELAYED workflow.
	newDelay := unrounded(4 * time.Hour)
	tx, err = s.pool.BeginTx(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetWorkflowDelay(ctx, SetWorkflowDelayDBInput{WorkflowID: "stored-deadline-wf", DelayUntil: newDelay, Tx: tx}); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	notBefore("DelayUntil after SetWorkflowDelay", read().DelayUntil, newDelay)
}

// A bounce extends the delay of a debounced workflow. The new delay is stored whole milliseconds,
// rounded up, so it is never before the time asked. The workflow has no debounce deadline, so no cap applies.
func TestBouncedDelayIsNeverBeforeTheTimeAsked(t *testing.T) {
	ctx := context.Background()
	s := newStoredDeadlineSysDB(t)

	tx, err := s.pool.BeginTx(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.InsertWorkflowStatus(ctx, InsertWorkflowStatusDBInput{
		Tx: tx,
		Status: models.WorkflowStatus{
			ID:              "bounced-delay-wf",
			Status:          models.WorkflowStatusDelayed,
			Name:            "bounced_delay",
			QueueName:       "bounced-delay-queue",
			ExecutorID:      "local",
			Serialization:   "DBOS_JSON",
			DelayUntil:      time.Now().Add(time.Hour),
			IsDebounced:     true,
			DeduplicationID: "bounced-delay-key",
		},
	})
	if err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// A time with 0.3 ms and 7 ns past a whole millisecond.
	bounceTo := time.UnixMilli(time.Now().Add(2 * time.Hour).UnixMilli()).Add(300*time.Microsecond + 7)
	input := `"input"`
	result, err := s.DebounceDelayedWorkflow(ctx, DebounceDelayedWorkflowDBInput{
		WorkflowName:    "bounced_delay",
		QueueName:       "bounced-delay-queue",
		DeduplicationID: "bounced-delay-key",
		DelayUntil:      bounceTo,
		Input:           &input,
		Serialization:   "DBOS_JSON",
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.BouncedWorkflowID == nil {
		t.Fatalf("the workflow was not bounced: %+v", result)
	}

	got, err := s.ListWorkflows(ctx, ListWorkflowsDBInput{WorkflowIDs: []string{"bounced-delay-wf"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d workflows, want 1", len(got))
	}
	if got[0].DelayUntil.Before(bounceTo) {
		t.Fatalf("the bounced delay is stored as %s, before the time asked %s", got[0].DelayUntil.Format(time.RFC3339Nano), bounceTo.Format(time.RFC3339Nano))
	}
}
