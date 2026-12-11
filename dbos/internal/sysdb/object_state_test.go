package sysdb

import (
	"context"
	"testing"
	"time"
)

// updated_at is the database's clock, read in the upsert.
func TestWriteObjectStateUsesDatabaseClock(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	const shiftMs = 3_600_000
	s.dialect = shiftedClock{Dialect: s.dialect, shiftMs: shiftMs}
	ctx := context.Background()
	objectID := randomName("clock")

	before := time.Now().UnixMilli()
	if err := s.WriteObjectState(ctx, WriteObjectStateDBInput{
		ObjectName: "Clock",
		ObjectID:   objectID,
		Values:     map[string]ObjectStateValue{"k": {Value: "MQ==", Serialization: "DBOS_JSON"}},
	}); err != nil {
		t.Fatal(err)
	}
	var updatedAt int64
	query := s.RenderSQL(`SELECT updated_at FROM %sdurable_object_state WHERE application_name = $1 AND object_name = $2 AND object_id = $3`,
		s.dialect.SchemaPrefix(s.schema))
	if err := s.pool.QueryRow(ctx, query, s.appName, "Clock", objectID).Scan(&updatedAt); err != nil {
		t.Fatal(err)
	}
	if updatedAt < before+shiftMs/2 {
		t.Fatalf("updated_at %d is the process's clock (%d), not the database's, an hour ahead", updatedAt, before)
	}
}
