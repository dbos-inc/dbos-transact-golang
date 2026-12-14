package sysdb

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
)

// SQLite migration numbering mirrors pg numbering (matching Python's
// sqlite_migrations list). pg migrations with no SQLite counterpart (see
// BuildSqliteMigrations) have their version numbers skipped, not renumbered.

//go:embed migrations/sqlite/1_initial_dbos_schema.sql
var sqliteMigration1SQL string

//go:embed migrations/sqlite/2_add_queue_partition_key.sql
var sqliteMigration2SQL string

//go:embed migrations/sqlite/3_add_workflow_status_index.sql
var sqliteMigration3SQL string

//go:embed migrations/sqlite/4_add_forked_from.sql
var sqliteMigration4SQL string

//go:embed migrations/sqlite/5_add_step_timestamps.sql
var sqliteMigration5SQL string

//go:embed migrations/sqlite/6_add_workflow_events_history.sql
var sqliteMigration6SQL string

//go:embed migrations/sqlite/7_add_owner_xid.sql
var sqliteMigration7SQL string

//go:embed migrations/sqlite/8_add_parent_workflow_id.sql
var sqliteMigration8SQL string

//go:embed migrations/sqlite/9_add_workflow_schedules.sql
var sqliteMigration9SQL string

//go:embed migrations/sqlite/11_add_serialization_columns.sql
var sqliteMigration11SQL string

//go:embed migrations/sqlite/12_add_notifications_consumed.sql
var sqliteMigration12SQL string

//go:embed migrations/sqlite/13_add_application_versions.sql
var sqliteMigration13SQL string

//go:embed migrations/sqlite/15_add_workflow_schedule_columns.sql
var sqliteMigration15SQL string

//go:embed migrations/sqlite/16_add_delay_until.sql
var sqliteMigration16SQL string

//go:embed migrations/sqlite/17_add_workflow_schedule_queue_name.sql
var sqliteMigration17SQL string

//go:embed migrations/sqlite/18_add_was_forked_from.sql
var sqliteMigration18SQL string

//go:embed migrations/sqlite/19_add_operation_outputs_completed_at_index.sql
var sqliteMigration19SQL string

//go:embed migrations/sqlite/21_create_queues_table.sql
var sqliteMigration21SQL string

//go:embed migrations/sqlite/22_drop_forked_from_index.sql
var sqliteMigration22SQL string

//go:embed migrations/sqlite/23_create_partial_forked_from_index.sql
var sqliteMigration23SQL string

//go:embed migrations/sqlite/24_drop_parent_workflow_id_index.sql
var sqliteMigration24SQL string

//go:embed migrations/sqlite/25_create_partial_parent_workflow_id_index.sql
var sqliteMigration25SQL string

//go:embed migrations/sqlite/26_drop_executor_id_index.sql
var sqliteMigration26SQL string

//go:embed migrations/sqlite/27_create_partial_dedup_id_index.sql
var sqliteMigration27SQL string

//go:embed migrations/sqlite/28_drop_dedup_id_constraint.sql
var sqliteMigration28SQL string

//go:embed migrations/sqlite/29_create_pending_index.sql
var sqliteMigration29SQL string

//go:embed migrations/sqlite/30_create_failed_index.sql
var sqliteMigration30SQL string

//go:embed migrations/sqlite/31_drop_status_index.sql
var sqliteMigration31SQL string

//go:embed migrations/sqlite/32_create_in_flight_index.sql
var sqliteMigration32SQL string

//go:embed migrations/sqlite/33_add_rate_limited.sql
var sqliteMigration33SQL string

//go:embed migrations/sqlite/34_create_rate_limited_index.sql
var sqliteMigration34SQL string

//go:embed migrations/sqlite/35_drop_queue_status_started_index.sql
var sqliteMigration35SQL string

//go:embed migrations/sqlite/36_add_completed_at.sql
var sqliteMigration36SQL string

//go:embed migrations/sqlite/37_create_started_at_index.sql
var sqliteMigration37SQL string

// pg migrations 38 and 39 (plpgsql functions/triggers) have no SQLite
// counterpart and are omitted.

//go:embed migrations/sqlite/40_add_attributes.sql
var sqliteMigration40SQL string

//go:embed migrations/sqlite/41_add_schedule_name.sql
var sqliteMigration41SQL string

//go:embed migrations/sqlite/42_add_debounce_columns.sql
var sqliteMigration42SQL string

// pg migrations 43 and 44 (dropping plpgsql triggers) have no SQLite
// counterpart and are omitted.

//go:embed migrations/sqlite/45_create_partition_dequeue_index.sql
var sqliteMigration45SQL string

//go:embed migrations/sqlite/46_create_partition_dequeue_index_v2.sql
var sqliteMigration46SQL string

//go:embed migrations/sqlite/47_drop_partition_dequeue_index.sql
var sqliteMigration47SQL string

//go:embed migrations/sqlite/100_add_workflow_status_application_name.sql
var sqliteMigration100SQL string

//go:embed migrations/sqlite/101_add_queues_application_name.sql
var sqliteMigration101SQL string

//go:embed migrations/sqlite/102_add_workflow_schedules_application_name.sql
var sqliteMigration102SQL string

//go:embed migrations/sqlite/103_add_application_versions_application_name.sql
var sqliteMigration103SQL string

//go:embed migrations/sqlite/104_add_operation_outputs_application_name.sql
var sqliteMigration104SQL string

// pg migration 105 rewrites the enqueue_workflow stored function; SQLite has
// none and omits the version.

//go:embed migrations/sqlite/106_create_application_versions_owner_index.sql
var sqliteMigration106SQL string

//go:embed migrations/sqlite/107_create_application_versions_unclaimed_index.sql
var sqliteMigration107SQL string

//go:embed migrations/sqlite/108_add_queue_partition_limits.sql
var sqliteMigration108SQL string

//go:embed migrations/sqlite/109_create_workflow_payload_tables.sql
var sqliteMigration109SQL string

//go:embed migrations/sqlite/110_add_operation_outputs_retention_timestamp.sql
var sqliteMigration110SQL string

//go:embed migrations/sqlite/111_create_operation_outputs_retention_index.sql
var sqliteMigration111SQL string

//go:embed migrations/sqlite/112_drop_operation_outputs_foreign_key.sql
var sqliteMigration112SQL string

//go:embed migrations/sqlite/114_drop_notifications_index.sql
var sqliteMigration114SQL string

//go:embed migrations/sqlite/115_create_in_flight_index_v2.sql
var sqliteMigration115SQL string

//go:embed migrations/sqlite/116_drop_in_flight_index.sql
var sqliteMigration116SQL string

//go:embed migrations/sqlite/117_create_partition_dequeue_index_v3.sql
var sqliteMigration117SQL string

//go:embed migrations/sqlite/118_drop_partition_dequeue_index_v2.sql
var sqliteMigration118SQL string

//go:embed migrations/sqlite/119_create_operation_outputs_completed_at_index_v2.sql
var sqliteMigration119SQL string

//go:embed migrations/sqlite/120_drop_operation_outputs_completed_at_index.sql
var sqliteMigration120SQL string

//go:embed migrations/sqlite/121_add_notifications_consumed_by_function_id.sql
var sqliteMigration121SQL string

//go:embed migrations/sqlite/122_add_workflow_status_deadline_index.sql
var sqliteMigration122SQL string

//go:embed migrations/sqlite/123_add_workflow_status_creator_xid.sql
var sqliteMigration123SQL string

//go:embed migrations/sqlite/124_create_application_versions_timestamp_index.sql
var sqliteMigration124SQL string

//go:embed migrations/sqlite/125_create_application_versions_owner_timestamp_index.sql
var sqliteMigration125SQL string

//go:embed migrations/sqlite/126_add_workflow_status_suspend_key.sql
var sqliteMigration126SQL string

//go:embed migrations/sqlite/127_create_workflow_status_suspended_index.sql
var sqliteMigration127SQL string

//go:embed migrations/sqlite/128_create_workflow_status_deadline_index_v2.sql
var sqliteMigration128SQL string

//go:embed migrations/sqlite/129_drop_workflow_status_deadline_index.sql
var sqliteMigration129SQL string

//go:embed migrations/sqlite/131_create_external_objects.sql
var sqliteMigration131SQL string

//go:embed migrations/sqlite/134_add_workflow_status_archive_pending.sql
var sqliteMigration134SQL string

//go:embed migrations/sqlite/135_create_workflow_status_archive_pending_index.sql
var sqliteMigration135SQL string

//go:embed migrations/sqlite/136_add_workflow_status_result_waiter_ids.sql
var sqliteMigration136SQL string

//go:embed migrations/sqlite/137_add_workflow_status_object_columns.sql
var sqliteMigration137SQL string

//go:embed migrations/sqlite/138_create_durable_object_state.sql
var sqliteMigration138SQL string

//go:embed migrations/sqlite/139_add_workflow_schedules_object_columns.sql
var sqliteMigration139SQL string

//go:embed migrations/sqlite/140_create_workflow_status_object_index.sql
var sqliteMigration140SQL string

//go:embed migrations/sqlite/142_create_workflow_status_object_id_index.sql
var sqliteMigration142SQL string

// BuildSqliteMigrations returns the SQLite migration list. Versions mirror pg
// numbering (matching Python's sqlite_migrations); pg migrations 10, 14, 20,
// 38, 39, 43, 44, 105, 113, 130, 132, 133, and 141 have no SQLite counterpart and are omitted.
func BuildSqliteMigrations() []MigrationFile {
	return []MigrationFile{
		{Version: 1, SQL: sqliteMigration1SQL},
		{Version: 2, SQL: sqliteMigration2SQL},
		{Version: 3, SQL: sqliteMigration3SQL},
		{Version: 4, SQL: sqliteMigration4SQL},
		{Version: 5, SQL: sqliteMigration5SQL},
		{Version: 6, SQL: sqliteMigration6SQL},
		{Version: 7, SQL: sqliteMigration7SQL},
		{Version: 8, SQL: sqliteMigration8SQL},
		{Version: 9, SQL: sqliteMigration9SQL},
		{Version: 11, SQL: sqliteMigration11SQL},
		{Version: 12, SQL: sqliteMigration12SQL},
		{Version: 13, SQL: sqliteMigration13SQL},
		{Version: 15, SQL: sqliteMigration15SQL},
		{Version: 16, SQL: sqliteMigration16SQL},
		{Version: 17, SQL: sqliteMigration17SQL},
		{Version: 18, SQL: sqliteMigration18SQL},
		{Version: 19, SQL: sqliteMigration19SQL},
		{Version: 21, SQL: sqliteMigration21SQL},
		{Version: 22, SQL: sqliteMigration22SQL},
		{Version: 23, SQL: sqliteMigration23SQL},
		{Version: 24, SQL: sqliteMigration24SQL},
		{Version: 25, SQL: sqliteMigration25SQL},
		{Version: 26, SQL: sqliteMigration26SQL},
		{Version: 27, SQL: sqliteMigration27SQL},
		{Version: 28, SQL: sqliteMigration28SQL},
		{Version: 29, SQL: sqliteMigration29SQL},
		{Version: 30, SQL: sqliteMigration30SQL},
		{Version: 31, SQL: sqliteMigration31SQL},
		{Version: 32, SQL: sqliteMigration32SQL},
		{Version: 33, SQL: sqliteMigration33SQL},
		{Version: 34, SQL: sqliteMigration34SQL},
		{Version: 35, SQL: sqliteMigration35SQL},
		{Version: 36, SQL: sqliteMigration36SQL},
		{Version: 37, SQL: sqliteMigration37SQL},
		{Version: 40, SQL: sqliteMigration40SQL},
		{Version: 41, SQL: sqliteMigration41SQL},
		{Version: 42, SQL: sqliteMigration42SQL},
		{Version: 45, SQL: sqliteMigration45SQL},
		{Version: 46, SQL: sqliteMigration46SQL},
		{Version: 47, SQL: sqliteMigration47SQL},
		// Versions from SharedMigrationBase on are defined identically by
		// every DBOS SDK; new migrations must be added to all of them.
		{Version: 100, SQL: sqliteMigration100SQL},
		{Version: 101, SQL: sqliteMigration101SQL},
		{Version: 102, SQL: sqliteMigration102SQL},
		{Version: 103, SQL: sqliteMigration103SQL},
		{Version: 104, SQL: sqliteMigration104SQL},
		{Version: 106, SQL: sqliteMigration106SQL},
		{Version: 107, SQL: sqliteMigration107SQL},
		{Version: 108, SQL: sqliteMigration108SQL},
		{Version: 109, SQL: sqliteMigration109SQL},
		{Version: 110, SQL: sqliteMigration110SQL},
		{Version: 111, SQL: sqliteMigration111SQL},
		{Version: 112, SQL: sqliteMigration112SQL},
		{Version: 114, SQL: sqliteMigration114SQL},
		{Version: 115, SQL: sqliteMigration115SQL},
		{Version: 116, SQL: sqliteMigration116SQL},
		{Version: 117, SQL: sqliteMigration117SQL},
		{Version: 118, SQL: sqliteMigration118SQL},
		{Version: 119, SQL: sqliteMigration119SQL},
		{Version: 120, SQL: sqliteMigration120SQL},
		{Version: 121, SQL: sqliteMigration121SQL},
		{Version: 122, SQL: sqliteMigration122SQL},
		{Version: 123, SQL: sqliteMigration123SQL},
		{Version: 124, SQL: sqliteMigration124SQL},
		{Version: 125, SQL: sqliteMigration125SQL},
		{Version: 126, SQL: sqliteMigration126SQL},
		{Version: 127, SQL: sqliteMigration127SQL},
		{Version: 128, SQL: sqliteMigration128SQL},
		{Version: 129, SQL: sqliteMigration129SQL},
		{Version: 131, SQL: sqliteMigration131SQL},
		{Version: 134, SQL: sqliteMigration134SQL},
		{Version: 135, SQL: sqliteMigration135SQL},
		{Version: 136, SQL: sqliteMigration136SQL},
		{Version: 137, SQL: sqliteMigration137SQL},
		{Version: 138, SQL: sqliteMigration138SQL},
		{Version: 139, SQL: sqliteMigration139SQL},
		{Version: 140, SQL: sqliteMigration140SQL},
		{Version: 142, SQL: sqliteMigration142SQL},
	}
}

// VerifySqliteMigrations checks the schema is at the version this build requires,
// creating and changing nothing.
func VerifySqliteMigrations(ctx context.Context, db *sql.DB, databaseLabel string, logger *slog.Logger) error {
	migrations := BuildSqliteMigrations()
	requiredVersion := migrations[len(migrations)-1].Version

	var currentVersion int64
	var exists int
	err := db.QueryRowContext(ctx,
		`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?`,
		MigrationTable).Scan(&exists)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("failed to probe sqlite_master: %v", err)
	}
	if err == nil {
		if err := db.QueryRowContext(ctx,
			fmt.Sprintf(`SELECT version FROM %s LIMIT 1`, MigrationTable)).Scan(&currentVersion); err != nil &&
			!errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("failed to read current migration version: %v", err)
		}
	}

	// A database ahead of this build belongs to a newer peer, which the migration runner also tolerates.
	if currentVersion < requiredVersion {
		return models.NewUnmigratedDatabaseError(databaseLabel, currentVersion, requiredVersion)
	}
	logger.Debug("System database schema version satisfies the required version", "current_version", currentVersion, "required_version", requiredVersion)
	return nil
}

func RunSqliteMigrations(ctx context.Context, db *sql.DB, logger *slog.Logger) error {
	migrations := BuildSqliteMigrations()

	// IF NOT EXISTS: several processes can start on a new database at once.
	if _, err := db.ExecContext(ctx,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (version INTEGER NOT NULL PRIMARY KEY)`, MigrationTable)); err != nil {
		return fmt.Errorf("failed to create migrations table: %w", err)
	}

	// Read current version (single-row table).
	var currentVersion int64
	if err := db.QueryRowContext(ctx,
		fmt.Sprintf(`SELECT version FROM %s LIMIT 1`, MigrationTable)).Scan(&currentVersion); err != nil &&
		!errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("failed to read current migration version: %w", err)
	}

	for _, m := range migrations {
		if m.Version <= currentVersion {
			continue
		}
		if err := applySqliteMigration(ctx, db, m, logger); err != nil {
			return err
		}
		currentVersion = m.Version
	}
	return nil
}

// applySqliteMigration reads the version again inside its write transaction and
// skips a migration that another process applied since the caller read it.
func applySqliteMigration(
	ctx context.Context,
	db *sql.DB,
	m MigrationFile,
	logger *slog.Logger,
) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin transaction for migration %d: %w", m.Version, err)
	}
	defer func() { _ = tx.Rollback() }()

	var applied int64
	hasRow := true
	if err := tx.QueryRowContext(ctx,
		fmt.Sprintf(`SELECT version FROM %s LIMIT 1`, MigrationTable)).Scan(&applied); err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("failed to read current migration version: %w", err)
		}
		hasRow = false
	}
	if applied >= m.Version {
		return nil
	}

	body := strings.TrimSpace(m.SQL)
	for _, stmt := range splitSqliteStatements(body) {
		if logger != nil {
			logger.Debug("applying sqlite migration statement", "version", m.Version, "stmt_prefix", firstNonEmptyLine(stmt))
		}
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("failed to execute migration %d: %w", m.Version, err)
		}
	}

	if !hasRow {
		if _, err := tx.ExecContext(ctx,
			fmt.Sprintf(`INSERT INTO %s (version) VALUES (?)`, MigrationTable), m.Version); err != nil {
			return fmt.Errorf("failed to insert migration version %d: %w", m.Version, err)
		}
	} else {
		if _, err := tx.ExecContext(ctx,
			fmt.Sprintf(`UPDATE %s SET version = ?`, MigrationTable), m.Version); err != nil {
			return fmt.Errorf("failed to update migration version to %d: %w", m.Version, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit migration %d: %w", m.Version, err)
	}
	return nil
}

func splitSqliteStatements(body string) []string {
	var clean strings.Builder
	for _, line := range strings.Split(body, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}
		clean.WriteString(line)
		clean.WriteByte('\n')
	}
	parts := strings.Split(clean.String(), ";")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		s := strings.TrimSpace(p)
		if s == "" {
			continue
		}
		out = append(out, s)
	}
	return out
}

func firstNonEmptyLine(s string) string {
	for line := range strings.SplitSeq(s, "\n") {
		t := strings.TrimSpace(line)
		if t != "" {
			if len(t) > 80 {
				return t[:80] + "..."
			}
			return t
		}
	}
	return ""
}
