package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

const currentSchemaVersion = 4

// CurrentSchemaVersionForTest exposes the schema version to the external test
// package. Production code should read the version through Store.SchemaVersion.
const CurrentSchemaVersionForTest = currentSchemaVersion

type Store struct {
	db        *sql.DB
	clusterID string
	path      string
	mu        sync.RWMutex
	closed    bool
}

func Open(ctx context.Context, path, clusterID string) (*Store, error) {
	if err := validateID("cluster id", clusterID); err != nil {
		return nil, err
	}
	if path == "" {
		return nil, fmt.Errorf("database path is required")
	}
	if path != ":memory:" && !strings.HasPrefix(path, "file:") {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, fmt.Errorf("create database directory: %w", err)
		}
	}
	dsn := path
	if path == ":memory:" {
		dsn = "file:servicefederator-memory?mode=memory&cache=shared"
	} else if !strings.HasPrefix(path, "file:") {
		dsn = "file:" + filepath.ToSlash(path)
	}
	separator := "?"
	if strings.Contains(dsn, "?") {
		separator = "&"
	}
	dsn += separator + "_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	store := &Store{db: db, clusterID: clusterID, path: path}
	if err := store.migrate(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO metadata(key, value) VALUES('cluster_id', ?) ON CONFLICT(key) DO NOTHING`, clusterID); err != nil {
		db.Close()
		return nil, fmt.Errorf("persist cluster identity: %w", err)
	}
	var storedID string
	if err := db.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key='cluster_id'`).Scan(&storedID); err != nil {
		db.Close()
		return nil, fmt.Errorf("read cluster identity: %w", err)
	}
	if storedID != clusterID {
		db.Close()
		return nil, fmt.Errorf("database belongs to cluster %q, not %q", storedID, clusterID)
	}
	return store, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.db.Close()
}

func (s *Store) DB() *sql.DB       { return s.db }
func (s *Store) ClusterID() string { return s.clusterID }
func (s *Store) Path() string      { return s.path }

func (s *Store) SchemaVersion(ctx context.Context) (int, error) {
	if err := s.ensureOpen(); err != nil {
		return 0, err
	}
	var version int
	if err := s.db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return 0, fmt.Errorf("read schema version: %w", err)
	}
	return version, nil
}

func (s *Store) ensureOpen() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	return nil
}

func (s *Store) migrate(ctx context.Context) error {
	var version int
	if err := s.db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return fmt.Errorf("read schema version: %w", err)
	}
	if version > currentSchemaVersion {
		return fmt.Errorf("database schema %d is newer than supported %d", version, currentSchemaVersion)
	}
	if version == 0 {
		if err := s.createCurrentSchema(ctx); err != nil {
			return err
		}
		return nil
	}
	if version == 1 {
		if err := s.migrateLegacyV1(ctx); err != nil {
			return err
		}
		version = 2
	}
	if version == 2 {
		if err := s.migrateV2ToV3(ctx); err != nil {
			return err
		}
		version = 3
	}
	if version == 3 {
		if err := s.migrateV3ToV4(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) createCurrentSchema(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin schema transaction: %w", err)
	}
	defer tx.Rollback()
	for _, statement := range currentSchemaStatements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("create schema: %w; statement=%s", err, compactSQL(statement))
		}
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version=%d`, currentSchemaVersion)); err != nil {
		return fmt.Errorf("set schema version: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit schema: %w", err)
	}
	return nil
}

var currentSchemaStatements = []string{
	`CREATE TABLE IF NOT EXISTS metadata (
		key TEXT PRIMARY KEY,
		value TEXT NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS peers (
		id TEXT PRIMARY KEY,
		base_url TEXT NOT NULL,
		priority INTEGER NOT NULL DEFAULT 100,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS services (
		uid TEXT PRIMARY KEY,
		cluster_id TEXT NOT NULL,
		namespace TEXT NOT NULL,
		name TEXT NOT NULL,
		generation INTEGER NOT NULL,
		revision INTEGER NOT NULL,
		ports_json TEXT NOT NULL,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		UNIQUE(cluster_id, namespace, name),
		CHECK(generation > 0),
		CHECK(revision > 0)
	)`,
	`CREATE TABLE IF NOT EXISTS endpoints (
		uid TEXT PRIMARY KEY,
		service_uid TEXT NOT NULL REFERENCES services(uid) ON DELETE CASCADE,
		host TEXT NOT NULL,
		instance_generation INTEGER NOT NULL,
		zone TEXT NOT NULL DEFAULT '',
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		CHECK(instance_generation > 0)
	)`,
	`CREATE INDEX IF NOT EXISTS endpoints_service_idx ON endpoints(service_uid)`,
	`CREATE TABLE IF NOT EXISTS export_heads (
		service_uid TEXT PRIMARY KEY REFERENCES services(uid) ON DELETE CASCADE,
		epoch INTEGER NOT NULL,
		last_record_json TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		CHECK(epoch > 0)
	)`,
	`CREATE TABLE IF NOT EXISTS peer_sequences (
		peer_id TEXT PRIMARY KEY REFERENCES peers(id) ON DELETE CASCADE,
		next_outbound INTEGER NOT NULL DEFAULT 1,
		outbound_ack INTEGER NOT NULL DEFAULT 0,
		inbound_ack INTEGER NOT NULL DEFAULT 0,
		updated_at TEXT NOT NULL,
		CHECK(next_outbound > 0),
		CHECK(outbound_ack >= 0),
		CHECK(inbound_ack >= 0)
	)`,
	`CREATE TABLE IF NOT EXISTS outbox (
		peer_id TEXT NOT NULL REFERENCES peers(id) ON DELETE CASCADE,
		sequence INTEGER NOT NULL,
		record_id TEXT NOT NULL,
		record_json TEXT NOT NULL,
		digest TEXT NOT NULL,
		queued_at TEXT NOT NULL,
		acked_at TEXT,
		attempt_count INTEGER NOT NULL DEFAULT 0,
		last_error TEXT NOT NULL DEFAULT '',
		PRIMARY KEY(peer_id, sequence),
		UNIQUE(peer_id, record_id),
		CHECK(sequence > 0)
	)`,
	`CREATE INDEX IF NOT EXISTS outbox_pending_idx ON outbox(peer_id, acked_at, sequence)`,
	`CREATE TABLE IF NOT EXISTS inbox (
		source_cluster TEXT NOT NULL,
		sequence INTEGER NOT NULL,
		record_id TEXT NOT NULL,
		record_json TEXT NOT NULL,
		digest TEXT NOT NULL,
		status TEXT NOT NULL,
		received_at TEXT NOT NULL,
		applied_at TEXT,
		error TEXT NOT NULL DEFAULT '',
		PRIMARY KEY(source_cluster, sequence),
		UNIQUE(source_cluster, record_id),
		CHECK(sequence > 0),
		CHECK(status IN ('received','applied','rejected'))
	)`,
	`CREATE INDEX IF NOT EXISTS inbox_status_idx ON inbox(status, source_cluster, sequence)`,
	`CREATE TABLE IF NOT EXISTS inbox_archive (
		source_cluster TEXT NOT NULL,
		sequence INTEGER NOT NULL,
		record_id TEXT NOT NULL,
		digest TEXT NOT NULL,
		status TEXT NOT NULL,
		received_at TEXT NOT NULL,
		applied_at TEXT,
		compacted_at TEXT NOT NULL,
		PRIMARY KEY(source_cluster, sequence),
		CHECK(sequence > 0),
		CHECK(status IN ('applied','rejected'))
	)`,
	`CREATE TABLE IF NOT EXISTS inbox_compactions (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		source_cluster TEXT NOT NULL,
		from_sequence INTEGER NOT NULL,
		to_sequence INTEGER NOT NULL,
		ack_before INTEGER NOT NULL,
		ack_after INTEGER NOT NULL,
		rows_compacted INTEGER NOT NULL,
		tree_digest TEXT NOT NULL,
		created_at TEXT NOT NULL,
		CHECK(from_sequence > 0),
		CHECK(to_sequence >= from_sequence),
		CHECK(rows_compacted > 0),
		CHECK(ack_after = ack_before)
	)`,
	`CREATE INDEX IF NOT EXISTS inbox_compactions_source_idx ON inbox_compactions(source_cluster, id)`,
	`CREATE TABLE IF NOT EXISTS remote_exports (
		source_cluster TEXT NOT NULL,
		service_uid TEXT NOT NULL,
		namespace TEXT NOT NULL,
		name TEXT NOT NULL,
		epoch INTEGER NOT NULL,
		generation INTEGER NOT NULL,
		withdrawn INTEGER NOT NULL,
		record_json TEXT NOT NULL,
		digest TEXT NOT NULL,
		received_sequence INTEGER NOT NULL,
		updated_at TEXT NOT NULL,
		PRIMARY KEY(source_cluster, service_uid),
		CHECK(epoch > 0),
		CHECK(received_sequence > 0)
	)`,
	`CREATE INDEX IF NOT EXISTS remote_exports_key_idx ON remote_exports(namespace, name, withdrawn, source_cluster)`,
	`CREATE TABLE IF NOT EXISTS decisions (
		namespace TEXT NOT NULL,
		name TEXT NOT NULL,
		revision INTEGER NOT NULL,
		decision_json TEXT NOT NULL,
		created_at TEXT NOT NULL,
		PRIMARY KEY(namespace, name, revision)
	)`,
	`CREATE TABLE IF NOT EXISTS decision_heads (
		namespace TEXT NOT NULL,
		name TEXT NOT NULL,
		revision INTEGER NOT NULL,
		PRIMARY KEY(namespace, name)
	)`,
	`CREATE TABLE IF NOT EXISTS imports (
		id TEXT PRIMARY KEY,
		namespace TEXT NOT NULL,
		name TEXT NOT NULL,
		decision_revision INTEGER NOT NULL,
		ports_json TEXT NOT NULL,
		sources_json TEXT NOT NULL,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		UNIQUE(namespace, name)
	)`,
	`CREATE TABLE IF NOT EXISTS import_endpoints (
		import_id TEXT NOT NULL REFERENCES imports(id) ON DELETE CASCADE,
		uid TEXT NOT NULL,
		host TEXT NOT NULL,
		instance_generation INTEGER NOT NULL,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		PRIMARY KEY(import_id, uid)
	)`,
	`CREATE TABLE IF NOT EXISTS endpoint_sources (
		import_id TEXT NOT NULL,
		endpoint_uid TEXT NOT NULL,
		source_cluster TEXT NOT NULL,
		service_uid TEXT NOT NULL,
		export_epoch INTEGER NOT NULL,
		PRIMARY KEY(import_id, endpoint_uid, source_cluster, service_uid),
		FOREIGN KEY(import_id, endpoint_uid) REFERENCES import_endpoints(import_id, uid) ON DELETE CASCADE
	)`,
	`CREATE TABLE IF NOT EXISTS probes (
		probe_key TEXT PRIMARY KEY,
		source_cluster TEXT NOT NULL,
		service_uid TEXT NOT NULL,
		export_epoch INTEGER NOT NULL,
		endpoint_uid TEXT NOT NULL,
		instance_generation INTEGER NOT NULL,
		port_name TEXT NOT NULL,
		result_json TEXT NOT NULL,
		healthy INTEGER NOT NULL,
		checked_at TEXT NOT NULL,
		lease_until TEXT NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS probes_endpoint_idx ON probes(endpoint_uid, instance_generation, lease_until)`,
	`CREATE TABLE IF NOT EXISTS receipts (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		kind TEXT NOT NULL,
		source_cluster TEXT NOT NULL,
		service_uid TEXT NOT NULL,
		epoch INTEGER NOT NULL,
		sequence INTEGER NOT NULL,
		namespace TEXT NOT NULL,
		name TEXT NOT NULL,
		detail TEXT NOT NULL,
		created_at TEXT NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS receipts_source_idx ON receipts(source_cluster, sequence, id)`,
}

func compactSQL(value string) string {
	return strings.Join(strings.Fields(value), " ")
}

func marshalJSON(value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func unmarshalJSON(value string, target any) error {
	if err := json.Unmarshal([]byte(value), target); err != nil {
		return fmt.Errorf("decode persisted json: %w", err)
	}
	return nil
}

func dbTime(value time.Time) string {
	return value.UTC().Format(time.RFC3339Nano)
}

func parseDBTime(value string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse database timestamp %q: %w", value, err)
	}
	return parsed, nil
}
