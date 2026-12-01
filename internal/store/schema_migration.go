package store

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"time"
)

type LegacyImport struct {
	SourceCluster string
	Namespace     string
	Name          string
	ServiceUID    string
	EndpointUID   string
	EndpointHost  string
	EndpointPort  int
	ServicePort   int
}

// CreateLegacyV1 creates the database written by ServiceFederator's first fixed
// two-cluster publisher. It is kept as an executable stock-data generator, not
// as a test-only schema approximation.
func CreateLegacyV1(ctx context.Context, path, localCluster string, records []LegacyImport) error {
	if len(records) == 0 {
		return fmt.Errorf("at least one legacy import is required")
	}
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		return fmt.Errorf("open legacy database: %w", err)
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin legacy transaction: %w", err)
	}
	defer tx.Rollback()
	statements := []string{
		`CREATE TABLE legacy_metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)`,
		`CREATE TABLE legacy_imports (
			source_cluster TEXT NOT NULL,
			namespace TEXT NOT NULL,
			name TEXT NOT NULL,
			service_uid TEXT NOT NULL,
			endpoint_uid TEXT NOT NULL,
			endpoint_host TEXT NOT NULL,
			endpoint_port INTEGER NOT NULL,
			service_port INTEGER NOT NULL,
			PRIMARY KEY(source_cluster, service_uid, endpoint_uid)
		)`,
	}
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("create legacy schema: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO legacy_metadata(key,value) VALUES('cluster_id',?)`, localCluster); err != nil {
		return fmt.Errorf("write legacy cluster: %w", err)
	}
	for _, record := range records {
		if _, err := tx.ExecContext(ctx, `INSERT INTO legacy_imports(
			source_cluster,namespace,name,service_uid,endpoint_uid,endpoint_host,endpoint_port,service_port
		) VALUES(?,?,?,?,?,?,?,?)`, record.SourceCluster, record.Namespace, record.Name, record.ServiceUID,
			record.EndpointUID, record.EndpointHost, record.EndpointPort, record.ServicePort); err != nil {
			return fmt.Errorf("write legacy import: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `PRAGMA user_version=1`); err != nil {
		return fmt.Errorf("set legacy version: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit legacy database: %w", err)
	}
	return nil
}

func (s *Store) migrateLegacyV1(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin v1 migration: %w", err)
	}
	defer tx.Rollback()
	var exists int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='legacy_imports'`).Scan(&exists); err != nil {
		return fmt.Errorf("detect legacy table: %w", err)
	}
	if exists != 1 {
		return fmt.Errorf("schema version 1 is missing legacy_imports")
	}
	for _, statement := range currentSchemaStatements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("prepare current schema during v1 migration: %w", err)
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT source_cluster,namespace,name,service_uid,endpoint_uid,endpoint_host,endpoint_port,service_port
		FROM legacy_imports ORDER BY source_cluster,namespace,name,service_uid,endpoint_uid`)
	if err != nil {
		return fmt.Errorf("read legacy imports: %w", err)
	}
	groups := make(map[string][]LegacyImport)
	order := make([]string, 0)
	for rows.Next() {
		var record LegacyImport
		if err := rows.Scan(&record.SourceCluster, &record.Namespace, &record.Name, &record.ServiceUID,
			&record.EndpointUID, &record.EndpointHost, &record.EndpointPort, &record.ServicePort); err != nil {
			rows.Close()
			return fmt.Errorf("scan legacy import: %w", err)
		}
		key := record.SourceCluster + "\x00" + record.ServiceUID
		if _, ok := groups[key]; !ok {
			order = append(order, key)
		}
		groups[key] = append(groups[key], record)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close legacy rows: %w", err)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate legacy imports: %w", err)
	}
	sort.Strings(order)
	now := time.Now().UTC()
	keys := make(map[string]ServiceKey)
	for index, groupKey := range order {
		group := groups[groupKey]
		first := group[0]
		record := ExportRecord{
			ID:            fmt.Sprintf("legacy-%s-%s", first.SourceCluster, first.ServiceUID),
			SourceCluster: first.SourceCluster,
			ServiceUID:    first.ServiceUID,
			Namespace:     first.Namespace,
			Name:          first.Name,
			Epoch:         1,
			Generation:    1,
			Ports: []PortContract{{
				Name: "http", Protocol: ProtocolHTTP, Port: first.ServicePort, TargetPort: first.EndpointPort,
			}},
			CreatedAt: now,
		}
		for _, legacy := range group {
			record.Endpoints = append(record.Endpoints, Endpoint{
				UID: legacy.EndpointUID, ServiceUID: legacy.ServiceUID, Host: legacy.EndpointHost, InstanceGeneration: 1,
			})
		}
		digest, err := record.CalculateDigest()
		if err != nil {
			return fmt.Errorf("digest legacy export: %w", err)
		}
		record.Digest = digest
		recordJSON, err := marshalJSON(record)
		if err != nil {
			return fmt.Errorf("marshal legacy export: %w", err)
		}
		sequence := int64(index + 1)
		if _, err := tx.ExecContext(ctx, `INSERT INTO remote_exports(
			source_cluster,service_uid,namespace,name,epoch,generation,withdrawn,record_json,digest,received_sequence,updated_at
		) VALUES(?,?,?,?,?,?,?,?,?,?,?)`, record.SourceCluster, record.ServiceUID, record.Namespace, record.Name,
			record.Epoch, record.Generation, 0, recordJSON, digest, sequence, dbTime(now)); err != nil {
			return fmt.Errorf("migrate legacy remote export: %w", err)
		}
		keys[record.Key().String()] = record.Key()
		if _, err := tx.ExecContext(ctx, `INSERT INTO receipts(kind,source_cluster,service_uid,epoch,sequence,namespace,name,detail,created_at)
			VALUES('legacy_migrated',?,?,?,?,?,?,?,?)`, record.SourceCluster, record.ServiceUID, record.Epoch, sequence,
			record.Namespace, record.Name, "fixed v1 import gained source ownership", dbTime(now)); err != nil {
			return fmt.Errorf("write legacy migration receipt: %w", err)
		}
	}
	keyNames := make([]string, 0, len(keys))
	for name := range keys {
		keyNames = append(keyNames, name)
	}
	sort.Strings(keyNames)
	for _, name := range keyNames {
		decision, err := reconcileTx(ctx, tx, keys[name], now)
		if err != nil {
			return fmt.Errorf("reconcile migrated import %s: %w", name, err)
		}
		decision.Reason = "migrated from fixed v1 import"
		if err := projectTx(ctx, tx, decision, now); err != nil {
			return fmt.Errorf("project migrated import %s: %w", name, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO metadata(key,value) SELECT 'cluster_id',value FROM legacy_metadata WHERE key='cluster_id' ON CONFLICT(key) DO NOTHING`); err != nil {
		return fmt.Errorf("migrate legacy metadata: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `PRAGMA user_version=2`); err != nil {
		return fmt.Errorf("set schema version 2: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit v1 migration: %w", err)
	}
	return nil
}

func (s *Store) migrateV3ToV4(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin v4 migration: %w", err)
	}
	defer tx.Rollback()
	statements := []string{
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
	}
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("upgrade v4 schema: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `PRAGMA user_version=4`); err != nil {
		return fmt.Errorf("set schema version 4: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit v4 migration: %w", err)
	}
	return nil
}

func (s *Store) migrateV2ToV3(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin v2 migration: %w", err)
	}
	defer tx.Rollback()
	statements := []string{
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
	}
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("upgrade v2 schema: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `PRAGMA user_version=3`); err != nil {
		return fmt.Errorf("set schema version 3: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit v2 migration: %w", err)
	}
	return nil
}
