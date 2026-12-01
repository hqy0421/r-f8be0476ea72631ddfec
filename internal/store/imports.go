package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

func (s *Store) Import(ctx context.Context, key ServiceKey) (Import, error) {
	if err := key.Validate(); err != nil {
		return Import{}, err
	}
	var imported Import
	var portsJSON, sourcesJSON, createdText, updatedText string
	err := s.db.QueryRowContext(ctx, `SELECT id,namespace,name,decision_revision,ports_json,sources_json,created_at,updated_at
		FROM imports WHERE namespace=? AND name=?`, key.Namespace, key.Name).Scan(&imported.ID, &imported.Key.Namespace,
		&imported.Key.Name, &imported.DecisionRevision, &portsJSON, &sourcesJSON, &createdText, &updatedText)
	if errors.Is(err, sql.ErrNoRows) {
		return Import{}, ErrNotFound
	}
	if err != nil {
		return Import{}, fmt.Errorf("read import: %w", err)
	}
	if err := unmarshalJSON(portsJSON, &imported.Ports); err != nil {
		return Import{}, err
	}
	if err := unmarshalJSON(sourcesJSON, &imported.Sources); err != nil {
		return Import{}, err
	}
	imported.CreatedAt, err = parseDBTime(createdText)
	if err != nil {
		return Import{}, err
	}
	imported.UpdatedAt, err = parseDBTime(updatedText)
	if err != nil {
		return Import{}, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT uid,host,instance_generation FROM import_endpoints WHERE import_id=? ORDER BY uid`, imported.ID)
	if err != nil {
		return Import{}, fmt.Errorf("read import endpoints: %w", err)
	}
	var endpoints []ImportedEndpoint
	for rows.Next() {
		var endpoint ImportedEndpoint
		if err := rows.Scan(&endpoint.UID, &endpoint.Host, &endpoint.InstanceGeneration); err != nil {
			rows.Close()
			return Import{}, fmt.Errorf("scan import endpoint: %w", err)
		}
		endpoints = append(endpoints, endpoint)
	}
	if err := rows.Close(); err != nil {
		return Import{}, fmt.Errorf("close import endpoints: %w", err)
	}
	if err := rows.Err(); err != nil {
		return Import{}, fmt.Errorf("iterate import endpoints: %w", err)
	}
	for _, endpoint := range endpoints {
		sourceRows, err := s.db.QueryContext(ctx, `SELECT source_cluster FROM endpoint_sources WHERE import_id=? AND endpoint_uid=? ORDER BY source_cluster`, imported.ID, endpoint.UID)
		if err != nil {
			return Import{}, fmt.Errorf("read endpoint sources: %w", err)
		}
		for sourceRows.Next() {
			var source string
			if err := sourceRows.Scan(&source); err != nil {
				sourceRows.Close()
				return Import{}, err
			}
			endpoint.Sources = append(endpoint.Sources, source)
		}
		if err := sourceRows.Close(); err != nil {
			return Import{}, err
		}
		if err := sourceRows.Err(); err != nil {
			return Import{}, err
		}
		endpoint.Health, err = s.latestProbeForEndpoint(ctx, imported.ID, endpoint.UID, endpoint.InstanceGeneration)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return Import{}, err
		}
		imported.Endpoints = append(imported.Endpoints, endpoint)
	}
	return imported, nil
}

func (s *Store) ListImports(ctx context.Context) ([]Import, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT namespace,name FROM imports ORDER BY namespace,name`)
	if err != nil {
		return nil, fmt.Errorf("list imports: %w", err)
	}
	defer rows.Close()
	var keys []ServiceKey
	for rows.Next() {
		var key ServiceKey
		if err := rows.Scan(&key.Namespace, &key.Name); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	imports := make([]Import, 0, len(keys))
	for _, key := range keys {
		imported, err := s.Import(ctx, key)
		if err != nil {
			return nil, err
		}
		imports = append(imports, imported)
	}
	return imports, nil
}

func (s *Store) SaveProbe(ctx context.Context, result ProbeResult) error {
	if result.Key.SourceCluster == "" || result.Key.ServiceUID == "" || result.Key.EndpointUID == "" || result.Key.PortName == "" {
		return fmt.Errorf("probe identity is incomplete")
	}
	if result.Key.ExportEpoch < 1 || result.Key.InstanceGeneration < 1 {
		return fmt.Errorf("probe epoch and instance generation must be positive")
	}
	if result.CheckedAt.IsZero() {
		result.CheckedAt = time.Now().UTC()
	}
	if result.LeaseUntil.Before(result.CheckedAt) {
		return fmt.Errorf("probe lease expires before check")
	}
	encoded, err := marshalJSON(result)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO probes(probe_key,source_cluster,service_uid,export_epoch,endpoint_uid,
		instance_generation,port_name,result_json,healthy,checked_at,lease_until) VALUES(?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(probe_key) DO UPDATE SET result_json=excluded.result_json,healthy=excluded.healthy,
		checked_at=excluded.checked_at,lease_until=excluded.lease_until`, result.Key.String(), result.Key.SourceCluster,
		result.Key.ServiceUID, result.Key.ExportEpoch, result.Key.EndpointUID, result.Key.InstanceGeneration, result.Key.PortName,
		encoded, boolInt(result.Healthy), dbTime(result.CheckedAt), dbTime(result.LeaseUntil))
	if err != nil {
		return fmt.Errorf("save probe: %w", err)
	}
	return nil
}

func (s *Store) Probe(ctx context.Context, key ProbeKey) (ProbeResult, error) {
	var encoded string
	err := s.db.QueryRowContext(ctx, `SELECT result_json FROM probes WHERE probe_key=?`, key.String()).Scan(&encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return ProbeResult{}, ErrNotFound
	}
	if err != nil {
		return ProbeResult{}, fmt.Errorf("read probe: %w", err)
	}
	var result ProbeResult
	if err := unmarshalJSON(encoded, &result); err != nil {
		return ProbeResult{}, err
	}
	return result, nil
}

func (s *Store) latestProbeForEndpoint(ctx context.Context, importID, endpointUID string, generation int64) (*ProbeResult, error) {
	var encoded string
	err := s.db.QueryRowContext(ctx, `SELECT p.result_json FROM probes p
		JOIN endpoint_sources es ON es.source_cluster=p.source_cluster AND es.service_uid=p.service_uid AND es.export_epoch=p.export_epoch
		WHERE es.import_id=? AND es.endpoint_uid=? AND p.endpoint_uid=? AND p.instance_generation=?
		ORDER BY p.checked_at DESC LIMIT 1`, importID, endpointUID, endpointUID, generation).Scan(&encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read endpoint probe: %w", err)
	}
	var result ProbeResult
	if err := unmarshalJSON(encoded, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func (s *Store) ProbeTargets(ctx context.Context, key ServiceKey) ([]struct {
	ProbeKey ProbeKey
	Host     string
	Port     PortContract
}, error) {
	imported, err := s.Import(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(imported.Ports) == 0 {
		return nil, fmt.Errorf("import has no port contract")
	}
	port := imported.Ports[0]
	targets := make([]struct {
		ProbeKey ProbeKey
		Host     string
		Port     PortContract
	}, 0)
	for _, endpoint := range imported.Endpoints {
		rows, err := s.db.QueryContext(ctx, `SELECT source_cluster,service_uid,export_epoch FROM endpoint_sources
			WHERE import_id=? AND endpoint_uid=? ORDER BY source_cluster`, imported.ID, endpoint.UID)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var source, serviceUID string
			var epoch int64
			if err := rows.Scan(&source, &serviceUID, &epoch); err != nil {
				rows.Close()
				return nil, err
			}
			targets = append(targets, struct {
				ProbeKey ProbeKey
				Host     string
				Port     PortContract
			}{
				ProbeKey: ProbeKey{SourceCluster: source, ServiceUID: serviceUID, ExportEpoch: epoch,
					EndpointUID: endpoint.UID, InstanceGeneration: endpoint.InstanceGeneration, PortName: port.Name},
				Host: endpoint.Host, Port: port,
			})
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return targets, nil
}

func (s *Store) Receipts(ctx context.Context, limit int) ([]Receipt, error) {
	if limit < 1 || limit > 1000 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,kind,source_cluster,service_uid,epoch,sequence,namespace,name,detail,created_at
		FROM receipts ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("list receipts: %w", err)
	}
	defer rows.Close()
	var receipts []Receipt
	for rows.Next() {
		var receipt Receipt
		var createdText string
		if err := rows.Scan(&receipt.ID, &receipt.Kind, &receipt.SourceCluster, &receipt.ServiceUID, &receipt.Epoch,
			&receipt.Sequence, &receipt.ImportKey.Namespace, &receipt.ImportKey.Name, &receipt.Detail, &createdText); err != nil {
			return nil, err
		}
		receipt.CreatedAt, err = parseDBTime(createdText)
		if err != nil {
			return nil, err
		}
		receipts = append(receipts, receipt)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return receipts, nil
}

func (s *Store) Summary(ctx context.Context) (StateSummary, error) {
	version, err := s.SchemaVersion(ctx)
	if err != nil {
		return StateSummary{}, err
	}
	summary := StateSummary{ClusterID: s.clusterID, SchemaVersion: version, PendingOutbox: make(map[string]int), GeneratedAt: time.Now().UTC()}
	queries := []struct {
		query  string
		target *int
	}{
		{`SELECT COUNT(*) FROM services`, &summary.Services},
		{`SELECT COUNT(*) FROM peers`, &summary.Peers},
		{`SELECT COUNT(*) FROM inbox WHERE status='received'`, &summary.PendingInbox},
		{`SELECT COUNT(*) FROM inbox`, &summary.InboxRows},
		{`SELECT COUNT(*) FROM inbox_archive`, &summary.InboxArchiveRows},
		{`SELECT COUNT(*) FROM imports`, &summary.Imports},
		{`SELECT COUNT(DISTINCT endpoint_uid || ':' || instance_generation) FROM probes WHERE healthy=1 AND lease_until>?`, &summary.HealthyEndpoints},
	}
	for index, item := range queries {
		var err error
		if index == len(queries)-1 {
			err = s.db.QueryRowContext(ctx, item.query, dbTime(time.Now().UTC())).Scan(item.target)
		} else {
			err = s.db.QueryRowContext(ctx, item.query).Scan(item.target)
		}
		if err != nil {
			return StateSummary{}, fmt.Errorf("build state summary: %w", err)
		}
	}
	rows, err := s.db.QueryContext(ctx, `SELECT peer_id,COUNT(*) FROM outbox WHERE acked_at IS NULL GROUP BY peer_id ORDER BY peer_id`)
	if err != nil {
		return StateSummary{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var peer string
		var count int
		if err := rows.Scan(&peer, &count); err != nil {
			return StateSummary{}, err
		}
		summary.PendingOutbox[peer] = count
	}
	return summary, rows.Err()
}
