package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"
)

// ApplyInbox is the atomic receive-to-projection boundary. It updates the
// remote source view, computes the current multi-source decision, materializes
// endpoints and their source references, writes a receipt, and only then lets
// the inbound acknowledgement advance.
func (s *Store) ApplyInbox(ctx context.Context, sourceCluster string, sequence int64) (Decision, *Receipt, error) {
	if err := s.ensureOpen(); err != nil {
		return Decision{}, nil, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Decision{}, nil, fmt.Errorf("begin apply transaction: %w", err)
	}
	defer tx.Rollback()
	var recordJSON, status string
	err = tx.QueryRowContext(ctx, `SELECT record_json,status FROM inbox WHERE source_cluster=? AND sequence=?`, sourceCluster, sequence).
		Scan(&recordJSON, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return Decision{}, nil, ErrNotFound
	}
	if err != nil {
		return Decision{}, nil, fmt.Errorf("read inbox row: %w", err)
	}
	if status == "applied" {
		var record ExportRecord
		if err := unmarshalJSON(recordJSON, &record); err != nil {
			return Decision{}, nil, err
		}
		decision, err := decisionTx(ctx, tx, record.Key())
		return decision, nil, err
	}
	if status != "received" {
		return Decision{}, nil, fmt.Errorf("inbox row is %s", status)
	}
	var record ExportRecord
	if err := unmarshalJSON(recordJSON, &record); err != nil {
		return Decision{}, nil, err
	}
	if err := record.Validate(); err != nil {
		return Decision{}, nil, err
	}
	var existingEpoch int64
	var existingDigest string
	err = tx.QueryRowContext(ctx, `SELECT epoch,digest FROM remote_exports WHERE source_cluster=? AND service_uid=?`, sourceCluster, record.ServiceUID).
		Scan(&existingEpoch, &existingDigest)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Decision{}, nil, fmt.Errorf("read remote export head: %w", err)
	}
	if err == nil && record.Epoch < existingEpoch {
		return Decision{}, nil, fmt.Errorf("%w: remote export current=%d supplied=%d", ErrStaleGeneration, existingEpoch, record.Epoch)
	}
	if err == nil && record.Epoch == existingEpoch && record.Digest != existingDigest {
		return Decision{}, nil, fmt.Errorf("same export epoch changed payload: %w", ErrDigestMismatch)
	}
	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, `INSERT INTO remote_exports(
		source_cluster,service_uid,namespace,name,epoch,generation,withdrawn,record_json,digest,received_sequence,updated_at
	) VALUES(?,?,?,?,?,?,?,?,?,?,?)
	ON CONFLICT(source_cluster,service_uid) DO UPDATE SET namespace=excluded.namespace,name=excluded.name,epoch=excluded.epoch,
		generation=excluded.generation,withdrawn=excluded.withdrawn,record_json=excluded.record_json,digest=excluded.digest,
		received_sequence=excluded.received_sequence,updated_at=excluded.updated_at`, sourceCluster, record.ServiceUID,
		record.Namespace, record.Name, record.Epoch, record.Generation, boolInt(record.Withdrawn), recordJSON, record.Digest,
		sequence, dbTime(now)); err != nil {
		return Decision{}, nil, fmt.Errorf("write remote export: %w", err)
	}
	decision, err := reconcileTx(ctx, tx, record.Key(), now)
	if err != nil {
		return Decision{}, nil, err
	}
	if err := projectTx(ctx, tx, decision, now); err != nil {
		return Decision{}, nil, err
	}
	kind := "projected"
	detail := "remote export applied"
	if record.Withdrawn {
		kind = "withdrawn"
		detail = "source removed and remaining references preserved"
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO receipts(kind,source_cluster,service_uid,epoch,sequence,namespace,name,detail,created_at)
		VALUES(?,?,?,?,?,?,?,?,?)`, kind, sourceCluster, record.ServiceUID, record.Epoch, sequence, record.Namespace,
		record.Name, detail, dbTime(now))
	if err != nil {
		return Decision{}, nil, fmt.Errorf("write projection receipt: %w", err)
	}
	receiptID, err := result.LastInsertId()
	if err != nil {
		return Decision{}, nil, fmt.Errorf("read receipt id: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE inbox SET status='applied',applied_at=?,error='' WHERE source_cluster=? AND sequence=?`,
		dbTime(now), sourceCluster, sequence); err != nil {
		return Decision{}, nil, fmt.Errorf("mark inbox applied: %w", err)
	}
	if err := advanceInboundAck(ctx, tx, sourceCluster, now); err != nil {
		return Decision{}, nil, err
	}
	if err := tx.Commit(); err != nil {
		return Decision{}, nil, fmt.Errorf("commit projection: %w", err)
	}
	receipt := &Receipt{ID: receiptID, Kind: kind, SourceCluster: sourceCluster, ServiceUID: record.ServiceUID,
		Epoch: record.Epoch, Sequence: sequence, ImportKey: record.Key(), Detail: detail, CreatedAt: now}
	return decision, receipt, nil
}

func reconcileTx(ctx context.Context, tx *sql.Tx, key ServiceKey, now time.Time) (Decision, error) {
	sources, err := sourceExportsTx(ctx, tx, key)
	if err != nil {
		return Decision{}, err
	}
	decision := Decision{Key: key, RejectedSources: make(map[string]string), CreatedAt: now}
	var currentRevision int64
	err = tx.QueryRowContext(ctx, `SELECT revision FROM decision_heads WHERE namespace=? AND name=?`, key.Namespace, key.Name).Scan(&currentRevision)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Decision{}, fmt.Errorf("read decision head: %w", err)
	}
	decision.Revision = currentRevision + 1
	if len(sources) == 0 {
		decision.Reason = "no active sources"
	} else {
		winner := sources[0]
		decision.Ports = CanonicalPorts(winner.Record.Ports)
		for _, source := range sources {
			if !ContractsEqual(decision.Ports, source.Record.Ports) {
				decision.RejectedSources[source.Record.SourceCluster] = "port contract conflicts with higher-priority source"
				continue
			}
			decision.ActiveSources = append(decision.ActiveSources, source.Record.SourceCluster)
		}
		decision.Reason = "compatible sources projected"
		endpointMap := make(map[string]ProjectedEndpoint)
		for _, source := range sources {
			if _, rejected := decision.RejectedSources[source.Record.SourceCluster]; rejected {
				continue
			}
			for _, endpoint := range source.Record.Endpoints {
				current, ok := endpointMap[endpoint.UID]
				if ok && (current.Host != endpoint.Host || current.InstanceGeneration != endpoint.InstanceGeneration) {
					decision.RejectedSources[source.Record.SourceCluster] = "endpoint uid conflicts with another active source"
					continue
				}
				if !ok {
					current = ProjectedEndpoint{UID: endpoint.UID, Host: endpoint.Host, InstanceGeneration: endpoint.InstanceGeneration}
				}
				current.Sources = appendUnique(current.Sources, source.Record.SourceCluster)
				endpointMap[endpoint.UID] = current
			}
		}
		for _, endpoint := range endpointMap {
			sort.Strings(endpoint.Sources)
			decision.Endpoints = append(decision.Endpoints, endpoint)
		}
		sort.Slice(decision.Endpoints, func(i, j int) bool { return decision.Endpoints[i].UID < decision.Endpoints[j].UID })
		sort.Strings(decision.ActiveSources)
	}
	decisionJSON, err := marshalJSON(decision)
	if err != nil {
		return Decision{}, fmt.Errorf("marshal decision: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO decisions(namespace,name,revision,decision_json,created_at) VALUES(?,?,?,?,?)`,
		key.Namespace, key.Name, decision.Revision, decisionJSON, dbTime(now)); err != nil {
		return Decision{}, fmt.Errorf("write decision: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO decision_heads(namespace,name,revision) VALUES(?,?,?)
		ON CONFLICT(namespace,name) DO UPDATE SET revision=excluded.revision`, key.Namespace, key.Name, decision.Revision); err != nil {
		return Decision{}, fmt.Errorf("write decision head: %w", err)
	}
	return decision, nil
}

func projectTx(ctx context.Context, tx *sql.Tx, decision Decision, now time.Time) error {
	importID := "import:" + decision.Key.String()
	if len(decision.ActiveSources) == 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM imports WHERE id=?`, importID); err != nil {
			return fmt.Errorf("remove empty import: %w", err)
		}
		return nil
	}
	portsJSON, err := marshalJSON(decision.Ports)
	if err != nil {
		return fmt.Errorf("marshal projected ports: %w", err)
	}
	sourcesJSON, err := marshalJSON(decision.ActiveSources)
	if err != nil {
		return fmt.Errorf("marshal projected sources: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO imports(id,namespace,name,decision_revision,ports_json,sources_json,created_at,updated_at)
		VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(namespace,name) DO UPDATE SET decision_revision=excluded.decision_revision,
		ports_json=excluded.ports_json,sources_json=excluded.sources_json,updated_at=excluded.updated_at`, importID,
		decision.Key.Namespace, decision.Key.Name, decision.Revision, portsJSON, sourcesJSON, dbTime(now), dbTime(now)); err != nil {
		return fmt.Errorf("write import: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM import_endpoints WHERE import_id=?`, importID); err != nil {
		return fmt.Errorf("replace import endpoints: %w", err)
	}
	for _, endpoint := range decision.Endpoints {
		if _, err := tx.ExecContext(ctx, `INSERT INTO import_endpoints(import_id,uid,host,instance_generation,created_at,updated_at)
			VALUES(?,?,?,?,?,?)`, importID, endpoint.UID, endpoint.Host, endpoint.InstanceGeneration, dbTime(now), dbTime(now)); err != nil {
			return fmt.Errorf("write import endpoint: %w", err)
		}
		for _, source := range endpoint.Sources {
			var serviceUID string
			var epoch int64
			if err := tx.QueryRowContext(ctx, `SELECT service_uid,epoch FROM remote_exports
				WHERE source_cluster=? AND namespace=? AND name=? AND withdrawn=0 ORDER BY epoch DESC LIMIT 1`,
				source, decision.Key.Namespace, decision.Key.Name).Scan(&serviceUID, &epoch); err != nil {
				return fmt.Errorf("resolve endpoint source %q: %w", source, err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO endpoint_sources(import_id,endpoint_uid,source_cluster,service_uid,export_epoch)
				VALUES(?,?,?,?,?)`, importID, endpoint.UID, source, serviceUID, epoch); err != nil {
				return fmt.Errorf("write endpoint source: %w", err)
			}
		}
	}
	return nil
}

func sourceExportsTx(ctx context.Context, tx *sql.Tx, key ServiceKey) ([]SourceExport, error) {
	rows, err := tx.QueryContext(ctx, `SELECT r.record_json,r.received_sequence,r.updated_at,COALESCE(p.priority,100)
		FROM remote_exports r LEFT JOIN peers p ON p.id=r.source_cluster
		WHERE r.namespace=? AND r.name=? AND r.withdrawn=0
		ORDER BY COALESCE(p.priority,100),r.source_cluster,r.epoch DESC`, key.Namespace, key.Name)
	if err != nil {
		return nil, fmt.Errorf("list source exports: %w", err)
	}
	defer rows.Close()
	type ranked struct {
		source   SourceExport
		priority int
	}
	var rankedSources []ranked
	seen := make(map[string]struct{})
	for rows.Next() {
		var source SourceExport
		var recordJSON, updatedText string
		var priority int
		if err := rows.Scan(&recordJSON, &source.ReceivedSequence, &updatedText, &priority); err != nil {
			return nil, fmt.Errorf("scan source export: %w", err)
		}
		if err := unmarshalJSON(recordJSON, &source.Record); err != nil {
			return nil, err
		}
		if _, ok := seen[source.Record.SourceCluster]; ok {
			continue
		}
		seen[source.Record.SourceCluster] = struct{}{}
		source.Applied = true
		source.UpdatedAt, err = parseDBTime(updatedText)
		if err != nil {
			return nil, err
		}
		rankedSources = append(rankedSources, ranked{source: source, priority: priority})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate source exports: %w", err)
	}
	sort.SliceStable(rankedSources, func(i, j int) bool {
		if rankedSources[i].priority == rankedSources[j].priority {
			return rankedSources[i].source.Record.SourceCluster < rankedSources[j].source.Record.SourceCluster
		}
		return rankedSources[i].priority < rankedSources[j].priority
	})
	sources := make([]SourceExport, 0, len(rankedSources))
	for _, ranked := range rankedSources {
		sources = append(sources, ranked.source)
	}
	return sources, nil
}

func decisionTx(ctx context.Context, tx *sql.Tx, key ServiceKey) (Decision, error) {
	var encoded string
	err := tx.QueryRowContext(ctx, `SELECT d.decision_json FROM decisions d JOIN decision_heads h
		ON h.namespace=d.namespace AND h.name=d.name AND h.revision=d.revision WHERE d.namespace=? AND d.name=?`,
		key.Namespace, key.Name).Scan(&encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return Decision{}, ErrNotFound
	}
	if err != nil {
		return Decision{}, fmt.Errorf("read decision: %w", err)
	}
	var decision Decision
	if err := unmarshalJSON(encoded, &decision); err != nil {
		return Decision{}, err
	}
	return decision, nil
}

func (s *Store) Decision(ctx context.Context, key ServiceKey) (Decision, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Decision{}, err
	}
	defer tx.Rollback()
	decision, err := decisionTx(ctx, tx, key)
	if err != nil {
		return Decision{}, err
	}
	if err := tx.Commit(); err != nil {
		return Decision{}, err
	}
	return decision, nil
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func appendUnique(values []string, value string) []string {
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}
