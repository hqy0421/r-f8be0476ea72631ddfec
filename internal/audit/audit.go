package audit

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"time"

	"servicefederator/internal/store"
)

type Severity string

const (
	SeverityError   Severity = "error"
	SeverityWarning Severity = "warning"
)

type Finding struct {
	Code     string   `json:"code"`
	Severity Severity `json:"severity"`
	Object   string   `json:"object"`
	Detail   string   `json:"detail"`
}

type Report struct {
	ClusterID string           `json:"cluster_id"`
	CheckedAt time.Time        `json:"checked_at"`
	Findings  []Finding        `json:"findings"`
	Counts    map[Severity]int `json:"counts"`
}

func (r Report) Healthy() bool { return r.Counts[SeverityError] == 0 }

type Auditor struct{ store *store.Store }

func New(database *store.Store) *Auditor { return &Auditor{store: database} }

func (a *Auditor) Run(ctx context.Context) (Report, error) {
	report := Report{ClusterID: a.store.ClusterID(), CheckedAt: time.Now().UTC(), Counts: map[Severity]int{SeverityError: 0, SeverityWarning: 0}}
	tx, err := a.store.DB().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return report, fmt.Errorf("begin audit snapshot: %w", err)
	}
	defer tx.Rollback()
	checks := []func(context.Context, *sql.Tx) ([]Finding, error){
		checkOutboxWatermarks, checkInboxWatermarks, checkImportSources, checkOrphanEndpointSources,
		checkDecisionHeads, checkRemoteExportDigests, checkProbeOwnership, checkReceipts,
	}
	for _, check := range checks {
		findings, err := check(ctx, tx)
		if err != nil {
			return report, err
		}
		report.Findings = append(report.Findings, findings...)
	}
	sort.Slice(report.Findings, func(i, j int) bool {
		if report.Findings[i].Severity == report.Findings[j].Severity {
			return report.Findings[i].Code < report.Findings[j].Code
		}
		return report.Findings[i].Severity < report.Findings[j].Severity
	})
	for _, finding := range report.Findings {
		report.Counts[finding.Severity]++
	}
	if err := tx.Commit(); err != nil {
		return report, fmt.Errorf("finish audit snapshot: %w", err)
	}
	return report, nil
}

func checkOutboxWatermarks(ctx context.Context, tx *sql.Tx) ([]Finding, error) {
	rows, err := tx.QueryContext(ctx, `SELECT p.peer_id,p.next_outbound,p.outbound_ack,COALESCE(MAX(o.sequence),0)
		FROM peer_sequences p LEFT JOIN outbox o ON o.peer_id=p.peer_id GROUP BY p.peer_id,p.next_outbound,p.outbound_ack`)
	if err != nil {
		return nil, fmt.Errorf("audit outbox watermarks: %w", err)
	}
	defer rows.Close()
	var findings []Finding
	for rows.Next() {
		var peer string
		var next, ack, highest int64
		if err := rows.Scan(&peer, &next, &ack, &highest); err != nil {
			return nil, err
		}
		if ack >= next {
			findings = append(findings, Finding{Code: "OUTBOX_ACK_AHEAD", Severity: SeverityError, Object: peer, Detail: fmt.Sprintf("ack %d is not below next sequence %d", ack, next)})
		}
		if highest >= next {
			findings = append(findings, Finding{Code: "OUTBOX_SEQUENCE_COLLISION", Severity: SeverityError, Object: peer, Detail: fmt.Sprintf("stored sequence %d reaches next allocation %d", highest, next)})
		}
		if highest > 0 && next != highest+1 {
			findings = append(findings, Finding{Code: "OUTBOX_ALLOCATION_GAP", Severity: SeverityWarning, Object: peer, Detail: fmt.Sprintf("highest sequence %d but next allocation is %d", highest, next)})
		}
	}
	return findings, rows.Err()
}

func checkInboxWatermarks(ctx context.Context, tx *sql.Tx) ([]Finding, error) {
	rows, err := tx.QueryContext(ctx, `SELECT p.peer_id,p.inbound_ack,COALESCE(MAX(i.sequence),0) FROM peer_sequences p
		LEFT JOIN inbox i ON i.source_cluster=p.peer_id GROUP BY p.peer_id,p.inbound_ack`)
	if err != nil {
		return nil, fmt.Errorf("audit inbox watermarks: %w", err)
	}
	defer rows.Close()
	var findings []Finding
	for rows.Next() {
		var source string
		var ack, highest int64
		if err := rows.Scan(&source, &ack, &highest); err != nil {
			return nil, err
		}
		if ack > highest && highest > 0 {
			findings = append(findings, Finding{Code: "INBOX_ACK_AHEAD", Severity: SeverityError, Object: source, Detail: fmt.Sprintf("ack %d exceeds stored sequence %d", ack, highest)})
		}
		var unresolved int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM inbox WHERE source_cluster=? AND sequence<=? AND status='received'`, source, ack).Scan(&unresolved); err != nil {
			return nil, err
		}
		if unresolved > 0 {
			findings = append(findings, Finding{Code: "INBOX_ACK_SKIPPED_PENDING", Severity: SeverityError, Object: source, Detail: fmt.Sprintf("%d pending rows are at or below ack %d", unresolved, ack)})
		}
	}
	return findings, rows.Err()
}

func checkImportSources(ctx context.Context, tx *sql.Tx) ([]Finding, error) {
	rows, err := tx.QueryContext(ctx, `SELECT i.id,i.sources_json,COUNT(DISTINCT es.source_cluster) FROM imports i
		LEFT JOIN endpoint_sources es ON es.import_id=i.id GROUP BY i.id,i.sources_json`)
	if err != nil {
		return nil, fmt.Errorf("audit import sources: %w", err)
	}
	defer rows.Close()
	var findings []Finding
	for rows.Next() {
		var id, sourcesJSON string
		var actual int
		if err := rows.Scan(&id, &sourcesJSON, &actual); err != nil {
			return nil, err
		}
		var sources []string
		if err := jsonDecode(sourcesJSON, &sources); err != nil {
			findings = append(findings, Finding{Code: "IMPORT_SOURCE_JSON", Severity: SeverityError, Object: id, Detail: err.Error()})
			continue
		}
		if len(sources) != actual {
			findings = append(findings, Finding{Code: "IMPORT_SOURCE_MISMATCH", Severity: SeverityError, Object: id, Detail: fmt.Sprintf("import lists %d sources but endpoint ownership has %d", len(sources), actual)})
		}
	}
	return findings, rows.Err()
}

func checkOrphanEndpointSources(ctx context.Context, tx *sql.Tx) ([]Finding, error) {
	rows, err := tx.QueryContext(ctx, `SELECT es.import_id,es.endpoint_uid,es.source_cluster,es.service_uid,es.export_epoch
		FROM endpoint_sources es LEFT JOIN remote_exports r ON r.source_cluster=es.source_cluster AND r.service_uid=es.service_uid
		WHERE r.service_uid IS NULL OR r.withdrawn=1 OR r.epoch<>es.export_epoch`)
	if err != nil {
		return nil, fmt.Errorf("audit endpoint sources: %w", err)
	}
	defer rows.Close()
	var findings []Finding
	for rows.Next() {
		var importID, endpoint, source, service string
		var epoch int64
		if err := rows.Scan(&importID, &endpoint, &source, &service, &epoch); err != nil {
			return nil, err
		}
		findings = append(findings, Finding{Code: "STALE_ENDPOINT_SOURCE", Severity: SeverityError, Object: importID + "/" + endpoint, Detail: fmt.Sprintf("source %s/%s epoch %d is absent, withdrawn, or superseded", source, service, epoch)})
	}
	return findings, rows.Err()
}

func checkDecisionHeads(ctx context.Context, tx *sql.Tx) ([]Finding, error) {
	rows, err := tx.QueryContext(ctx, `SELECT h.namespace,h.name,h.revision FROM decision_heads h LEFT JOIN decisions d
		ON d.namespace=h.namespace AND d.name=h.name AND d.revision=h.revision WHERE d.revision IS NULL`)
	if err != nil {
		return nil, fmt.Errorf("audit decision heads: %w", err)
	}
	defer rows.Close()
	var findings []Finding
	for rows.Next() {
		var namespace, name string
		var revision int64
		if err := rows.Scan(&namespace, &name, &revision); err != nil {
			return nil, err
		}
		findings = append(findings, Finding{Code: "DECISION_HEAD_MISSING", Severity: SeverityError, Object: namespace + "/" + name, Detail: fmt.Sprintf("head points to absent revision %d", revision)})
	}
	return findings, rows.Err()
}

func checkRemoteExportDigests(ctx context.Context, tx *sql.Tx) ([]Finding, error) {
	rows, err := tx.QueryContext(ctx, `SELECT source_cluster,service_uid,record_json,digest FROM remote_exports ORDER BY source_cluster,service_uid`)
	if err != nil {
		return nil, fmt.Errorf("audit remote exports: %w", err)
	}
	defer rows.Close()
	var findings []Finding
	for rows.Next() {
		var source, service, encoded, digest string
		if err := rows.Scan(&source, &service, &encoded, &digest); err != nil {
			return nil, err
		}
		var record store.ExportRecord
		if err := jsonDecode(encoded, &record); err != nil {
			findings = append(findings, Finding{Code: "REMOTE_EXPORT_JSON", Severity: SeverityError, Object: source + "/" + service, Detail: err.Error()})
			continue
		}
		calculated, err := record.CalculateDigest()
		if err != nil {
			return nil, err
		}
		if calculated != digest || record.Digest != digest {
			findings = append(findings, Finding{Code: "REMOTE_EXPORT_DIGEST", Severity: SeverityError, Object: source + "/" + service, Detail: "persisted record and digest disagree"})
		}
	}
	return findings, rows.Err()
}

func checkProbeOwnership(ctx context.Context, tx *sql.Tx) ([]Finding, error) {
	rows, err := tx.QueryContext(ctx, `SELECT p.probe_key FROM probes p LEFT JOIN endpoint_sources es
		ON es.source_cluster=p.source_cluster AND es.service_uid=p.service_uid AND es.export_epoch=p.export_epoch AND es.endpoint_uid=p.endpoint_uid
		WHERE es.endpoint_uid IS NULL AND p.lease_until>?`, time.Now().UTC().Format(time.RFC3339Nano))
	if err != nil {
		return nil, fmt.Errorf("audit probes: %w", err)
	}
	defer rows.Close()
	var findings []Finding
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		findings = append(findings, Finding{Code: "ACTIVE_ORPHAN_PROBE", Severity: SeverityWarning, Object: key, Detail: "unexpired probe has no active endpoint source"})
	}
	return findings, rows.Err()
}

func checkReceipts(ctx context.Context, tx *sql.Tx) ([]Finding, error) {
	rows, err := tx.QueryContext(ctx, `SELECT source_cluster,sequence,COUNT(*) FROM receipts WHERE sequence>0 GROUP BY source_cluster,sequence HAVING COUNT(*)>1`)
	if err != nil {
		return nil, fmt.Errorf("audit receipts: %w", err)
	}
	defer rows.Close()
	var findings []Finding
	for rows.Next() {
		var source string
		var sequence int64
		var count int
		if err := rows.Scan(&source, &sequence, &count); err != nil {
			return nil, err
		}
		findings = append(findings, Finding{Code: "DUPLICATE_RECEIPT", Severity: SeverityWarning, Object: fmt.Sprintf("%s/%d", source, sequence), Detail: fmt.Sprintf("sequence has %d receipts", count)})
	}
	return findings, rows.Err()
}
