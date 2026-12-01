package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"
)

func (s *Store) QueueExport(ctx context.Context, record ExportRecord, peerIDs []string) (ExportRecord, []Envelope, error) {
	if err := s.ensureOpen(); err != nil {
		return ExportRecord{}, nil, err
	}
	if record.SourceCluster == "" {
		record.SourceCluster = s.clusterID
	}
	if record.SourceCluster != s.clusterID {
		return ExportRecord{}, nil, fmt.Errorf("export source %q does not match local cluster %q", record.SourceCluster, s.clusterID)
	}
	if len(peerIDs) == 0 {
		return ExportRecord{}, nil, fmt.Errorf("at least one peer is required")
	}
	peerIDs = uniqueSorted(peerIDs)
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ExportRecord{}, nil, fmt.Errorf("begin export transaction: %w", err)
	}
	defer tx.Rollback()
	var currentEpoch int64
	err = tx.QueryRowContext(ctx, `SELECT epoch FROM export_heads WHERE service_uid=?`, record.ServiceUID).Scan(&currentEpoch)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return ExportRecord{}, nil, fmt.Errorf("read export head: %w", err)
	}
	record.Epoch = currentEpoch + 1
	record.ID = fmt.Sprintf("%s:%s:%d", record.SourceCluster, record.ServiceUID, record.Epoch)
	record.CreatedAt = now
	record.Ports = CanonicalPorts(record.Ports)
	digest, err := record.CalculateDigest()
	if err != nil {
		return ExportRecord{}, nil, err
	}
	record.Digest = digest
	if err := record.Validate(); err != nil {
		return ExportRecord{}, nil, err
	}
	recordJSON, err := marshalJSON(record)
	if err != nil {
		return ExportRecord{}, nil, fmt.Errorf("marshal export record: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO export_heads(service_uid,epoch,last_record_json,updated_at) VALUES(?,?,?,?)
		ON CONFLICT(service_uid) DO UPDATE SET epoch=excluded.epoch,last_record_json=excluded.last_record_json,updated_at=excluded.updated_at`,
		record.ServiceUID, record.Epoch, recordJSON, dbTime(now)); err != nil {
		return ExportRecord{}, nil, fmt.Errorf("write export head: %w", err)
	}
	envelopes := make([]Envelope, 0, len(peerIDs))
	for _, peerID := range peerIDs {
		var nextSequence int64
		if err := tx.QueryRowContext(ctx, `SELECT next_outbound FROM peer_sequences WHERE peer_id=?`, peerID).Scan(&nextSequence); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ExportRecord{}, nil, fmt.Errorf("peer %q: %w", peerID, ErrNotFound)
			}
			return ExportRecord{}, nil, fmt.Errorf("read sequence for peer %q: %w", peerID, err)
		}
		envelope := Envelope{PeerID: peerID, Sequence: nextSequence, Record: record, QueuedAt: now}
		if _, err := tx.ExecContext(ctx, `INSERT INTO outbox(peer_id,sequence,record_id,record_json,digest,queued_at) VALUES(?,?,?,?,?,?)`,
			peerID, nextSequence, record.ID, recordJSON, record.Digest, dbTime(now)); err != nil {
			return ExportRecord{}, nil, fmt.Errorf("queue export for peer %q: %w", peerID, err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE peer_sequences SET next_outbound=?,updated_at=? WHERE peer_id=?`,
			nextSequence+1, dbTime(now), peerID); err != nil {
			return ExportRecord{}, nil, fmt.Errorf("advance sequence for peer %q: %w", peerID, err)
		}
		envelopes = append(envelopes, envelope)
	}
	if err := tx.Commit(); err != nil {
		return ExportRecord{}, nil, fmt.Errorf("commit export: %w", err)
	}
	return record, envelopes, nil
}

func (s *Store) LastExport(ctx context.Context, serviceUID string) (ExportRecord, error) {
	var encoded string
	err := s.db.QueryRowContext(ctx, `SELECT last_record_json FROM export_heads WHERE service_uid=?`, serviceUID).Scan(&encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return ExportRecord{}, ErrNotFound
	}
	if err != nil {
		return ExportRecord{}, fmt.Errorf("read export head: %w", err)
	}
	var record ExportRecord
	if err := unmarshalJSON(encoded, &record); err != nil {
		return ExportRecord{}, err
	}
	return record, nil
}

func (s *Store) PendingOutbox(ctx context.Context, peerID string, limit int) ([]Envelope, error) {
	if limit < 1 || limit > 1000 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT sequence,record_json,queued_at FROM outbox
		WHERE peer_id=? AND acked_at IS NULL ORDER BY sequence LIMIT ?`, peerID, limit)
	if err != nil {
		return nil, fmt.Errorf("read outbox for %q: %w", peerID, err)
	}
	defer rows.Close()
	var envelopes []Envelope
	for rows.Next() {
		var envelope Envelope
		var recordJSON, queuedText string
		if err := rows.Scan(&envelope.Sequence, &recordJSON, &queuedText); err != nil {
			return nil, fmt.Errorf("scan outbox: %w", err)
		}
		envelope.PeerID = peerID
		if err := unmarshalJSON(recordJSON, &envelope.Record); err != nil {
			return nil, err
		}
		envelope.QueuedAt, err = parseDBTime(queuedText)
		if err != nil {
			return nil, err
		}
		envelopes = append(envelopes, envelope)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox: %w", err)
	}
	return envelopes, nil
}

func (s *Store) RecordSyncAttempt(ctx context.Context, peerID string, sequences []int64, syncErr error) error {
	if len(sequences) == 0 {
		return nil
	}
	message := ""
	if syncErr != nil {
		message = syncErr.Error()
		if len(message) > 1000 {
			message = message[:1000]
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin sync-attempt transaction: %w", err)
	}
	defer tx.Rollback()
	for _, sequence := range sequences {
		if _, err := tx.ExecContext(ctx, `UPDATE outbox SET attempt_count=attempt_count+1,last_error=? WHERE peer_id=? AND sequence=? AND acked_at IS NULL`,
			message, peerID, sequence); err != nil {
			return fmt.Errorf("record outbox attempt: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit sync attempts: %w", err)
	}
	return nil
}

func (s *Store) AcknowledgeOutbox(ctx context.Context, peerID string, ackSequence int64) error {
	if ackSequence < 0 {
		return fmt.Errorf("ack sequence cannot be negative")
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin outbox ack: %w", err)
	}
	defer tx.Rollback()
	var currentAck, nextOutbound int64
	if err := tx.QueryRowContext(ctx, `SELECT outbound_ack,next_outbound FROM peer_sequences WHERE peer_id=?`, peerID).
		Scan(&currentAck, &nextOutbound); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("read outbound ack: %w", err)
	}
	if ackSequence < currentAck {
		return nil
	}
	if ackSequence >= nextOutbound {
		return fmt.Errorf("ack %d exceeds highest allocated sequence %d", ackSequence, nextOutbound-1)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE outbox SET acked_at=COALESCE(acked_at,?),last_error='' WHERE peer_id=? AND sequence<=?`,
		dbTime(now), peerID, ackSequence); err != nil {
		return fmt.Errorf("mark outbox acknowledged: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE peer_sequences SET outbound_ack=?,updated_at=? WHERE peer_id=?`,
		ackSequence, dbTime(now), peerID); err != nil {
		return fmt.Errorf("advance outbound ack: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit outbound ack: %w", err)
	}
	return nil
}

func (s *Store) PeerWatermarks(ctx context.Context, peerID string) (nextOutbound, outboundAck, inboundAck int64, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT next_outbound,outbound_ack,inbound_ack FROM peer_sequences WHERE peer_id=?`, peerID).
		Scan(&nextOutbound, &outboundAck, &inboundAck)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	} else if err != nil {
		err = fmt.Errorf("read peer watermarks: %w", err)
	}
	return
}

func uniqueSorted(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
