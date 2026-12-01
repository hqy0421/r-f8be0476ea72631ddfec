package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

func (s *Store) Receive(ctx context.Context, sourceCluster string, envelopes []Envelope) (ReceiveResult, error) {
	result := ReceiveResult{SourceCluster: sourceCluster}
	if err := validateID("source cluster", sourceCluster); err != nil {
		return result, err
	}
	if sourceCluster == s.clusterID {
		return result, fmt.Errorf("source cluster cannot equal local cluster")
	}
	if len(envelopes) == 0 {
		ack, err := s.inboundAck(ctx, sourceCluster)
		result.AckSequence = ack
		return result, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return result, fmt.Errorf("begin inbox transaction: %w", err)
	}
	defer tx.Rollback()
	currentAck, err := inboundAckTx(ctx, tx, sourceCluster)
	if err != nil {
		return result, err
	}
	expected := currentAck + 1
	now := time.Now().UTC()
	for _, envelope := range envelopes {
		if envelope.Sequence <= currentAck {
			result.Duplicate++
			continue
		}
		if envelope.Sequence != expected {
			result.BlockedAt = expected
			result.AckSequence = currentAck
			result.Error = fmt.Sprintf("expected sequence %d, received %d", expected, envelope.Sequence)
			return result, fmt.Errorf("%w: %s", ErrSequenceGap, result.Error)
		}
		if envelope.Record.SourceCluster != sourceCluster {
			return result, fmt.Errorf("envelope %d claims source %q", envelope.Sequence, envelope.Record.SourceCluster)
		}
		if err := envelope.Record.Validate(); err != nil {
			return result, fmt.Errorf("validate envelope %d: %w", envelope.Sequence, err)
		}
		recordJSON, err := marshalJSON(envelope.Record)
		if err != nil {
			return result, fmt.Errorf("marshal envelope %d: %w", envelope.Sequence, err)
		}
		var existingDigest string
		err = tx.QueryRowContext(ctx, `SELECT digest FROM inbox WHERE source_cluster=? AND sequence=?`, sourceCluster, envelope.Sequence).Scan(&existingDigest)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return result, fmt.Errorf("check inbox duplicate: %w", err)
		}
		if err == nil {
			if existingDigest != envelope.Record.Digest {
				return result, fmt.Errorf("sequence %d changed digest: %w", envelope.Sequence, ErrDigestMismatch)
			}
			result.Duplicate++
		} else {
			if _, err := tx.ExecContext(ctx, `INSERT INTO inbox(source_cluster,sequence,record_id,record_json,digest,status,received_at)
				VALUES(?,?,?,?,?,'received',?)`, sourceCluster, envelope.Sequence, envelope.Record.ID, recordJSON,
				envelope.Record.Digest, dbTime(now)); err != nil {
				return result, fmt.Errorf("write inbox sequence %d: %w", envelope.Sequence, err)
			}
			result.Accepted++
		}
		expected++
	}
	if err := tx.Commit(); err != nil {
		return result, fmt.Errorf("commit inbox: %w", err)
	}
	result.AckSequence, err = s.inboundAck(ctx, sourceCluster)
	if err != nil {
		return result, err
	}
	return result, nil
}

func (s *Store) PendingInbox(ctx context.Context, limit int) ([]Envelope, error) {
	if limit < 1 || limit > 1000 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT source_cluster,sequence,record_json,received_at FROM inbox
		WHERE status='received' ORDER BY received_at,source_cluster,sequence LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("read pending inbox: %w", err)
	}
	defer rows.Close()
	var envelopes []Envelope
	for rows.Next() {
		var envelope Envelope
		var recordJSON, receivedText string
		if err := rows.Scan(&envelope.PeerID, &envelope.Sequence, &recordJSON, &receivedText); err != nil {
			return nil, fmt.Errorf("scan inbox: %w", err)
		}
		if err := unmarshalJSON(recordJSON, &envelope.Record); err != nil {
			return nil, err
		}
		envelope.QueuedAt, err = parseDBTime(receivedText)
		if err != nil {
			return nil, err
		}
		envelopes = append(envelopes, envelope)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate inbox: %w", err)
	}
	return envelopes, nil
}

func (s *Store) MarkInboxRejected(ctx context.Context, sourceCluster string, sequence int64, reason string) error {
	if reason == "" {
		reason = "rejected"
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin reject transaction: %w", err)
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE inbox SET status='rejected',error=?,applied_at=?
		WHERE source_cluster=? AND sequence=? AND status='received'`, reason, dbTime(now), sourceCluster, sequence)
	if err != nil {
		return fmt.Errorf("reject inbox: %w", err)
	}
	count, _ := result.RowsAffected()
	if count == 0 {
		return ErrNotFound
	}
	if err := advanceInboundAck(ctx, tx, sourceCluster, now); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit rejection: %w", err)
	}
	return nil
}

func (s *Store) inboundAck(ctx context.Context, sourceCluster string) (int64, error) {
	var ack int64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(inbound_ack),0) FROM peer_sequences WHERE peer_id=?`, sourceCluster).Scan(&ack)
	if err != nil {
		return 0, fmt.Errorf("read inbound ack: %w", err)
	}
	return ack, nil
}

func inboundAckTx(ctx context.Context, tx *sql.Tx, sourceCluster string) (int64, error) {
	var ack int64
	err := tx.QueryRowContext(ctx, `SELECT inbound_ack FROM peer_sequences WHERE peer_id=?`, sourceCluster).Scan(&ack)
	if errors.Is(err, sql.ErrNoRows) {
		now := time.Now().UTC()
		if _, err := tx.ExecContext(ctx, `INSERT INTO peers(id,base_url,priority,created_at,updated_at) VALUES(?, '', 100, ?, ?)`,
			sourceCluster, dbTime(now), dbTime(now)); err != nil {
			return 0, fmt.Errorf("create inbound peer: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO peer_sequences(peer_id,next_outbound,outbound_ack,inbound_ack,updated_at) VALUES(?,1,0,0,?)`,
			sourceCluster, dbTime(now)); err != nil {
			return 0, fmt.Errorf("create inbound watermark: %w", err)
		}
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read inbound watermark: %w", err)
	}
	return ack, nil
}

func advanceInboundAck(ctx context.Context, tx *sql.Tx, sourceCluster string, now time.Time) error {
	ack, err := inboundAckTx(ctx, tx, sourceCluster)
	if err != nil {
		return err
	}
	for {
		var status string
		err := tx.QueryRowContext(ctx, `SELECT status FROM inbox WHERE source_cluster=? AND sequence=?`, sourceCluster, ack+1).Scan(&status)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return fmt.Errorf("read next inbox status: %w", err)
		}
		if status != "applied" && status != "rejected" {
			break
		}
		ack++
	}
	if _, err := tx.ExecContext(ctx, `UPDATE peer_sequences SET inbound_ack=?,updated_at=? WHERE peer_id=?`, ack, dbTime(now), sourceCluster); err != nil {
		return fmt.Errorf("advance inbound ack: %w", err)
	}
	return nil
}

func (s *Store) CompactInbox(ctx context.Context, sourceCluster string, retain int64) (int64, error) {
	if retain < 0 {
		return 0, fmt.Errorf("retain must be non-negative")
	}
	ack, err := s.inboundAck(ctx, sourceCluster)
	if err != nil {
		return 0, err
	}
	cutoff := ack - retain
	if cutoff <= 0 {
		return 0, nil
	}
	result, err := s.db.ExecContext(ctx, `DELETE FROM inbox WHERE source_cluster=? AND sequence<=? AND status IN ('applied','rejected')`,
		sourceCluster, cutoff)
	if err != nil {
		return 0, fmt.Errorf("compact inbox: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count compacted inbox: %w", err)
	}
	return count, nil
}
