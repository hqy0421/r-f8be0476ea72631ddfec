package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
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
		if envelope.Record.SourceCluster != sourceCluster {
			return result, fmt.Errorf("envelope %d claims source %q", envelope.Sequence, envelope.Record.SourceCluster)
		}
		if err := envelope.Record.Validate(); err != nil {
			return result, fmt.Errorf("validate envelope %d: %w", envelope.Sequence, err)
		}
		if envelope.Sequence <= currentAck {
			// A redelivery of an already-acknowledged sequence. Compaction may
			// have moved its evidence into inbox_archive, so the digest must be
			// verified against both stores before accepting it as a duplicate.
			if err := requirePersistedDigest(ctx, tx, sourceCluster, envelope.Sequence, envelope.Record.Digest); err != nil {
				return result, fmt.Errorf("envelope %d: %w", envelope.Sequence, err)
			}
			result.Duplicate++
			continue
		}
		if envelope.Sequence != expected {
			result.BlockedAt = expected
			result.AckSequence = currentAck
			result.Error = fmt.Sprintf("expected sequence %d, received %d", expected, envelope.Sequence)
			return result, fmt.Errorf("%w: %s", ErrSequenceGap, result.Error)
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

// requirePersistedDigest verifies that a sequence was previously accepted with
// exactly the supplied digest, checking the live inbox first and the compaction
// archive second. A missing record means the acknowledged history cannot be
// proven, which is an integrity failure rather than a harmless duplicate.
func requirePersistedDigest(ctx context.Context, tx *sql.Tx, sourceCluster string, sequence int64, digest string) error {
	var persisted string
	err := tx.QueryRowContext(ctx, `SELECT digest FROM inbox WHERE source_cluster=? AND sequence=?`, sourceCluster, sequence).Scan(&persisted)
	if errors.Is(err, sql.ErrNoRows) {
		err = tx.QueryRowContext(ctx, `SELECT digest FROM inbox_archive WHERE source_cluster=? AND sequence=?`, sourceCluster, sequence).Scan(&persisted)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("sequence %d is below the acknowledged watermark but has no stored evidence: %w", sequence, ErrDigestMismatch)
	}
	if err != nil {
		return fmt.Errorf("read persisted digest for sequence %d: %w", sequence, err)
	}
	if persisted != digest {
		return fmt.Errorf("sequence %d changed digest: %w", sequence, ErrDigestMismatch)
	}
	return nil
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

type compactRow struct {
	sequence   int64
	recordID   string
	digest     string
	status     string
	receivedAt string
	appliedAt  sql.NullString
}

// CompactInbox safely removes terminal inbox rows for one source. Only rows at
// or below the acknowledged watermark minus retain can be removed; every
// removed row leaves its digest evidence and status in inbox_archive, and an
// immutable run record (including a tree digest of the archived window) is
// written in the same transaction. The inbound acknowledgement is never moved.
//
// The function refuses to cross an early unprojected ('received') row: because
// the watermark only advances over contiguous terminal rows, such a row is
// itself the boundary, but the explicit check keeps that guarantee independent
// of watermark bookkeeping. It also verifies that the archive plus the
// remaining inbox cover the acknowledged prefix without gaps.
func (s *Store) CompactInbox(ctx context.Context, sourceCluster string, retain int64) (CompactionResult, error) {
	if err := s.ensureOpen(); err != nil {
		return CompactionResult{}, err
	}
	if err := validateID("source cluster", sourceCluster); err != nil {
		return CompactionResult{}, err
	}
	if retain < 0 {
		return CompactionResult{}, fmt.Errorf("retain must be non-negative")
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return CompactionResult{}, fmt.Errorf("begin compaction transaction: %w", err)
	}
	defer tx.Rollback()

	ack, err := inboundAckTx(ctx, tx, sourceCluster)
	if err != nil {
		return CompactionResult{}, err
	}
	result := CompactionResult{SourceCluster: sourceCluster, AckBefore: ack, AckAfter: ack, CutoffSequence: ack - retain}
	if result.CutoffSequence <= 0 {
		if err := tx.Rollback(); err != nil {
			return result, err
		}
		return result, nil
	}

	// Find the sequences already archived; new evidence must extend that prefix
	// contiguously, otherwise a missing or overlapping window would be created.
	var archivedHigh int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(sequence),0) FROM inbox_archive WHERE source_cluster=?`, sourceCluster).Scan(&archivedHigh); err != nil {
		return result, fmt.Errorf("read archive high-water mark: %w", err)
	}

	// Never cross an early unprojected record. No 'received' row may exist in
	// the window that compaction is about to remove.
	var pending int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM inbox WHERE source_cluster=? AND sequence<=? AND status='received'`,
		sourceCluster, result.CutoffSequence).Scan(&pending); err != nil {
		return result, fmt.Errorf("check pending inbox rows: %w", err)
	}
	if pending > 0 {
		return result, fmt.Errorf("%w: %d unprojected row(s) at or below sequence %d block compaction", ErrSequenceGap, pending, result.CutoffSequence)
	}

	rows, err := tx.QueryContext(ctx, `SELECT sequence,record_id,digest,status,received_at,applied_at FROM inbox
		WHERE source_cluster=? AND sequence<=? AND status IN ('applied','rejected') ORDER BY sequence`,
		sourceCluster, result.CutoffSequence)
	if err != nil {
		return result, fmt.Errorf("read compactable inbox rows: %w", err)
	}
	var compacted []compactRow
	for rows.Next() {
		var row compactRow
		if err := rows.Scan(&row.sequence, &row.recordID, &row.digest, &row.status, &row.receivedAt, &row.appliedAt); err != nil {
			rows.Close()
			return result, fmt.Errorf("scan compactable inbox row: %w", err)
		}
		compacted = append(compacted, row)
	}
	if err := rows.Close(); err != nil {
		return result, fmt.Errorf("close compactable rows: %w", err)
	}
	if err := rows.Err(); err != nil {
		return result, fmt.Errorf("iterate compactable rows: %w", err)
	}
	if len(compacted) == 0 {
		if err := tx.Rollback(); err != nil {
			return result, err
		}
		return result, nil
	}

	// The archived evidence must form one contiguous prefix with what is
	// already stored. The first new sequence has to follow archivedHigh exactly.
	if compacted[0].sequence != archivedHigh+1 {
		return result, fmt.Errorf("compaction window starts at %d but archive ends at %d: %w",
			compacted[0].sequence, archivedHigh, ErrSequenceGap)
	}
	for index, row := range compacted {
		if row.sequence != archivedHigh+int64(index)+1 {
			return result, fmt.Errorf("non-contiguous compaction window at sequence %d: %w", row.sequence, ErrSequenceGap)
		}
	}
	windowEnd := compacted[len(compacted)-1].sequence

	hash := sha256.New()
	for _, row := range compacted {
		hash.Write([]byte(fmt.Sprintf("%d|%s|%s|%s\n", row.sequence, row.recordID, row.digest, row.status)))
	}
	treeDigest := hex.EncodeToString(hash.Sum(nil))

	for _, row := range compacted {
		if _, err := tx.ExecContext(ctx, `INSERT INTO inbox_archive(
			source_cluster,sequence,record_id,digest,status,received_at,applied_at,compacted_at
		) VALUES(?,?,?,?,?,?,?,?)`, sourceCluster, row.sequence, row.recordID, row.digest, row.status,
			row.receivedAt, row.appliedAt, dbTime(now)); err != nil {
			return result, fmt.Errorf("archive inbox sequence %d: %w", row.sequence, err)
		}
	}
	deleteResult, err := tx.ExecContext(ctx, `DELETE FROM inbox WHERE source_cluster=? AND sequence<=? AND status IN ('applied','rejected')`,
		sourceCluster, result.CutoffSequence)
	if err != nil {
		return result, fmt.Errorf("delete compacted inbox rows: %w", err)
	}
	deleted, err := deleteResult.RowsAffected()
	if err != nil {
		return result, fmt.Errorf("count deleted inbox rows: %w", err)
	}
	if deleted != int64(len(compacted)) {
		return result, fmt.Errorf("compaction deleted %d rows but archived %d", deleted, len(compacted))
	}

	runResult, err := tx.ExecContext(ctx, `INSERT INTO inbox_compactions(
		source_cluster,from_sequence,to_sequence,ack_before,ack_after,rows_compacted,tree_digest,created_at
	) VALUES(?,?,?,?,?,?,?,?)`, sourceCluster, compacted[0].sequence, windowEnd, ack, ack, deleted, treeDigest, dbTime(now))
	if err != nil {
		return result, fmt.Errorf("write compaction run: %w", err)
	}
	runID, err := runResult.LastInsertId()
	if err != nil {
		return result, fmt.Errorf("read compaction run id: %w", err)
	}

	// Post-condition inside the same transaction: the watermark is unchanged
	// and the acknowledged prefix is still fully evidenced by archive + inbox.
	ackAfter, err := inboundAckTx(ctx, tx, sourceCluster)
	if err != nil {
		return result, err
	}
	if ackAfter != ack {
		return result, fmt.Errorf("compaction moved inbound ack from %d to %d", ack, ackAfter)
	}
	if err := requireContiguousEvidence(ctx, tx, sourceCluster, ack); err != nil {
		return result, err
	}
	var archiveTotal int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM inbox_archive WHERE source_cluster=?`, sourceCluster).Scan(&archiveTotal); err != nil {
		return result, fmt.Errorf("count archive rows: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return result, fmt.Errorf("commit compaction: %w", err)
	}
	result.AckAfter = ackAfter
	result.RowsDeleted = deleted
	result.ArchiveTotal = archiveTotal
	result.Ran = true
	result.Run = &CompactionRun{ID: runID, SourceCluster: sourceCluster, FromSequence: compacted[0].sequence,
		ToSequence: windowEnd, AckBefore: ack, AckAfter: ackAfter, RowsCompacted: deleted, TreeDigest: treeDigest,
		CreatedAt: now}
	return result, nil
}

// requireContiguousEvidence verifies that every sequence from 1 through
// acknowledged has exactly one evidence row, either in inbox_archive or in the
// live inbox. This is the durable representation of the gap-free prefix.
func requireContiguousEvidence(ctx context.Context, tx *sql.Tx, sourceCluster string, acknowledged int64) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT sequence FROM (
			SELECT sequence FROM inbox_archive WHERE source_cluster=? AND sequence<=?
			UNION ALL
			SELECT sequence FROM inbox WHERE source_cluster=? AND sequence<=?
		) ORDER BY sequence`, sourceCluster, acknowledged, sourceCluster, acknowledged)
	if err != nil {
		return fmt.Errorf("read evidence union: %w", err)
	}
	defer rows.Close()
	var expected int64 = 1
	for rows.Next() {
		var sequence int64
		if err := rows.Scan(&sequence); err != nil {
			return fmt.Errorf("scan evidence union: %w", err)
		}
		if sequence != expected {
			return fmt.Errorf("evidence gap: expected sequence %d, found %d: %w", expected, sequence, ErrSequenceGap)
		}
		expected++
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate evidence union: %w", err)
	}
	if expected-1 != acknowledged {
		return fmt.Errorf("evidence covers %d sequences but watermark is %d: %w", expected-1, acknowledged, ErrSequenceGap)
	}
	return nil
}

// CompactAllInboxes compacts every source that currently has an inbound
// watermark. Each source is compacted in its own transaction so one source's
// failure does not roll back the others; the returned results preserve order.
func (s *Store) CompactAllInboxes(ctx context.Context, retain int64) ([]CompactionResult, error) {
	if retain < 0 {
		return nil, fmt.Errorf("retain must be non-negative")
	}
	rows, err := s.db.QueryContext(ctx, `SELECT peer_id FROM peer_sequences ORDER BY peer_id`)
	if err != nil {
		return nil, fmt.Errorf("list inbox sources: %w", err)
	}
	var sources []string
	for rows.Next() {
		var peer string
		if err := rows.Scan(&peer); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan inbox source: %w", err)
		}
		sources = append(sources, peer)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close inbox sources: %w", err)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate inbox sources: %w", err)
	}
	results := make([]CompactionResult, 0, len(sources))
	for _, source := range sources {
		result, err := s.CompactInbox(ctx, source, retain)
		if err != nil {
			return results, fmt.Errorf("compact source %q: %w", source, err)
		}
		results = append(results, result)
	}
	return results, nil
}

// CompactionRuns returns the immutable compaction records for one source,
// oldest first. They are the audit trail of what was removed from the inbox.
func (s *Store) CompactionRuns(ctx context.Context, sourceCluster string) ([]CompactionRun, error) {
	if err := validateID("source cluster", sourceCluster); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,source_cluster,from_sequence,to_sequence,ack_before,ack_after,
		rows_compacted,tree_digest,created_at FROM inbox_compactions WHERE source_cluster=? ORDER BY id`, sourceCluster)
	if err != nil {
		return nil, fmt.Errorf("list compaction runs: %w", err)
	}
	defer rows.Close()
	var runs []CompactionRun
	for rows.Next() {
		var run CompactionRun
		var createdText string
		if err := rows.Scan(&run.ID, &run.SourceCluster, &run.FromSequence, &run.ToSequence, &run.AckBefore,
			&run.AckAfter, &run.RowsCompacted, &run.TreeDigest, &createdText); err != nil {
			return nil, fmt.Errorf("scan compaction run: %w", err)
		}
		run.CreatedAt, err = parseDBTime(createdText)
		if err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	return runs, rows.Err()
}
