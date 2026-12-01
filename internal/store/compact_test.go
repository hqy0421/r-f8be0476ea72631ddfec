package store_test

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"testing"

	"servicefederator/internal/store"
)

// archiveCount reads the durable evidence tables directly so tests never depend
// on the implementation returning its own bookkeeping.
func archiveCount(t *testing.T, database *store.Store, source string) (inbox, archive, compactions int) {
	t.Helper()
	db := database.DB()
	ctx := context.Background()
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM inbox WHERE source_cluster=?`, source).Scan(&inbox); err != nil {
		t.Fatalf("count inbox: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM inbox_archive WHERE source_cluster=?`, source).Scan(&archive); err != nil {
		t.Fatalf("count archive: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM inbox_compactions WHERE source_cluster=?`, source).Scan(&compactions); err != nil {
		t.Fatalf("count compactions: %v", err)
	}
	return inbox, archive, compactions
}

func archiveDigest(t *testing.T, database *store.Store, source string, sequence int64) string {
	t.Helper()
	var digest string
	err := database.DB().QueryRowContext(context.Background(),
		`SELECT digest FROM inbox_archive WHERE source_cluster=? AND sequence=?`, source, sequence).Scan(&digest)
	if err != nil {
		t.Fatalf("read archive digest seq=%d: %v", sequence, err)
	}
	return digest
}

// seedAppliedStream receives count sequential envelopes from source and applies
// every one, returning the records in sequence order.
func seedAppliedStream(t *testing.T, database *store.Store, source, serviceUID string, count int) []store.ExportRecord {
	t.Helper()
	ctx := context.Background()
	records := make([]store.ExportRecord, 0, count)
	envelopes := make([]store.Envelope, 0, count)
	for seq := 1; seq <= count; seq++ {
		record := store.ExportRecord{
			ID: source + ":" + serviceUID + ":" + strconv.Itoa(seq), SourceCluster: source, ServiceUID: serviceUID,
			Namespace: "default", Name: "catalog", Epoch: int64(seq), Generation: 1,
			Ports:     []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
			Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: serviceUID, Host: "fixture", InstanceGeneration: 1}},
		}
		digest, err := record.CalculateDigest()
		if err != nil {
			t.Fatal(err)
		}
		record.Digest = digest
		records = append(records, record)
		envelopes = append(envelopes, store.Envelope{PeerID: database.ClusterID(), Sequence: int64(seq), Record: record})
	}
	if _, err := database.Receive(ctx, source, envelopes); err != nil {
		t.Fatalf("receive stream: %v", err)
	}
	for seq := 1; seq <= count; seq++ {
		if _, _, err := database.ApplyInbox(ctx, source, int64(seq)); err != nil {
			t.Fatalf("apply seq %d: %v", seq, err)
		}
	}
	return records
}

func TestCompactInboxArchivesTerminalRowsAndKeepsWatermark(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	records := seedAppliedStream(t, database, "producer", "catalog-uid", 6)

	_, _, inboundAck, err := database.PeerWatermarks(ctx, "producer")
	if err != nil || inboundAck != 6 {
		t.Fatalf("ack before compaction: ack=%d err=%v", inboundAck, err)
	}
	importedBefore, err := database.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	receiptsBefore, err := database.Receipts(ctx, 100)
	if err != nil || len(receiptsBefore) != 6 {
		t.Fatalf("receipts before compaction: %d err=%v", len(receiptsBefore), err)
	}

	result, err := database.CompactInbox(ctx, "producer", 2)
	if err != nil {
		t.Fatalf("compact: %v", err)
	}
	if !result.Ran || result.RowsDeleted != 4 || result.AckBefore != 6 || result.AckAfter != 6 {
		t.Fatalf("unexpected compaction result: %+v", result)
	}
	if result.Run == nil || result.Run.FromSequence != 1 || result.Run.ToSequence != 4 || result.Run.TreeDigest == "" {
		t.Fatalf("missing or malformed run record: %+v", result.Run)
	}
	if result.CutoffSequence != 4 {
		t.Fatalf("cutoff = %d, want 4", result.CutoffSequence)
	}

	inboxRows, archiveRows, compactionRows := archiveCount(t, database, "producer")
	if inboxRows != 2 || archiveRows != 4 || compactionRows != 1 {
		t.Fatalf("post-compaction counts inbox=%d archive=%d runs=%d", inboxRows, archiveRows, compactionRows)
	}
	for seq := int64(1); seq <= 4; seq++ {
		if got := archiveDigest(t, database, "producer", seq); got != records[seq-1].Digest {
			t.Fatalf("archive digest mismatch at seq %d", seq)
		}
	}

	// Watermark, projection and receipts must be untouched.
	_, _, inboundAck, err = database.PeerWatermarks(ctx, "producer")
	if err != nil || inboundAck != 6 {
		t.Fatalf("ack changed after compaction: ack=%d err=%v", inboundAck, err)
	}
	importedAfter, err := database.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if importedAfter.DecisionRevision != importedBefore.DecisionRevision || importedAfter.UpdatedAt != importedBefore.UpdatedAt {
		t.Fatal("compaction altered the projected import")
	}
	receiptsAfter, err := database.Receipts(ctx, 100)
	if err != nil || len(receiptsAfter) != 6 {
		t.Fatalf("receipts changed after compaction: %d err=%v", len(receiptsAfter), err)
	}
	pending, err := database.PendingInbox(ctx, 100)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending inbox after compaction: %d err=%v", len(pending), err)
	}

	// A second compaction extends the archive contiguously and never rewrites
	// the existing prefix.
	second, err := database.CompactInbox(ctx, "producer", 0)
	if err != nil {
		t.Fatalf("second compaction: %v", err)
	}
	if !second.Ran || second.RowsDeleted != 2 || second.Run.FromSequence != 5 || second.Run.ToSequence != 6 {
		t.Fatalf("unexpected second run: %+v", second)
	}
	inboxRows, archiveRows, compactionRows = archiveCount(t, database, "producer")
	if inboxRows != 0 || archiveRows != 6 || compactionRows != 2 {
		t.Fatalf("post-second counts inbox=%d archive=%d runs=%d", inboxRows, archiveRows, compactionRows)
	}
}

func TestCompactedRedeliveryVerifiesDigestAgainstArchive(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	records := seedAppliedStream(t, database, "producer", "catalog-uid", 4)
	if _, err := database.CompactInbox(ctx, "producer", 0); err != nil {
		t.Fatal(err)
	}
	inboxRows, archiveRows, _ := archiveCount(t, database, "producer")
	if inboxRows != 0 || archiveRows != 4 {
		t.Fatalf("expected fully archived source, got inbox=%d archive=%d", inboxRows, archiveRows)
	}

	// Honest redelivery of compacted sequences is still a duplicate and must
	// carry the original digest through archive verification.
	honest := []store.Envelope{
		{PeerID: "consumer", Sequence: 1, Record: records[0]},
		{PeerID: "consumer", Sequence: 3, Record: records[2]},
	}
	result, err := database.Receive(ctx, "producer", honest)
	if err != nil {
		t.Fatalf("honest redelivery rejected: %v", err)
	}
	if result.Duplicate != 2 || result.Accepted != 0 || result.AckSequence != 4 {
		t.Fatalf("redelivery result wrong: %+v", result)
	}

	// A redelivery whose payload digest changed must be caught even though the
	// inbox row itself is gone.
	tampered := records[1]
	tampered.Ports[0].TargetPort = 19099
	newDigest, err := tampered.CalculateDigest()
	if err != nil {
		t.Fatal(err)
	}
	tampered.Digest = newDigest
	_, err = database.Receive(ctx, "producer", []store.Envelope{{PeerID: "consumer", Sequence: 2, Record: tampered}})
	if !errors.Is(err, store.ErrDigestMismatch) {
		t.Fatalf("tampered redelivery: expected digest mismatch, got %v", err)
	}

	// Acknowledged history with no evidence anywhere is an integrity failure.
	var probe sql.NullString
	if err := database.DB().QueryRowContext(ctx, `SELECT 1 FROM inbox_archive WHERE source_cluster='producer' AND sequence=1`).Scan(&probe); err != nil {
		t.Fatal(err)
	}
	if _, err := database.DB().ExecContext(ctx, `DELETE FROM inbox_archive WHERE source_cluster='producer' AND sequence=1`); err != nil {
		t.Fatal(err)
	}
	_, err = database.Receive(ctx, "producer", []store.Envelope{{PeerID: "consumer", Sequence: 1, Record: records[0]}})
	if !errors.Is(err, store.ErrDigestMismatch) {
		t.Fatalf("missing-evidence redelivery: expected integrity error, got %v", err)
	}
}

func TestCompactionRefusesToCrossAnEarlyUnprojectedRecord(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	seedAppliedStream(t, database, "producer", "catalog-uid", 3)

	// Sequence 4 is durably received but never projected; the ack stays at 3.
	next := store.ExportRecord{
		ID: "producer:catalog-uid:4", SourceCluster: "producer", ServiceUID: "catalog-uid", Namespace: "default",
		Name: "catalog", Epoch: 4, Generation: 1,
		Ports:     []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
		Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: "catalog-uid", Host: "fixture", InstanceGeneration: 1}},
	}
	next.Digest, _ = next.CalculateDigest()
	if _, err := database.Receive(ctx, "producer", []store.Envelope{{PeerID: "consumer", Sequence: 4, Record: next}}); err != nil {
		t.Fatal(err)
	}
	_, _, inboundAck, err := database.PeerWatermarks(ctx, "producer")
	if err != nil || inboundAck != 3 {
		t.Fatalf("ack should stay at 3 behind unprojected seq 4: ack=%d err=%v", inboundAck, err)
	}

	// The unprojected row sits above the watermark, so compaction of the
	// acknowledged prefix must leave it (and the pending payload) untouched.
	result, err := database.CompactInbox(ctx, "producer", 0)
	if err != nil {
		t.Fatalf("compacting the acknowledged prefix should succeed: %v", err)
	}
	if !result.Ran || result.RowsDeleted != 3 || result.AckAfter != 3 {
		t.Fatalf("unexpected compaction below the boundary: %+v", result)
	}
	inboxRows, archiveRows, compactionRows := archiveCount(t, database, "producer")
	if inboxRows != 1 || archiveRows != 3 || compactionRows != 1 {
		t.Fatalf("unprojected row must remain live: inbox=%d archive=%d runs=%d", inboxRows, archiveRows, compactionRows)
	}
	var pendingStatus string
	if err := database.DB().QueryRowContext(ctx,
		`SELECT status FROM inbox WHERE source_cluster='producer' AND sequence=4`).Scan(&pendingStatus); err != nil {
		t.Fatalf("read unprojected row: %v", err)
	}
	if pendingStatus != "received" {
		t.Fatalf("unprojected row status changed to %q", pendingStatus)
	}
	pending, err := database.PendingInbox(ctx, 100)
	if err != nil || len(pending) != 1 || pending[0].Sequence != 4 {
		t.Fatalf("pending payload was lost: %+v err=%v", pending, err)
	}

	// Defense in depth: force the dangerous shape where a 'received' row lies
	// inside the requested compaction window (seq 2, while the watermark still
	// claims the prefix is terminal). Compaction must refuse and change nothing.
	reseed := openStore(t, "reseed-consumer")
	seedAppliedStream(t, reseed, "producer", "catalog-uid", 3)
	if _, err := reseed.DB().ExecContext(ctx,
		`UPDATE inbox SET status='received', applied_at=NULL WHERE source_cluster='producer' AND sequence=2`); err != nil {
		t.Fatal(err)
	}
	_, err = reseed.CompactInbox(ctx, "producer", 0)
	if !errors.Is(err, store.ErrSequenceGap) {
		t.Fatalf("expected compaction to refuse crossing an unprojected row, got %v", err)
	}
	inboxRows, archiveRows, compactionRows = archiveCount(t, reseed, "producer")
	if inboxRows != 3 || archiveRows != 0 || compactionRows != 0 {
		t.Fatalf("refused compaction must not change state: inbox=%d archive=%d runs=%d", inboxRows, archiveRows, compactionRows)
	}
}

func TestCompactionPreservesGapSemanticsAfterRestart(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	records := seedAppliedStream(t, database, "producer", "catalog-uid", 5)
	if _, err := database.CompactInbox(ctx, "producer", 0); err != nil {
		t.Fatal(err)
	}

	// Reopening simulates a restart: gap detection must still work using the
	// watermark, and sequence 6 cannot jump ahead of the acknowledged prefix.
	reopened, err := store.Open(ctx, database.Path(), "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	_, _, inboundAck, err := reopened.PeerWatermarks(ctx, "producer")
	if err != nil || inboundAck != 5 {
		t.Fatalf("watermark lost across reopen: ack=%d err=%v", inboundAck, err)
	}
	_, err = reopened.Receive(ctx, "producer", []store.Envelope{{PeerID: "consumer", Sequence: 7, Record: records[0]}})
	if !errors.Is(err, store.ErrSequenceGap) {
		t.Fatalf("gap not detected after restart compaction: %v", err)
	}
	// The correct next sequence is accepted and advances the stream.
	next := store.ExportRecord{
		ID: "producer:catalog-uid:6", SourceCluster: "producer", ServiceUID: "catalog-uid", Namespace: "default",
		Name: "catalog", Epoch: 6, Generation: 1,
		Ports:     []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
		Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: "catalog-uid", Host: "fixture", InstanceGeneration: 1}},
	}
	next.Digest, _ = next.CalculateDigest()
	if _, err := reopened.Receive(ctx, "producer", []store.Envelope{{PeerID: "consumer", Sequence: 6, Record: next}}); err != nil {
		t.Fatalf("next sequence rejected: %v", err)
	}
}

func TestCompactAllInboxesHandlesSourcesIndependently(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	seedAppliedStream(t, database, "east", "svc-east", 3)
	seedAppliedStream(t, database, "west", "svc-west", 5)

	results, err := database.CompactAllInboxes(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 {
		t.Fatalf("expected one result per source, got %d", len(results))
	}
	bySource := map[string]store.CompactionResult{}
	for _, result := range results {
		bySource[result.SourceCluster] = result
		if result.AckBefore != result.AckAfter {
			t.Fatalf("source %s moved its watermark", result.SourceCluster)
		}
	}
	if bySource["east"].RowsDeleted != 2 || bySource["west"].RowsDeleted != 4 {
		t.Fatalf("unexpected per-source deletion: east=%+v west=%+v", bySource["east"], bySource["west"])
	}
	eastInbox, eastArchive, eastRuns := archiveCount(t, database, "east")
	westInbox, westArchive, westRuns := archiveCount(t, database, "west")
	if eastInbox != 1 || eastArchive != 2 || eastRuns != 1 {
		t.Fatalf("east state wrong: inbox=%d archive=%d runs=%d", eastInbox, eastArchive, eastRuns)
	}
	if westInbox != 1 || westArchive != 4 || westRuns != 1 {
		t.Fatalf("west state wrong: inbox=%d archive=%d runs=%d", westInbox, westArchive, westRuns)
	}

	runs, err := database.CompactionRuns(ctx, "west")
	if err != nil || len(runs) != 1 || runs[0].RowsCompacted != 4 || runs[0].AckBefore != 5 || runs[0].AckAfter != 5 {
		t.Fatalf("compaction run trail wrong: %+v err=%v", runs, err)
	}
}

func TestCompactInboxRetainAndEmptyCases(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	seedAppliedStream(t, database, "producer", "catalog-uid", 2)

	// retain covering the whole acknowledged prefix removes nothing.
	result, err := database.CompactInbox(ctx, "producer", 2)
	if err != nil || result.Ran {
		t.Fatalf("retain>=ack should be a no-op: %+v err=%v", result, err)
	}
	result, err = database.CompactInbox(ctx, "producer", 10)
	if err != nil || result.Ran {
		t.Fatalf("large retain should be a no-op: %+v err=%v", result, err)
	}
	if _, err := database.CompactInbox(ctx, "producer", -1); err == nil {
		t.Fatal("negative retain must be rejected")
	}
	// An unknown source has no watermark and therefore nothing to compact.
	unknown, err := database.CompactInbox(ctx, "never-heard-of", 0)
	if err != nil {
		t.Fatalf("unknown source should not error: %v", err)
	}
	if unknown.Ran || unknown.AckBefore != 0 {
		t.Fatalf("unknown source should be an empty no-op: %+v", unknown)
	}
}
