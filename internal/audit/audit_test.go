package audit_test

import (
	"context"
	"path/filepath"
	"strconv"
	"testing"

	"servicefederator/internal/audit"
	"servicefederator/internal/store"
)

func openStore(t *testing.T, cluster string) *store.Store {
	t.Helper()
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), cluster+".db"), cluster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	return database
}

func envelope(source, serviceUID string, seq int) store.Envelope {
	record := store.ExportRecord{
		ID: source + ":" + serviceUID + ":" + strconv.Itoa(seq), SourceCluster: source, ServiceUID: serviceUID,
		Namespace: "default", Name: "catalog", Epoch: int64(seq), Generation: 1,
		Ports:     []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
		Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: serviceUID, Host: "fixture", InstanceGeneration: 1}},
	}
	record.Digest, _ = record.CalculateDigest()
	return store.Envelope{PeerID: "consumer", Sequence: int64(seq), Record: record}
}

func seedAndCompact(t *testing.T, database *store.Store, source string, count int) {
	t.Helper()
	ctx := context.Background()
	envelopes := make([]store.Envelope, 0, count)
	for seq := 1; seq <= count; seq++ {
		envelopes = append(envelopes, envelope(source, "catalog-uid", seq))
	}
	if _, err := database.Receive(ctx, source, envelopes); err != nil {
		t.Fatal(err)
	}
	for seq := 1; seq <= count; seq++ {
		if _, _, err := database.ApplyInbox(ctx, source, int64(seq)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := database.CompactInbox(ctx, source, 0); err != nil {
		t.Fatal(err)
	}
}

func findingCodes(report audit.Report) map[string]int {
	counts := map[string]int{}
	for _, finding := range report.Findings {
		counts[finding.Code]++
	}
	return counts
}

func TestAuditHealthyAfterFullCompaction(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	seedAndCompact(t, database, "east", 4)
	seedAndCompact(t, database, "west", 3)

	report, err := audit.New(database).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Healthy() {
		t.Fatalf("compacted database reported findings: %+v", report.Findings)
	}
}

func TestAuditDetectsArchiveGap(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	seedAndCompact(t, database, "east", 5)

	if _, err := database.DB().ExecContext(ctx, `DELETE FROM inbox_archive WHERE source_cluster='east' AND sequence=3`); err != nil {
		t.Fatal(err)
	}
	report, err := audit.New(database).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	codes := findingCodes(report)
	if codes["INBOX_ARCHIVE_GAP"] == 0 {
		t.Fatalf("expected INBOX_ARCHIVE_GAP finding, got %+v", report.Findings)
	}
}

func TestAuditDetectsCompactionTreeDigestTampering(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	seedAndCompact(t, database, "east", 4)

	// Tamper with archived evidence without updating the recorded tree digest.
	if _, err := database.DB().ExecContext(ctx, `UPDATE inbox_archive SET digest=substr(digest,2)||'f' WHERE source_cluster='east' AND sequence=2`); err != nil {
		t.Fatal(err)
	}
	report, err := audit.New(database).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	codes := findingCodes(report)
	if codes["COMPACTION_TREE_DIGEST"] == 0 {
		t.Fatalf("expected COMPACTION_TREE_DIGEST finding, got %+v", report.Findings)
	}
}

func TestAuditDetectsCompactionWindowAndRowCountDrift(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	seedAndCompact(t, database, "east", 4)

	if _, err := database.DB().ExecContext(ctx, `UPDATE inbox_compactions SET rows_compacted=99 WHERE source_cluster='east'`); err != nil {
		t.Fatal(err)
	}
	if _, err := database.DB().ExecContext(ctx,
		`UPDATE inbox_compactions SET to_sequence=to_sequence+2 WHERE source_cluster='east'`); err != nil {
		t.Fatal(err)
	}
	// The table's CHECK(ack_after = ack_before) blocks a normal UPDATE, which is
	// itself the defense. Bypass it the way a corrupted on-disk database would,
	// then confirm the auditor independently catches the moved watermark.
	if _, err := database.DB().ExecContext(ctx, `PRAGMA ignore_check_constraints=ON`); err != nil {
		t.Fatal(err)
	}
	if _, err := database.DB().ExecContext(ctx,
		`UPDATE inbox_compactions SET ack_after=ack_before+1 WHERE source_cluster='east'`); err != nil {
		t.Fatal(err)
	}
	if _, err := database.DB().ExecContext(ctx, `PRAGMA ignore_check_constraints=ON`); err != nil {
		t.Fatal(err)
	}
	report, err := audit.New(database).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	codes := findingCodes(report)
	for _, code := range []string{"COMPACTION_ROW_COUNT", "COMPACTION_ACK_MOVED", "COMPACTION_PAST_WATERMARK"} {
		if codes[code] == 0 {
			t.Fatalf("expected %s finding, got %+v", code, report.Findings)
		}
	}
}

func TestAuditDetectsDuplicateEvidenceAcrossInboxAndArchive(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	// Compact seq 1-3, then force a terminal inbox row back inside the archived
	// prefix to simulate a botched manual edit.
	seedAndCompact(t, database, "east", 3)
	record := envelope("east", "catalog-uid", 2).Record
	if _, err := database.DB().ExecContext(ctx, `INSERT INTO inbox(source_cluster,sequence,record_id,record_json,digest,status,received_at)
		VALUES('east',2,?,?,?,'applied',?)`, "manual:2", `{"id":"manual:2"}`, record.Digest, "2026-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	report, err := audit.New(database).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	codes := findingCodes(report)
	if codes["INBOX_ARCHIVE_DUPLICATE"] == 0 || codes["INBOX_ARCHIVE_OVERLAP"] == 0 {
		t.Fatalf("expected duplicate/overlap findings, got %+v", report.Findings)
	}
}
