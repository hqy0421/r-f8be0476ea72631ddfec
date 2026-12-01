package app_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"testing"

	"servicefederator/internal/app"
	"servicefederator/internal/store"
)

func compactEnvelope(source, serviceUID string, seq int) store.Envelope {
	record := store.ExportRecord{
		ID: source + ":" + serviceUID + ":" + strconv.Itoa(seq), SourceCluster: source, ServiceUID: serviceUID,
		Namespace: "default", Name: "catalog", Epoch: int64(seq), Generation: 1,
		Ports:     []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
		Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: serviceUID, Host: "fixture", InstanceGeneration: 1}},
	}
	record.Digest, _ = record.CalculateDigest()
	return store.Envelope{PeerID: "consumer", Sequence: int64(seq), Record: record}
}

func receiveAndApplyAll(t *testing.T, handler http.Handler, database *store.Store, source, serviceUID string, count int) []store.Envelope {
	t.Helper()
	ctx := context.Background()
	envelopes := make([]store.Envelope, 0, count)
	for seq := 1; seq <= count; seq++ {
		envelopes = append(envelopes, compactEnvelope(source, serviceUID, seq))
	}
	if _, err := database.Receive(ctx, source, envelopes); err != nil {
		t.Fatal(err)
	}
	for seq := 1; seq <= count; seq++ {
		if _, _, err := database.ApplyInbox(ctx, source, int64(seq)); err != nil {
			t.Fatal(err)
		}
	}
	return envelopes
}

func TestCompactionEndpointPreservesProjectionAndAudit(t *testing.T) {
	ctx := context.Background()
	consumerStore := openStore(t, "consumer")
	consumer := app.New(app.Config{Store: consumerStore})
	envelopes := receiveAndApplyAll(t, consumer.Handler(), consumerStore, "producer", "catalog-uid", 5)

	importedBefore := getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusOK)
	auditBefore := getJSON(t, consumer.Handler(), "/v1/audit", http.StatusOK)

	body := postJSON(t, consumer.Handler(), "/v1/inbox/compact/producer?retain=1", nil, http.StatusOK)
	var result store.CompactionResult
	if err := json.Unmarshal(body, &result); err != nil {
		t.Fatal(err)
	}
	if !result.Ran || result.RowsDeleted != 4 || result.AckBefore != result.AckAfter || result.AckAfter != 5 {
		t.Fatalf("unexpected compaction response: %+v", result)
	}
	if result.Run == nil || result.Run.TreeDigest == "" {
		t.Fatalf("missing run evidence in response: %+v", result.Run)
	}

	// State summary exposes both the slimmed inbox and the retained evidence.
	stateBody := getJSON(t, consumer.Handler(), "/v1/state", http.StatusOK)
	var summary store.StateSummary
	if err := json.Unmarshal(stateBody, &summary); err != nil {
		t.Fatal(err)
	}
	if summary.InboxRows != 1 || summary.InboxArchiveRows != 4 || summary.PendingInbox != 0 {
		t.Fatalf("state summary did not reflect compaction: %+v", summary)
	}

	// The projection and the audit verdict are unchanged by compaction.
	importedAfter := getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusOK)
	if string(importedBefore) != string(importedAfter) {
		t.Fatalf("import changed across compaction:\nbefore=%s\nafter=%s", importedBefore, importedAfter)
	}
	auditAfter := getJSON(t, consumer.Handler(), "/v1/audit", http.StatusOK)
	var beforeReport, afterReport map[string]any
	if err := json.Unmarshal(auditBefore, &beforeReport); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(auditAfter, &afterReport); err != nil {
		t.Fatal(err)
	}
	if beforeReport["counts"] == nil || afterReport["counts"] == nil {
		t.Fatal("audit report missing counts")
	}
	beforeCounts, _ := json.Marshal(beforeReport["counts"])
	afterCounts, _ := json.Marshal(afterReport["counts"])
	if string(beforeCounts) != string(afterCounts) {
		t.Fatalf("audit verdict changed across compaction: before=%s after=%s", beforeCounts, afterCounts)
	}

	// The compaction trail is readable over HTTP.
	runsBody := getJSON(t, consumer.Handler(), "/v1/inbox/compactions/producer", http.StatusOK)
	var trail struct {
		Compactions []store.CompactionRun `json:"compactions"`
	}
	if err := json.Unmarshal(runsBody, &trail); err != nil {
		t.Fatal(err)
	}
	if len(trail.Compactions) != 1 || trail.Compactions[0].RowsCompacted != 4 {
		t.Fatalf("compaction trail wrong: %+v", trail)
	}

	// Honest redelivery after compaction is accepted as a duplicate; a changed
	// digest is rejected through the archived evidence.
	honest, err := consumerStore.Receive(ctx, "producer", []store.Envelope{envelopes[0], envelopes[2]})
	if err != nil || honest.Duplicate != 2 {
		t.Fatalf("honest redelivery after compaction: result=%+v err=%v", honest, err)
	}
	tampered := envelopes[1].Record
	tampered.Ports[0].TargetPort = 19099
	tampered.Digest, _ = tampered.CalculateDigest()
	_, err = consumerStore.Receive(ctx, "producer", []store.Envelope{{PeerID: "consumer", Sequence: 2, Record: tampered}})
	if err == nil {
		t.Fatal("tampered redelivery after compaction was accepted")
	}
}

func TestCompactionAllEndpointAndUnknownSource(t *testing.T) {
	consumerStore := openStore(t, "consumer")
	consumer := app.New(app.Config{Store: consumerStore})
	receiveAndApplyAll(t, consumer.Handler(), consumerStore, "east", "svc-east", 3)
	receiveAndApplyAll(t, consumer.Handler(), consumerStore, "west", "svc-west", 4)

	body := postJSON(t, consumer.Handler(), "/v1/inbox/compact?retain=0", nil, http.StatusOK)
	var response struct {
		Compactions []store.CompactionResult `json:"compactions"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Compactions) != 2 {
		t.Fatalf("expected per-source results, got %+v", response)
	}
	for _, result := range response.Compactions {
		if !result.Ran || result.AckBefore != result.AckAfter {
			t.Fatalf("unexpected aggregate result entry: %+v", result)
		}
	}

	// Unknown source is a clean no-op, not a 404: there is simply no watermark.
	unknown := postJSON(t, consumer.Handler(), "/v1/inbox/compact/ghost?retain=0", nil, http.StatusOK)
	var result store.CompactionResult
	if err := json.Unmarshal(unknown, &result); err != nil {
		t.Fatal(err)
	}
	if result.Ran || result.SourceCluster != "ghost" {
		t.Fatalf("unknown source should be a no-op: %+v", result)
	}
}
