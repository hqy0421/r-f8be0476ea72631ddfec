package store_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"servicefederator/internal/store"
)

func TestFanoutKeepsSameRecordWithIndependentSequences(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "producer")
	for _, peer := range []string{"consumer-a", "consumer-b"} {
		_, err := database.PutPeer(ctx, store.Cluster{ID: peer, BaseURL: "http://" + peer + ":8080"})
		if err != nil {
			t.Fatalf("put peer %s: %v", peer, err)
		}
	}
	service := putCatalog(t, database, "catalog-uid", 1, "catalog-1", "fixture-a")
	record := recordFrom(service)
	record, envelopes, err := database.QueueExport(ctx, record, []string{"consumer-b", "consumer-a"})
	if err != nil {
		t.Fatal(err)
	}
	if record.Epoch != 1 || len(envelopes) != 2 {
		t.Fatalf("unexpected fanout: epoch=%d envelopes=%d", record.Epoch, len(envelopes))
	}
	if envelopes[0].Record.Digest != envelopes[1].Record.Digest {
		t.Fatal("fanout changed record bytes between peers")
	}
	if envelopes[0].Sequence != 1 || envelopes[1].Sequence != 1 {
		t.Fatalf("each peer needs its own first sequence: %+v", envelopes)
	}
	if err := database.AcknowledgeOutbox(ctx, "consumer-a", 1); err != nil {
		t.Fatal(err)
	}
	pendingA, _ := database.PendingOutbox(ctx, "consumer-a", 10)
	pendingB, _ := database.PendingOutbox(ctx, "consumer-b", 10)
	if len(pendingA) != 0 || len(pendingB) != 1 {
		t.Fatalf("ack leaked across peers: a=%d b=%d", len(pendingA), len(pendingB))
	}
}

func TestGapBlocksNewerContractUntilMissingSequenceArrives(t *testing.T) {
	ctx := context.Background()
	producer := openStore(t, "producer")
	consumer := openStore(t, "consumer")
	_, _ = producer.PutPeer(ctx, store.Cluster{ID: "consumer", BaseURL: "http://consumer:8080"})
	service := putCatalog(t, producer, "orders-uid", 1, "orders-1", "fixture")
	_, first, err := producer.QueueExport(ctx, recordFrom(service), []string{"consumer"})
	if err != nil {
		t.Fatal(err)
	}
	service.Generation = 2
	service.Ports[0].TargetPort = 19091
	service, err = producer.PutService(ctx, service)
	if err != nil {
		t.Fatal(err)
	}
	_, second, err := producer.QueueExport(ctx, recordFrom(service), []string{"consumer"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := consumer.Receive(ctx, "producer", second)
	if !errors.Is(err, store.ErrSequenceGap) {
		t.Fatalf("expected sequence gap, got result=%+v err=%v", result, err)
	}
	if result.BlockedAt != 1 || result.AckSequence != 0 {
		t.Fatalf("wrong gap result: %+v", result)
	}
	if _, err := consumer.Receive(ctx, "producer", append(first, second...)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", 1); err != nil {
		t.Fatal(err)
	}
	_, _, ack, err := consumer.PeerWatermarks(ctx, "producer")
	if err != nil || ack != 1 {
		t.Fatalf("ack after first apply: ack=%d err=%v", ack, err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", 2); err != nil {
		t.Fatal(err)
	}
	imported, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	if imported.Ports[0].TargetPort != 19091 {
		t.Fatalf("late old contract overwrote new contract: %+v", imported.Ports)
	}
}

func TestSharedEndpointSurvivesOneSourceWithdrawal(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	for _, source := range []string{"east", "west"} {
		_, _ = consumer.PutPeer(ctx, store.Cluster{ID: source, BaseURL: "http://" + source + ":8080", Priority: 100})
		record := store.ExportRecord{ID: source + ":catalog:1", SourceCluster: source, ServiceUID: "catalog-" + source,
			Namespace: "default", Name: "catalog", Epoch: 1, Generation: 1, Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
			Endpoints: []store.Endpoint{{UID: "shared-endpoint", ServiceUID: "catalog-" + source, Host: "fixture", InstanceGeneration: 1}}}
		record.Digest, _ = record.CalculateDigest()
		if _, err := consumer.Receive(ctx, source, []store.Envelope{{PeerID: "consumer", Sequence: 1, Record: record}}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := consumer.ApplyInbox(ctx, source, 1); err != nil {
			t.Fatal(err)
		}
	}
	imported, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.Endpoints) != 1 || len(imported.Endpoints[0].Sources) != 2 {
		t.Fatalf("shared endpoint was not coalesced: %+v", imported)
	}
	withdraw := store.ExportRecord{ID: "east:catalog:2", SourceCluster: "east", ServiceUID: "catalog-east", Namespace: "default", Name: "catalog",
		Epoch: 2, Generation: 1, Withdrawn: true, Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}}}
	withdraw.Digest, _ = withdraw.CalculateDigest()
	if _, err := consumer.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 2, Record: withdraw}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "east", 2); err != nil {
		t.Fatal(err)
	}
	imported, err = consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.Endpoints) != 1 || len(imported.Endpoints[0].Sources) != 1 || imported.Endpoints[0].Sources[0] != "west" {
		t.Fatalf("withdrawal deleted another source reference: %+v", imported.Endpoints)
	}
}

func TestProbeIdentityPreventsAddressReuseLeak(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	oldKey := store.ProbeKey{SourceCluster: "east", ServiceUID: "catalog", ExportEpoch: 1, EndpointUID: "ep-1", InstanceGeneration: 1, PortName: "http"}
	newKey := oldKey
	newKey.ExportEpoch = 2
	newKey.InstanceGeneration = 2
	now := time.Now().UTC()
	if err := database.SaveProbe(ctx, store.ProbeResult{Key: oldKey, Healthy: true, CheckedAt: now, LeaseUntil: now.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Probe(ctx, newKey); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("new incarnation reused old health: %v", err)
	}
}

func TestLegacyV1MigrationPreservesSourcesAndReceipts(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "legacy.db")
	records := []store.LegacyImport{
		{SourceCluster: "east", Namespace: "default", Name: "catalog", ServiceUID: "catalog-east", EndpointUID: "catalog-1", EndpointHost: "127.0.0.1", EndpointPort: 18081, ServicePort: 80},
		{SourceCluster: "west", Namespace: "default", Name: "catalog", ServiceUID: "catalog-west", EndpointUID: "catalog-2", EndpointHost: "127.0.0.1", EndpointPort: 18081, ServicePort: 80},
	}
	if err := store.CreateLegacyV1(ctx, path, "consumer", records); err != nil {
		t.Fatal(err)
	}
	database, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	version, _ := database.SchemaVersion(ctx)
	if version != store.CurrentSchemaVersionForTest {
		t.Fatalf("legacy schema did not migrate to the current version: %d", version)
	}
	imported, err := database.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.Sources) != 2 || len(imported.Endpoints) != 2 {
		t.Fatalf("legacy import lost ownership: %+v", imported)
	}
	receipts, err := database.Receipts(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(receipts) != 2 || receipts[0].Kind != "legacy_migrated" {
		t.Fatalf("missing migration receipts: %+v", receipts)
	}
}

func TestClusterIdentityCannotOpenAnotherClustersDatabase(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	database, err := store.Open(ctx, path, "cluster-a")
	if err != nil {
		t.Fatal(err)
	}
	database.Close()
	if _, err := store.Open(ctx, path, "cluster-b"); err == nil {
		t.Fatal("opened database with wrong cluster identity")
	}
}

func openStore(t *testing.T, cluster string) *store.Store {
	t.Helper()
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), cluster+".db"), cluster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	return database
}
func putCatalog(t *testing.T, database *store.Store, uid string, generation int64, endpointUID, host string) store.Service {
	t.Helper()
	service := store.Service{UID: uid, ClusterID: database.ClusterID(), Namespace: "default", Name: "orders", Generation: generation,
		Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}}, Endpoints: []store.Endpoint{{UID: endpointUID, ServiceUID: uid, Host: host, InstanceGeneration: generation}}}
	value, err := database.PutService(context.Background(), service)
	if err != nil {
		t.Fatal(err)
	}
	return value
}
func recordFrom(service store.Service) store.ExportRecord {
	return store.ExportRecord{SourceCluster: service.ClusterID, ServiceUID: service.UID, Namespace: service.Namespace, Name: service.Name, Generation: service.Generation, Ports: service.Ports, Endpoints: service.Endpoints}
}
