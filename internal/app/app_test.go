package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"servicefederator/internal/app"
	"servicefederator/internal/store"
)

func TestTwoProcessPublishSyncProjectAndWithdraw(t *testing.T) {
	ctx := context.Background()
	producerStore := openStore(t, "producer")
	consumerStore := openStore(t, "consumer")
	producer := app.New(app.Config{Store: producerStore})
	consumer := app.New(app.Config{Store: consumerStore})
	consumerServer := httptest.NewServer(consumer.Handler())
	defer consumerServer.Close()
	putJSON(t, producer.Handler(), "/v1/peers/consumer", map[string]any{"base_url": consumerServer.URL, "priority": 100}, http.StatusOK)
	service := map[string]any{"uid": "catalog-uid", "namespace": "default", "name": "catalog", "generation": 1,
		"ports":     []map[string]any{{"name": "http", "protocol": "http", "port": 80, "target_port": 18081}},
		"endpoints": []map[string]any{{"uid": "catalog-1", "host": "127.0.0.1", "instance_generation": 1}}}
	postJSON(t, producer.Handler(), "/v1/services", service, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exports/catalog-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	response := getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusOK)
	var imported store.Import
	if err := json.Unmarshal(response, &imported); err != nil {
		t.Fatal(err)
	}
	if len(imported.Endpoints) != 1 || imported.Endpoints[0].UID != "catalog-1" {
		t.Fatalf("missing projected endpoint: %+v", imported)
	}
	deleteJSON(t, producer.Handler(), "/v1/exports/catalog-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusNotFound)
	receipts := getJSON(t, consumer.Handler(), "/v1/receipts", http.StatusOK)
	var values []store.Receipt
	if err := json.Unmarshal(receipts, &values); err != nil {
		t.Fatal(err)
	}
	if len(values) < 2 || values[0].Kind != "withdrawn" {
		t.Fatalf("withdrawal receipt missing: %+v", values)
	}
	_, outboundAck, _, err := producerStore.PeerWatermarks(ctx, "consumer")
	if err != nil || outboundAck != 2 {
		t.Fatalf("producer ack=%d err=%v", outboundAck, err)
	}
}

func TestProjectionFailureDoesNotAcknowledgeMessage(t *testing.T) {
	producerStore := openStore(t, "producer")
	consumerStore := openStore(t, "consumer")
	producer := app.New(app.Config{Store: producerStore})
	faults := app.NewFaults()
	faults.Replace(map[string]bool{"projection-failure": true})
	consumer := app.New(app.Config{Store: consumerStore, Faults: faults})
	consumerServer := httptest.NewServer(consumer.Handler())
	defer consumerServer.Close()
	putJSON(t, producer.Handler(), "/v1/peers/consumer", map[string]any{"base_url": consumerServer.URL}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/services", map[string]any{"uid": "api-uid", "namespace": "default", "name": "api", "generation": 1,
		"ports":     []map[string]any{{"name": "http", "protocol": "http", "port": 80, "target_port": 18081}},
		"endpoints": []map[string]any{{"uid": "api-1", "host": "127.0.0.1", "instance_generation": 1}}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exports/api-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	pending, err := producerStore.PendingOutbox(context.Background(), "consumer", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 {
		t.Fatalf("receive-only message was incorrectly acknowledged: %d", len(pending))
	}
	faults.Replace(map[string]bool{})
	postJSON(t, consumer.Handler(), "/v1/reconcile", map[string]any{}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	pending, err = producerStore.PendingOutbox(context.Background(), "consumer", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("reconciled message did not acknowledge: %d", len(pending))
	}
}

func openStore(t *testing.T, cluster string) *store.Store {
	t.Helper()
	value, err := store.Open(context.Background(), filepath.Join(t.TempDir(), cluster+".db"), cluster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { value.Close() })
	return value
}
func putJSON(t *testing.T, handler http.Handler, path string, value any, status int) []byte {
	return requestJSON(t, handler, http.MethodPut, path, value, status)
}
func postJSON(t *testing.T, handler http.Handler, path string, value any, status int) []byte {
	return requestJSON(t, handler, http.MethodPost, path, value, status)
}
func deleteJSON(t *testing.T, handler http.Handler, path string, value any, status int) []byte {
	return requestJSON(t, handler, http.MethodDelete, path, value, status)
}
func getJSON(t *testing.T, handler http.Handler, path string, status int) []byte {
	return requestJSON(t, handler, http.MethodGet, path, nil, status)
}
func requestJSON(t *testing.T, handler http.Handler, method, path string, value any, status int) []byte {
	t.Helper()
	var body bytes.Buffer
	if value != nil {
		if err := json.NewEncoder(&body).Encode(value); err != nil {
			t.Fatal(err)
		}
	}
	request := httptest.NewRequest(method, path, &body)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != status {
		t.Fatalf("%s %s: status=%d want=%d body=%s", method, path, recorder.Code, status, recorder.Body.String())
	}
	return recorder.Body.Bytes()
}
