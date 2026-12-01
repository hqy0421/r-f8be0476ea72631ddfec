package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"servicefederator/internal/audit"
	"servicefederator/internal/discovery"
	"servicefederator/internal/exchange"
	"servicefederator/internal/exporter"
	"servicefederator/internal/probe"
	"servicefederator/internal/projection"
	"servicefederator/internal/reconcile"
	"servicefederator/internal/store"
)

type App struct {
	Store      *store.Store
	Discovery  *discovery.Catalog
	Exporter   *exporter.Exporter
	Exchange   *exchange.Client
	Receiver   *exchange.Receiver
	Reconcile  *reconcile.Controller
	Projection *projection.Reader
	Probe      *probe.Prober
	Audit      *audit.Auditor
	Logger     *slog.Logger
	Faults     *Faults
}

type Config struct {
	Store           *store.Store
	Logger          *slog.Logger
	ExchangeTimeout time.Duration
	ProbeTimeout    time.Duration
	ProbeLease      time.Duration
	Faults          *Faults
}

func New(config Config) *App {
	logger := config.Logger
	if logger == nil {
		logger = slog.Default()
	}
	faults := config.Faults
	if faults == nil {
		faults = NewFaults()
	}
	catalog := discovery.New(config.Store)
	return &App{Store: config.Store, Discovery: catalog, Exporter: exporter.New(config.Store, catalog),
		Exchange: exchange.NewClient(config.Store, config.ExchangeTimeout), Receiver: exchange.NewReceiver(config.Store),
		Reconcile: reconcile.New(config.Store), Projection: projection.New(config.Store),
		Probe: probe.New(config.Store, config.ProbeTimeout, config.ProbeLease), Audit: audit.New(config.Store), Logger: logger, Faults: faults}
}

func (a *App) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", a.health)
	mux.HandleFunc("GET /v1/state", a.state)
	mux.HandleFunc("GET /v1/peers", a.listPeers)
	mux.HandleFunc("PUT /v1/peers/{id}", a.putPeer)
	mux.HandleFunc("GET /v1/services", a.listServices)
	mux.HandleFunc("POST /v1/services", a.putService)
	mux.HandleFunc("GET /v1/services/{uid}", a.getService)
	mux.HandleFunc("PUT /v1/services/{uid}/endpoints", a.replaceEndpoints)
	mux.HandleFunc("POST /v1/exports/{uid}", a.publish)
	mux.HandleFunc("DELETE /v1/exports/{uid}", a.withdraw)
	mux.HandleFunc("GET /v1/outbox/{peer}", a.outbox)
	mux.HandleFunc("POST /v1/exchange/receive", a.receive)
	mux.HandleFunc("POST /v1/exchange/sync/{peer}", a.sync)
	mux.HandleFunc("POST /v1/reconcile", a.runReconcile)
	mux.HandleFunc("POST /v1/inbox/compact", a.compactAllInboxes)
	mux.HandleFunc("POST /v1/inbox/compact/{source}", a.compactInbox)
	mux.HandleFunc("GET /v1/inbox/compactions/{source}", a.listCompactions)
	mux.HandleFunc("GET /v1/imports", a.listImports)
	mux.HandleFunc("GET /v1/imports/{namespace}/{name}", a.getImport)
	mux.HandleFunc("POST /v1/imports/{namespace}/{name}/probe", a.probeImport)
	mux.HandleFunc("GET /v1/receipts", a.receipts)
	mux.HandleFunc("GET /v1/audit", a.audit)
	mux.HandleFunc("GET /v1/faults", a.getFaults)
	mux.HandleFunc("PUT /v1/faults", a.putFaults)
	return a.middleware(mux)
}

func (a *App) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-ServiceFederator-Cluster", a.Store.ClusterID())
		next.ServeHTTP(w, r)
		a.Logger.Info("request", "method", r.Method, "path", r.URL.Path, "duration_ms", time.Since(started).Milliseconds())
	})
}

func (a *App) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "cluster_id": a.Store.ClusterID()})
}
func (a *App) state(w http.ResponseWriter, r *http.Request) {
	value, err := a.Store.Summary(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) listPeers(w http.ResponseWriter, r *http.Request) {
	value, err := a.Store.ListPeers(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) putPeer(w http.ResponseWriter, r *http.Request) {
	var value store.Cluster
	if err := decodeJSON(r, &value); err != nil {
		writeError(w, err)
		return
	}
	value.ID = r.PathValue("id")
	value, err := a.Store.PutPeer(r.Context(), value)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) listServices(w http.ResponseWriter, r *http.Request) {
	value, err := a.Discovery.List(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) putService(w http.ResponseWriter, r *http.Request) {
	var request discovery.RegisterRequest
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, err)
		return
	}
	value, err := a.Discovery.Register(r.Context(), request)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, value)
}
func (a *App) getService(w http.ResponseWriter, r *http.Request) {
	value, err := a.Discovery.Get(r.Context(), r.PathValue("uid"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) replaceEndpoints(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Generation int64            `json:"generation"`
		Endpoints  []store.Endpoint `json:"endpoints"`
	}
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, err)
		return
	}
	value, err := a.Discovery.ReplaceEndpoints(r.Context(), r.PathValue("uid"), request.Generation, request.Endpoints)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) publish(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Peers []string `json:"peers"`
	}
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, err)
		return
	}
	record, envelopes, err := a.Exporter.Publish(r.Context(), exporter.PublishRequest{ServiceUID: r.PathValue("uid"), Peers: request.Peers})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"record": record, "envelopes": envelopes})
}
func (a *App) withdraw(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Peers []string `json:"peers"`
	}
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, err)
		return
	}
	record, envelopes, err := a.Exporter.Withdraw(r.Context(), exporter.WithdrawRequest{ServiceUID: r.PathValue("uid"), Peers: request.Peers})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"record": record, "envelopes": envelopes})
}
func (a *App) outbox(w http.ResponseWriter, r *http.Request) {
	value, err := a.Store.PendingOutbox(r.Context(), r.PathValue("peer"), intQuery(r, "limit", 100))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) receive(w http.ResponseWriter, r *http.Request) {
	var batch exchange.Batch
	if err := decodeJSON(r, &batch); err != nil {
		writeError(w, err)
		return
	}
	if a.Faults.Enabled("reject-receive") {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "injected receive rejection"})
		return
	}
	result, err := a.Receiver.Receive(r.Context(), batch)
	if err != nil {
		writeError(w, err)
		return
	}
	if !a.Faults.Enabled("hold-reconcile") && !a.Faults.Enabled("projection-failure") {
		_, _ = a.Reconcile.Run(r.Context(), len(batch.Envelopes))
	}
	_, _, ack, ackErr := a.Store.PeerWatermarks(r.Context(), batch.SourceCluster)
	if ackErr == nil {
		result.AckSequence = ack
	}
	writeJSON(w, http.StatusOK, result)
}
func (a *App) sync(w http.ResponseWriter, r *http.Request) {
	if a.Faults.Enabled("partition-outbound") {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "injected outbound partition"})
		return
	}
	value, err := a.Exchange.SyncPeer(r.Context(), r.PathValue("peer"), intQuery(r, "limit", 100))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) runReconcile(w http.ResponseWriter, r *http.Request) {
	if a.Faults.Enabled("projection-failure") {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "injected projection failure before transaction"})
		return
	}
	value, err := a.Reconcile.Run(r.Context(), intQuery(r, "limit", 100))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) compactInbox(w http.ResponseWriter, r *http.Request) {
	result, err := a.Store.CompactInbox(r.Context(), r.PathValue("source"), int64(intQuery(r, "retain", 0)))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
func (a *App) compactAllInboxes(w http.ResponseWriter, r *http.Request) {
	results, err := a.Store.CompactAllInboxes(r.Context(), int64(intQuery(r, "retain", 0)))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"compactions": results})
}
func (a *App) listCompactions(w http.ResponseWriter, r *http.Request) {
	runs, err := a.Store.CompactionRuns(r.Context(), r.PathValue("source"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"compactions": runs})
}
func (a *App) listImports(w http.ResponseWriter, r *http.Request) {
	value, err := a.Projection.List(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) getImport(w http.ResponseWriter, r *http.Request) {
	value, err := a.Projection.Get(r.Context(), r.PathValue("namespace"), r.PathValue("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) probeImport(w http.ResponseWriter, r *http.Request) {
	if a.Faults.Enabled("probe-timeout") {
		ctx, cancel := context.WithTimeout(r.Context(), time.Millisecond)
		defer cancel()
		<-ctx.Done()
		writeError(w, ctx.Err())
		return
	}
	value, err := a.Probe.ProbeImport(r.Context(), store.ServiceKey{Namespace: r.PathValue("namespace"), Name: r.PathValue("name")})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) receipts(w http.ResponseWriter, r *http.Request) {
	value, err := a.Projection.Receipts(r.Context(), intQuery(r, "limit", 100))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) audit(w http.ResponseWriter, r *http.Request) {
	value, err := a.Audit.Run(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}
func (a *App) getFaults(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, a.Faults.Snapshot())
}
func (a *App) putFaults(w http.ResponseWriter, r *http.Request) {
	var value map[string]bool
	if err := decodeJSON(r, &value); err != nil {
		writeError(w, err)
		return
	}
	a.Faults.Replace(value)
	writeJSON(w, http.StatusOK, a.Faults.Snapshot())
}

func decodeJSON(r *http.Request, target any) error {
	decoder := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("invalid json body: %w", err)
	}
	return nil
}
func intQuery(r *http.Request, name string, fallback int) int {
	value := r.URL.Query().Get(name)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func writeError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	if errors.Is(err, store.ErrNotFound) {
		status = http.StatusNotFound
	} else if errors.Is(err, store.ErrStaleGeneration) || errors.Is(err, store.ErrSequenceGap) || errors.Is(err, store.ErrDigestMismatch) {
		status = http.StatusConflict
	} else if strings.Contains(err.Error(), "required") || strings.Contains(err.Error(), "invalid") || strings.Contains(err.Error(), "unsupported") {
		status = http.StatusBadRequest
	}
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
