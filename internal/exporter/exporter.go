package exporter

import (
	"context"
	"fmt"

	"servicefederator/internal/discovery"
	"servicefederator/internal/store"
)

type Exporter struct {
	store   *store.Store
	catalog *discovery.Catalog
}

func New(database *store.Store, catalog *discovery.Catalog) *Exporter {
	return &Exporter{store: database, catalog: catalog}
}

type PublishRequest struct {
	ServiceUID string   `json:"service_uid"`
	Peers      []string `json:"peers"`
}

type WithdrawRequest struct {
	ServiceUID string   `json:"service_uid"`
	Peers      []string `json:"peers"`
}

func (e *Exporter) Publish(ctx context.Context, request PublishRequest) (store.ExportRecord, []store.Envelope, error) {
	service, err := e.catalog.Get(ctx, request.ServiceUID)
	if err != nil {
		return store.ExportRecord{}, nil, err
	}
	record := store.ExportRecord{SourceCluster: service.ClusterID, ServiceUID: service.UID, Namespace: service.Namespace,
		Name: service.Name, Generation: service.Generation, Ports: service.Ports, Endpoints: service.Endpoints}
	return e.store.QueueExport(ctx, record, request.Peers)
}

func (e *Exporter) Withdraw(ctx context.Context, request WithdrawRequest) (store.ExportRecord, []store.Envelope, error) {
	service, err := e.catalog.Get(ctx, request.ServiceUID)
	if err != nil {
		return store.ExportRecord{}, nil, err
	}
	last, err := e.store.LastExport(ctx, request.ServiceUID)
	if err != nil && err != store.ErrNotFound {
		return store.ExportRecord{}, nil, err
	}
	if err == nil && last.Withdrawn {
		return store.ExportRecord{}, nil, fmt.Errorf("service export is already withdrawn at epoch %d", last.Epoch)
	}
	record := store.ExportRecord{SourceCluster: service.ClusterID, ServiceUID: service.UID, Namespace: service.Namespace,
		Name: service.Name, Generation: service.Generation, Withdrawn: true, Ports: service.Ports}
	return e.store.QueueExport(ctx, record, request.Peers)
}
