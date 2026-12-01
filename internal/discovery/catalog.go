package discovery

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"servicefederator/internal/store"
)

type Catalog struct {
	store *store.Store
	mu    sync.Mutex
}

func New(database *store.Store) *Catalog { return &Catalog{store: database} }

type RegisterRequest struct {
	UID        string               `json:"uid"`
	Namespace  string               `json:"namespace"`
	Name       string               `json:"name"`
	Generation int64                `json:"generation"`
	Ports      []store.PortContract `json:"ports"`
	Endpoints  []store.Endpoint     `json:"endpoints"`
}

func (c *Catalog) Register(ctx context.Context, request RegisterRequest) (store.Service, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	service := store.Service{
		UID: request.UID, ClusterID: c.store.ClusterID(), Namespace: request.Namespace, Name: request.Name,
		Generation: request.Generation, Ports: request.Ports, Endpoints: request.Endpoints,
	}
	if service.Generation == 0 {
		service.Generation = 1
	}
	for i := range service.Endpoints {
		if service.Endpoints[i].ServiceUID == "" {
			service.Endpoints[i].ServiceUID = service.UID
		}
		if service.Endpoints[i].InstanceGeneration == 0 {
			service.Endpoints[i].InstanceGeneration = service.Generation
		}
	}
	return c.store.PutService(ctx, service)
}

func (c *Catalog) ReplaceEndpoints(ctx context.Context, serviceUID string, generation int64, endpoints []store.Endpoint) (store.Service, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	service, err := c.store.Service(ctx, serviceUID)
	if err != nil {
		return store.Service{}, err
	}
	if generation < service.Generation {
		return store.Service{}, store.ErrStaleGeneration
	}
	service.Generation = generation
	service.Endpoints = endpoints
	for index := range service.Endpoints {
		service.Endpoints[index].ServiceUID = service.UID
		if service.Endpoints[index].InstanceGeneration == 0 {
			service.Endpoints[index].InstanceGeneration = generation
		}
	}
	return c.store.PutService(ctx, service)
}

func (c *Catalog) Get(ctx context.Context, uid string) (store.Service, error) {
	return c.store.Service(ctx, uid)
}
func (c *Catalog) List(ctx context.Context) ([]store.Service, error) {
	return c.store.ListServices(ctx)
}

func (c *Catalog) Snapshot(ctx context.Context, uid string) (store.Service, string, error) {
	service, err := c.store.Service(ctx, uid)
	if err != nil {
		return store.Service{}, "", err
	}
	sort.Slice(service.Ports, func(i, j int) bool { return service.Ports[i].Name < service.Ports[j].Name })
	sort.Slice(service.Endpoints, func(i, j int) bool { return service.Endpoints[i].UID < service.Endpoints[j].UID })
	record := store.ExportRecord{ID: "snapshot", SourceCluster: service.ClusterID, ServiceUID: service.UID,
		Namespace: service.Namespace, Name: service.Name, Epoch: 1, Generation: service.Generation,
		Ports: service.Ports, Endpoints: service.Endpoints}
	digest, err := record.CalculateDigest()
	if err != nil {
		return store.Service{}, "", fmt.Errorf("digest discovery snapshot: %w", err)
	}
	return service, digest, nil
}
