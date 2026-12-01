package projection

import (
	"context"

	"servicefederator/internal/store"
)

type Reader struct{ store *store.Store }

func New(database *store.Store) *Reader { return &Reader{store: database} }
func (r *Reader) Get(ctx context.Context, namespace, name string) (store.Import, error) {
	return r.store.Import(ctx, store.ServiceKey{Namespace: namespace, Name: name})
}
func (r *Reader) List(ctx context.Context) ([]store.Import, error) { return r.store.ListImports(ctx) }
func (r *Reader) Receipts(ctx context.Context, limit int) ([]store.Receipt, error) {
	return r.store.Receipts(ctx, limit)
}
