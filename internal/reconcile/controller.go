package reconcile

import (
	"context"
	"fmt"

	"servicefederator/internal/store"
)

type Controller struct{ store *store.Store }

func New(database *store.Store) *Controller { return &Controller{store: database} }

type Result struct {
	Applied   int              `json:"applied"`
	Blocked   int              `json:"blocked"`
	Decisions []store.Decision `json:"decisions"`
	Receipts  []store.Receipt  `json:"receipts"`
}

func (c *Controller) Run(ctx context.Context, limit int) (Result, error) {
	pending, err := c.store.PendingInbox(ctx, limit)
	if err != nil {
		return Result{}, err
	}
	var result Result
	for _, envelope := range pending {
		decision, receipt, err := c.store.ApplyInbox(ctx, envelope.PeerID, envelope.Sequence)
		if err != nil {
			result.Blocked++
			return result, fmt.Errorf("apply %s sequence %d: %w", envelope.PeerID, envelope.Sequence, err)
		}
		result.Applied++
		result.Decisions = append(result.Decisions, decision)
		if receipt != nil {
			result.Receipts = append(result.Receipts, *receipt)
		}
	}
	return result, nil
}
