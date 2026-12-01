package exchange

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"servicefederator/internal/store"
)

type Client struct {
	store *store.Store
	http  *http.Client
}

func NewClient(database *store.Store, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &Client{store: database, http: &http.Client{Timeout: timeout}}
}

type Batch struct {
	SourceCluster string           `json:"source_cluster"`
	Envelopes     []store.Envelope `json:"envelopes"`
}

func (c *Client) SyncPeer(ctx context.Context, peerID string, limit int) (store.ReceiveResult, error) {
	peer, err := c.store.Peer(ctx, peerID)
	if err != nil {
		return store.ReceiveResult{}, err
	}
	envelopes, err := c.store.PendingOutbox(ctx, peerID, limit)
	if err != nil {
		return store.ReceiveResult{}, err
	}
	if len(envelopes) == 0 {
		return store.ReceiveResult{SourceCluster: c.store.ClusterID()}, nil
	}
	batch := Batch{SourceCluster: c.store.ClusterID(), Envelopes: envelopes}
	payload, err := json.Marshal(batch)
	if err != nil {
		return store.ReceiveResult{}, fmt.Errorf("marshal exchange batch: %w", err)
	}
	url := strings.TrimRight(peer.BaseURL, "/") + "/v1/exchange/receive"
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return store.ReceiveResult{}, fmt.Errorf("create exchange request: %w", err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-ServiceFederator-Source", c.store.ClusterID())
	response, err := c.http.Do(request)
	sequences := make([]int64, 0, len(envelopes))
	for _, envelope := range envelopes {
		sequences = append(sequences, envelope.Sequence)
	}
	if err != nil {
		_ = c.store.RecordSyncAttempt(ctx, peerID, sequences, err)
		return store.ReceiveResult{}, fmt.Errorf("sync peer %q: %w", peerID, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return store.ReceiveResult{}, fmt.Errorf("read exchange response: %w", err)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		err = fmt.Errorf("peer returned %s: %s", response.Status, strings.TrimSpace(string(body)))
		_ = c.store.RecordSyncAttempt(ctx, peerID, sequences, err)
		return store.ReceiveResult{}, err
	}
	var result store.ReceiveResult
	if err := json.Unmarshal(body, &result); err != nil {
		return store.ReceiveResult{}, fmt.Errorf("decode exchange response: %w", err)
	}
	if err := c.store.RecordSyncAttempt(ctx, peerID, sequences, nil); err != nil {
		return result, err
	}
	if result.AckSequence > 0 {
		if err := c.store.AcknowledgeOutbox(ctx, peerID, result.AckSequence); err != nil {
			return result, err
		}
	}
	return result, nil
}

type Receiver struct{ store *store.Store }

func NewReceiver(database *store.Store) *Receiver { return &Receiver{store: database} }
func (r *Receiver) Receive(ctx context.Context, batch Batch) (store.ReceiveResult, error) {
	return r.store.Receive(ctx, batch.SourceCluster, batch.Envelopes)
}
