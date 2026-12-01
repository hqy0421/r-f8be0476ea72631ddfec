package probe

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"servicefederator/internal/store"
)

type Prober struct {
	store *store.Store
	http  *http.Client
	lease time.Duration
}

func New(database *store.Store, timeout, lease time.Duration) *Prober {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	if lease <= 0 {
		lease = 15 * time.Second
	}
	return &Prober{store: database, http: &http.Client{Timeout: timeout}, lease: lease}
}

func (p *Prober) ProbeImport(ctx context.Context, key store.ServiceKey) ([]store.ProbeResult, error) {
	targets, err := p.store.ProbeTargets(ctx, key)
	if err != nil {
		return nil, err
	}
	results := make([]store.ProbeResult, 0, len(targets))
	for _, target := range targets {
		result := p.run(ctx, target.ProbeKey, target.Host, target.Port)
		if err := p.store.SaveProbe(ctx, result); err != nil {
			return results, err
		}
		results = append(results, result)
	}
	return results, nil
}

func (p *Prober) run(ctx context.Context, key store.ProbeKey, host string, port store.PortContract) store.ProbeResult {
	started := time.Now().UTC()
	result := store.ProbeResult{Key: key, CheckedAt: started, LeaseUntil: started.Add(p.lease)}
	if port.Protocol != store.ProtocolHTTP {
		result.Error = "only HTTP contracts have an active probe"
		result.FailureCount = 1
		return result
	}
	target := &url.URL{Scheme: "http", Host: joinHostPort(host, port.TargetPort), Path: "/healthz"}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		result.Error = err.Error()
		result.FailureCount = 1
		return result
	}
	response, err := p.http.Do(request)
	result.LatencyMS = time.Since(started).Milliseconds()
	if err != nil {
		result.Error = err.Error()
		result.FailureCount = 1
		return result
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	result.StatusCode = response.StatusCode
	result.Healthy = response.StatusCode >= 200 && response.StatusCode < 300
	if !result.Healthy {
		result.Error = fmt.Sprintf("health endpoint returned %s", response.Status)
		result.FailureCount = 1
	}
	return result
}

func joinHostPort(host string, port int) string {
	host = strings.TrimSpace(host)
	if _, _, err := net.SplitHostPort(host); err == nil {
		return host
	}
	return net.JoinHostPort(strings.Trim(host, "[]"), strconv.Itoa(port))
}
