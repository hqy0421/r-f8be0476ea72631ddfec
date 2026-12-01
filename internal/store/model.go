package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sort"
	"strings"
	"time"
)

const (
	ProtocolHTTP = "http"
	ProtocolTCP  = "tcp"
)

var (
	ErrNotFound        = errors.New("not found")
	ErrStaleGeneration = errors.New("stale generation")
	ErrSequenceGap     = errors.New("sequence gap")
	ErrDigestMismatch  = errors.New("digest mismatch")
	ErrClosed          = errors.New("store closed")
)

type Cluster struct {
	ID        string    `json:"id"`
	BaseURL   string    `json:"base_url"`
	Priority  int       `json:"priority"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (c Cluster) Validate() error {
	if err := validateID("cluster id", c.ID); err != nil {
		return err
	}
	if c.BaseURL == "" {
		return nil
	}
	if !strings.HasPrefix(c.BaseURL, "http://") && !strings.HasPrefix(c.BaseURL, "https://") {
		return fmt.Errorf("cluster base_url must use http or https")
	}
	return nil
}

type PortContract struct {
	Name       string `json:"name"`
	Protocol   string `json:"protocol"`
	Port       int    `json:"port"`
	TargetPort int    `json:"target_port"`
}

func (p PortContract) Validate() error {
	if err := validateID("port name", p.Name); err != nil {
		return err
	}
	if p.Protocol == "" {
		p.Protocol = ProtocolHTTP
	}
	if p.Protocol != ProtocolHTTP && p.Protocol != ProtocolTCP {
		return fmt.Errorf("unsupported protocol %q", p.Protocol)
	}
	if p.Port < 1 || p.Port > 65535 || p.TargetPort < 1 || p.TargetPort > 65535 {
		return fmt.Errorf("port and target_port must be between 1 and 65535")
	}
	return nil
}

type Endpoint struct {
	UID                string `json:"uid"`
	ServiceUID         string `json:"service_uid"`
	Host               string `json:"host"`
	InstanceGeneration int64  `json:"instance_generation"`
	Zone               string `json:"zone,omitempty"`
}

func (e Endpoint) Validate() error {
	if err := validateID("endpoint uid", e.UID); err != nil {
		return err
	}
	if e.ServiceUID == "" {
		return fmt.Errorf("service_uid is required")
	}
	if e.InstanceGeneration < 1 {
		return fmt.Errorf("instance_generation must be positive")
	}
	host := e.Host
	if strings.Contains(host, ":") {
		if parsed, _, err := net.SplitHostPort(host); err == nil {
			host = parsed
		}
	}
	if net.ParseIP(host) == nil && !validDNSName(host) {
		return fmt.Errorf("invalid endpoint host %q", e.Host)
	}
	return nil
}

type Service struct {
	UID        string         `json:"uid"`
	ClusterID  string         `json:"cluster_id"`
	Namespace  string         `json:"namespace"`
	Name       string         `json:"name"`
	Generation int64          `json:"generation"`
	Revision   int64          `json:"revision"`
	Ports      []PortContract `json:"ports"`
	Endpoints  []Endpoint     `json:"endpoints"`
	CreatedAt  time.Time      `json:"created_at"`
	UpdatedAt  time.Time      `json:"updated_at"`
}

func (s Service) Key() ServiceKey {
	return ServiceKey{Namespace: s.Namespace, Name: s.Name}
}

func (s Service) Validate() error {
	if err := validateID("service uid", s.UID); err != nil {
		return err
	}
	if err := validateID("cluster id", s.ClusterID); err != nil {
		return err
	}
	if err := validateID("namespace", s.Namespace); err != nil {
		return err
	}
	if err := validateID("service name", s.Name); err != nil {
		return err
	}
	if s.Generation < 1 {
		return fmt.Errorf("generation must be positive")
	}
	if len(s.Ports) == 0 {
		return fmt.Errorf("at least one port contract is required")
	}
	seenPorts := make(map[string]struct{}, len(s.Ports))
	for _, port := range s.Ports {
		if err := port.Validate(); err != nil {
			return fmt.Errorf("port %q: %w", port.Name, err)
		}
		if _, ok := seenPorts[port.Name]; ok {
			return fmt.Errorf("duplicate port name %q", port.Name)
		}
		seenPorts[port.Name] = struct{}{}
	}
	seenEndpoints := make(map[string]struct{}, len(s.Endpoints))
	for _, endpoint := range s.Endpoints {
		if endpoint.ServiceUID != s.UID {
			return fmt.Errorf("endpoint %q belongs to service %q", endpoint.UID, endpoint.ServiceUID)
		}
		if err := endpoint.Validate(); err != nil {
			return fmt.Errorf("endpoint %q: %w", endpoint.UID, err)
		}
		if _, ok := seenEndpoints[endpoint.UID]; ok {
			return fmt.Errorf("duplicate endpoint uid %q", endpoint.UID)
		}
		seenEndpoints[endpoint.UID] = struct{}{}
	}
	return nil
}

type ServiceKey struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

func (k ServiceKey) String() string { return k.Namespace + "/" + k.Name }

func (k ServiceKey) Validate() error {
	if err := validateID("namespace", k.Namespace); err != nil {
		return err
	}
	return validateID("service name", k.Name)
}

type ExportRecord struct {
	ID            string         `json:"id"`
	SourceCluster string         `json:"source_cluster"`
	ServiceUID    string         `json:"service_uid"`
	Namespace     string         `json:"namespace"`
	Name          string         `json:"name"`
	Epoch         int64          `json:"epoch"`
	Generation    int64          `json:"generation"`
	Withdrawn     bool           `json:"withdrawn"`
	Ports         []PortContract `json:"ports"`
	Endpoints     []Endpoint     `json:"endpoints"`
	Digest        string         `json:"digest"`
	CreatedAt     time.Time      `json:"created_at"`
}

func (r ExportRecord) Key() ServiceKey {
	return ServiceKey{Namespace: r.Namespace, Name: r.Name}
}

func (r ExportRecord) Validate() error {
	if err := validateID("export id", r.ID); err != nil {
		return err
	}
	if err := validateID("source cluster", r.SourceCluster); err != nil {
		return err
	}
	if err := validateID("service uid", r.ServiceUID); err != nil {
		return err
	}
	if err := r.Key().Validate(); err != nil {
		return err
	}
	if r.Epoch < 1 || r.Generation < 1 {
		return fmt.Errorf("epoch and generation must be positive")
	}
	if !r.Withdrawn && len(r.Ports) == 0 {
		return fmt.Errorf("active export needs a port contract")
	}
	for _, port := range r.Ports {
		if err := port.Validate(); err != nil {
			return err
		}
	}
	for _, endpoint := range r.Endpoints {
		if endpoint.ServiceUID != r.ServiceUID {
			return fmt.Errorf("endpoint %q belongs to %q", endpoint.UID, endpoint.ServiceUID)
		}
		if err := endpoint.Validate(); err != nil {
			return err
		}
	}
	calculated, err := r.CalculateDigest()
	if err != nil {
		return err
	}
	if r.Digest != "" && r.Digest != calculated {
		return ErrDigestMismatch
	}
	return nil
}

func (r ExportRecord) CalculateDigest() (string, error) {
	copyRecord := r
	copyRecord.Digest = ""
	copyRecord.CreatedAt = time.Time{}
	sort.Slice(copyRecord.Ports, func(i, j int) bool {
		if copyRecord.Ports[i].Name == copyRecord.Ports[j].Name {
			return copyRecord.Ports[i].Port < copyRecord.Ports[j].Port
		}
		return copyRecord.Ports[i].Name < copyRecord.Ports[j].Name
	})
	sort.Slice(copyRecord.Endpoints, func(i, j int) bool {
		return copyRecord.Endpoints[i].UID < copyRecord.Endpoints[j].UID
	})
	payload, err := json.Marshal(copyRecord)
	if err != nil {
		return "", fmt.Errorf("marshal digest payload: %w", err)
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

type Envelope struct {
	PeerID   string       `json:"peer_id"`
	Sequence int64        `json:"sequence"`
	Record   ExportRecord `json:"record"`
	QueuedAt time.Time    `json:"queued_at"`
}

type ReceiveResult struct {
	SourceCluster string `json:"source_cluster"`
	Accepted      int    `json:"accepted"`
	Duplicate     int    `json:"duplicate"`
	AckSequence   int64  `json:"ack_sequence"`
	BlockedAt     int64  `json:"blocked_at,omitempty"`
	Error         string `json:"error,omitempty"`
}

// CompactionRun is one immutable compaction record for a single source. It is
// written in the same transaction as the inbox deletions it describes.
type CompactionRun struct {
	ID            int64     `json:"id"`
	SourceCluster string    `json:"source_cluster"`
	FromSequence  int64     `json:"from_sequence"`
	ToSequence    int64     `json:"to_sequence"`
	AckBefore     int64     `json:"ack_before"`
	AckAfter      int64     `json:"ack_after"`
	RowsCompacted int64     `json:"rows_compacted"`
	TreeDigest    string    `json:"tree_digest"`
	CreatedAt     time.Time `json:"created_at"`
}

// CompactionResult reports what one safe compaction did. A zero-run compaction
// still returns the current watermark so callers can verify nothing moved.
type CompactionResult struct {
	SourceCluster  string         `json:"source_cluster"`
	AckBefore      int64          `json:"ack_before"`
	AckAfter       int64          `json:"ack_after"`
	CutoffSequence int64          `json:"cutoff_sequence"`
	RowsDeleted    int64          `json:"rows_deleted"`
	ArchiveTotal   int64          `json:"archive_total"`
	Ran            bool           `json:"ran"`
	Run            *CompactionRun `json:"run,omitempty"`
}

type SourceExport struct {
	Record           ExportRecord `json:"record"`
	ReceivedSequence int64        `json:"received_sequence"`
	Applied          bool         `json:"applied"`
	UpdatedAt        time.Time    `json:"updated_at"`
}

type Decision struct {
	Key             ServiceKey          `json:"key"`
	Revision        int64               `json:"revision"`
	ActiveSources   []string            `json:"active_sources"`
	RejectedSources map[string]string   `json:"rejected_sources"`
	Ports           []PortContract      `json:"ports"`
	Endpoints       []ProjectedEndpoint `json:"endpoints"`
	Reason          string              `json:"reason"`
	CreatedAt       time.Time           `json:"created_at"`
}

type ProjectedEndpoint struct {
	UID                string   `json:"uid"`
	Host               string   `json:"host"`
	InstanceGeneration int64    `json:"instance_generation"`
	Sources            []string `json:"sources"`
}

type Import struct {
	ID               string             `json:"id"`
	Key              ServiceKey         `json:"key"`
	DecisionRevision int64              `json:"decision_revision"`
	Ports            []PortContract     `json:"ports"`
	Endpoints        []ImportedEndpoint `json:"endpoints"`
	Sources          []string           `json:"sources"`
	CreatedAt        time.Time          `json:"created_at"`
	UpdatedAt        time.Time          `json:"updated_at"`
}

type ImportedEndpoint struct {
	UID                string       `json:"uid"`
	Host               string       `json:"host"`
	InstanceGeneration int64        `json:"instance_generation"`
	Sources            []string     `json:"sources"`
	Health             *ProbeResult `json:"health,omitempty"`
}

type ProbeKey struct {
	SourceCluster      string `json:"source_cluster"`
	ServiceUID         string `json:"service_uid"`
	ExportEpoch        int64  `json:"export_epoch"`
	EndpointUID        string `json:"endpoint_uid"`
	InstanceGeneration int64  `json:"instance_generation"`
	PortName           string `json:"port_name"`
}

func (k ProbeKey) String() string {
	return fmt.Sprintf("%s/%s/%d/%s/%d/%s", k.SourceCluster, k.ServiceUID, k.ExportEpoch, k.EndpointUID, k.InstanceGeneration, k.PortName)
}

type ProbeResult struct {
	Key          ProbeKey  `json:"key"`
	Healthy      bool      `json:"healthy"`
	StatusCode   int       `json:"status_code,omitempty"`
	LatencyMS    int64     `json:"latency_ms"`
	Error        string    `json:"error,omitempty"`
	CheckedAt    time.Time `json:"checked_at"`
	LeaseUntil   time.Time `json:"lease_until"`
	FailureCount int       `json:"failure_count"`
}

type Receipt struct {
	ID            int64      `json:"id"`
	Kind          string     `json:"kind"`
	SourceCluster string     `json:"source_cluster"`
	ServiceUID    string     `json:"service_uid"`
	Epoch         int64      `json:"epoch"`
	Sequence      int64      `json:"sequence"`
	ImportKey     ServiceKey `json:"import_key"`
	Detail        string     `json:"detail"`
	CreatedAt     time.Time  `json:"created_at"`
}

type StateSummary struct {
	ClusterID        string         `json:"cluster_id"`
	SchemaVersion    int            `json:"schema_version"`
	Services         int            `json:"services"`
	Peers            int            `json:"peers"`
	PendingOutbox    map[string]int `json:"pending_outbox"`
	PendingInbox     int            `json:"pending_inbox"`
	InboxRows        int            `json:"inbox_rows"`
	InboxArchiveRows int            `json:"inbox_archive_rows"`
	Imports          int            `json:"imports"`
	HealthyEndpoints int            `json:"healthy_endpoints"`
	GeneratedAt      time.Time      `json:"generated_at"`
}

func CanonicalPorts(ports []PortContract) []PortContract {
	out := append([]PortContract(nil), ports...)
	for i := range out {
		if out[i].Protocol == "" {
			out[i].Protocol = ProtocolHTTP
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name == out[j].Name {
			if out[i].Protocol == out[j].Protocol {
				if out[i].Port == out[j].Port {
					return out[i].TargetPort < out[j].TargetPort
				}
				return out[i].Port < out[j].Port
			}
			return out[i].Protocol < out[j].Protocol
		}
		return out[i].Name < out[j].Name
	})
	return out
}

func ContractsEqual(left, right []PortContract) bool {
	l, r := CanonicalPorts(left), CanonicalPorts(right)
	if len(l) != len(r) {
		return false
	}
	for i := range l {
		if l[i] != r[i] {
			return false
		}
	}
	return true
}

func validateID(label, value string) error {
	if value == "" {
		return fmt.Errorf("%s is required", label)
	}
	if len(value) > 128 {
		return fmt.Errorf("%s exceeds 128 characters", label)
	}
	for i, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' || r == ':' {
			continue
		}
		if i > 0 && r == '/' {
			continue
		}
		return fmt.Errorf("%s contains unsupported character %q", label, r)
	}
	return nil
}

func validDNSName(value string) bool {
	if value == "localhost" {
		return true
	}
	if len(value) == 0 || len(value) > 253 {
		return false
	}
	for _, label := range strings.Split(value, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, r := range label {
			if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-') {
				return false
			}
		}
	}
	return true
}
