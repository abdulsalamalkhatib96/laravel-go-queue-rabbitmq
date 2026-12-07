package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

type counters struct {
	confirmed, rejected, uncertain, reserved, acked, released, deadLettered atomic.Uint64
	settlementErrors, poolHits, channelsOpened                              atomic.Uint64
	active                                                                  atomic.Int64
}

// Metrics is a process-local cumulative snapshot, not cluster queue depth.
type Metrics struct {
	Confirmed, Rejected, Uncertain, Reserved, Acked, Released, DeadLettered uint64
	SettlementErrors, PoolHits, ChannelsOpened                              uint64
	ActiveReservations                                                      int64
}

func (d *Driver) Metrics() Metrics {
	m := &d.metrics
	return Metrics{
		Confirmed: m.confirmed.Load(), Rejected: m.rejected.Load(), Uncertain: m.uncertain.Load(),
		Reserved: m.reserved.Load(), Acked: m.acked.Load(), Released: m.released.Load(),
		DeadLettered: m.deadLettered.Load(), SettlementErrors: m.settlementErrors.Load(),
		PoolHits: m.poolHits.Load(), ChannelsOpened: m.channelsOpened.Load(), ActiveReservations: m.active.Load(),
	}
}

var ErrManagement = errors.New("rabbitmq: management API error")

// ManagementConfig is separate from AMQP credentials. BaseURL may include a
// reverse proxy path. Plain HTTP requires explicit opt-in for local testing.
type ManagementConfig struct {
	BaseURL   string
	VHost     string
	Username  string
	Password  string
	AllowHTTP bool
	Timeout   time.Duration
}

type Management struct {
	base   *url.URL
	cfg    ManagementConfig
	client *http.Client
}

func NewManagement(cfg ManagementConfig) (*Management, error) {
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && !(cfg.AllowHTTP && u.Scheme == "http")) {
		return nil, ErrInvalidConfig
	}
	if cfg.VHost == "" {
		cfg.VHost = "/"
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}
	if cfg.Timeout <= 0 || cfg.Timeout > time.Minute {
		return nil, ErrInvalidConfig
	}
	return &Management{base: u, cfg: cfg, client: &http.Client{Timeout: cfg.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}}, nil
}

// QueueMetrics mirrors the management response. Missing measurements remain
// nil; no inference from total minus ready/unacked is made. The API is sampled
// and may be stale; delayed counts are only exposed if the broker returns them.
type QueueMetrics struct {
	Name           string `json:"name"`
	VHost          string `json:"vhost"`
	Type           string `json:"type"`
	State          string `json:"state"`
	Messages       *int64 `json:"messages"`
	Ready          *int64 `json:"messages_ready"`
	Unacknowledged *int64 `json:"messages_unacknowledged"`
	Delayed        *int64 `json:"messages_delayed"`
	Consumers      *int64 `json:"consumers"`
}

func (m *Management) Queue(ctx context.Context, d *Driver, name string, dead bool) (QueueMetrics, error) {
	var out QueueMetrics
	if d == nil {
		return out, ErrInvalidConfig
	}
	physical, err := d.cfg.physical(name)
	if err != nil {
		return out, err
	}
	if dead {
		if !d.cfg.DeadLetter {
			return out, ErrInvalidConfig
		}
		physical += ".dead"
	}
	base := strings.TrimRight(m.base.String(), "/")
	endpoint := base + "/api/queues/" + url.PathEscape(m.cfg.VHost) + "/" + url.PathEscape(physical)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return out, ErrManagement
	}
	req.SetBasicAuth(m.cfg.Username, m.cfg.Password)
	req.Header.Set("Accept", "application/json")
	resp, err := m.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		return out, ErrManagement
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return out, fmt.Errorf("%w: HTTP %d", ErrManagement, resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024+1))
	if err != nil || len(data) > 1024*1024 || json.Unmarshal(data, &out) != nil || out.Name != physical || out.VHost != m.cfg.VHost {
		return QueueMetrics{}, ErrManagement
	}
	return out, nil
}
