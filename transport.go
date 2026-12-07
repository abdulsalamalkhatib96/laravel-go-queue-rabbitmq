package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// A generation is never reconnected in place: old delivery tags must never
// be sent on a replacement channel. Abort closes only this generation.
type generation struct {
	conn     *amqp.Connection
	socket   net.Conn
	endpoint int
	done     chan struct{}
	once     sync.Once
}

func (g *generation) abort() {
	g.once.Do(func() {
		close(g.done)
		_ = g.socket.Close()
	})
}

func (g *generation) alive() bool {
	select {
	case <-g.done:
		return false
	default:
		return !g.conn.IsClosed()
	}
}

// lane shares a connection but serializes only its establishment. Individual
// operations use separate channels. Cancellation aborts the affected connection
// because AMQP 0-9-1 RPC methods do not accept contexts.
type lane struct {
	cfg     Config
	gate    chan struct{}
	mu      sync.Mutex
	current *generation
	closed  bool
	next    int
	life    context.Context
	cancel  context.CancelFunc
}

func newLane(cfg Config) *lane {
	life, cancel := context.WithCancel(context.Background())
	return &lane{cfg: cfg, gate: make(chan struct{}, 1), life: life, cancel: cancel}
}
func (l *lane) get(ctx context.Context) (*generation, error) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(l.life, cancel)
	defer stop()
	defer cancel()
	select {
	case l.gate <- struct{}{}:
	case <-ctx.Done():
		if l.life.Err() != nil {
			return nil, ErrClosed
		}
		return nil, ctx.Err()
	}
	defer func() { <-l.gate }()
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, ErrClosed
	}
	g := l.current
	l.mu.Unlock()
	if g != nil && g.alive() {
		return g, nil
	}
	if g != nil {
		g.abort()
	}
	endpoints := append([]string{l.cfg.URI}, l.cfg.FailoverURIs...)
	var last error
	for i := range endpoints {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		index := (l.next + i) % len(endpoints)
		// Share the remaining operation budget so a silent first endpoint
		// cannot consume the entire deadline and starve the alternatives.
		budget := l.cfg.OperationTimeout / time.Duration(len(endpoints)-i)
		if deadline, ok := ctx.Deadline(); ok {
			budget = min(budget, time.Until(deadline)/time.Duration(len(endpoints)-i))
		}
		attempt, finish := context.WithTimeout(ctx, budget)
		fresh, err := l.dial(attempt, endpoints[index], index)
		finish()
		if err != nil {
			last = err
			continue
		}
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			fresh.abort()
			return nil, ErrClosed
		}
		l.current = fresh
		l.next = (index + 1) % len(endpoints)
		l.mu.Unlock()
		return fresh, nil
	}
	if l.life.Err() != nil {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Never expose connection strings or broker authentication diagnostics.
	if errors.Is(last, ErrUnsupportedBroker) {
		return nil, ErrUnsupportedBroker
	}
	return nil, fmt.Errorf("%w: %d endpoints attempted", ErrBrokerUnavailable, len(endpoints))
}

func (l *lane) dial(ctx context.Context, uri string, endpoint int) (*generation, error) {
	var raw net.Conn
	// A cancel during handshake must interrupt socket reads as well as dial.
	var stop func() bool
	tlsConfig := l.cfg.TLSConfig
	if tlsConfig != nil {
		tlsConfig = tlsConfig.Clone()
	}
	conn, err := amqp.DialConfig(uri, amqp.Config{Heartbeat: 10 * time.Second, TLSClientConfig: tlsConfig, Dial: func(network, addr string) (net.Conn, error) {
		n, e := (&net.Dialer{}).DialContext(ctx, network, addr)
		if e != nil {
			return nil, e
		}
		raw = n
		if deadline, ok := ctx.Deadline(); ok {
			_ = n.SetDeadline(deadline)
		}
		stop = context.AfterFunc(ctx, func() { _ = n.Close() })
		return n, nil
	}})
	if stop != nil {
		stop()
	}
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	if ctx.Err() != nil {
		_ = raw.Close()
		return nil, ctx.Err()
	}
	_ = raw.SetDeadline(time.Time{})
	fresh := &generation{conn: conn, socket: raw, endpoint: endpoint, done: make(chan struct{})}
	if !supportedBroker(conn.Properties) {
		fresh.abort()
		return nil, ErrUnsupportedBroker
	}
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	go func() {
		select {
		case <-closed:
			fresh.abort()
		case <-fresh.done:
		}
	}()
	return fresh, nil
}
func supportedBroker(properties amqp.Table) bool {
	product, _ := properties["product"].(string)
	version, _ := properties["version"].(string)
	if product != "RabbitMQ" {
		return false
	}
	parts := strings.Split(version, ".")
	if len(parts) < 2 {
		return false
	}
	major, e1 := strconv.Atoi(parts[0])
	minor, e2 := strconv.Atoi(parts[1])
	return e1 == nil && e2 == nil && (major > 4 || major == 4 && minor >= 4)
}
func (l *lane) close() {
	l.mu.Lock()
	l.closed = true
	l.cancel()
	g := l.current
	l.current = nil
	l.mu.Unlock()
	if g != nil {
		g.abort()
	}
}

// call bounds non-context-aware channel operations. Canceling one operation
// can interrupt other operations on the same lane; they report errors and
// unsettled deliveries are returned by RabbitMQ. Never retry a publish here.
func call[T any](ctx context.Context, g *generation, fn func() (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if !g.alive() {
		return zero, ErrBrokerUnavailable
	}
	stop := context.AfterFunc(ctx, g.abort)
	result, err := fn()
	stopped := stop()
	if !stopped || ctx.Err() != nil {
		g.abort()
		return result, errors.Join(err, ctx.Err())
	}
	return result, err
}
func void(ctx context.Context, g *generation, fn func() error) error {
	_, err := call(ctx, g, func() (struct{}, error) { return struct{}{}, fn() })
	return err
}
func openChannel(ctx context.Context, g *generation) (*amqp.Channel, error) {
	return call(ctx, g, g.conn.Channel)
}
func closeChannel(g *generation, ch *amqp.Channel, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_ = void(ctx, g, ch.Close)
}
