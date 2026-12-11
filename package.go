package rabbitmq

import (
	"strconv"
	"strings"

	laravel "go.laravel.com"
	"go.laravel.com/queue"
)

// Package registers a native queue connection. Laravel closes Driver through
// io.Closer when it closes its queue subsystem.
type Package struct {
	name      string
	configure []func(*Config)
}

var _ laravel.Package = (*Package)(nil)

func NewPackage(configure ...func(*Config)) *Package {
	return &Package{name: "rabbitmq", configure: append([]func(*Config){}, configure...)}
}

// Named returns a package copy registered under the supplied connection name.
func (p *Package) Named(name string) *Package {
	return &Package{name: name, configure: append([]func(*Config){}, p.configure...)}
}
func (p *Package) Register(app *laravel.Registrar) error {
	if !namePattern.MatchString(p.name) {
		return ErrInvalidConfig
	}
	env := app.Env()
	cfg := Config{URI: env.String("RABBITMQ_URL", ""), Prefix: env.String("RABBITMQ_PREFIX", "laravel"), DefaultQueue: env.String("RABBITMQ_QUEUE", "default"), DeadLetter: env.Bool("RABBITMQ_DEAD_LETTER", false), AllowDeadLetterReplay: env.Bool("RABBITMQ_ALLOW_DEAD_LETTER_REPLAY", false)}
	if raw := env.String("RABBITMQ_PREFETCH", ""); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 0 {
			return ErrInvalidConfig
		}
		cfg.Prefetch = value
	}
	if endpoints := env.String("RABBITMQ_FAILOVER_URLS", ""); endpoints != "" {
		for _, endpoint := range strings.Split(endpoints, ",") {
			cfg.FailoverURIs = append(cfg.FailoverURIs, strings.TrimSpace(endpoint))
		}
	}
	if names := env.String("RABBITMQ_QUEUES", ""); names != "" {
		for _, n := range strings.Split(names, ",") {
			cfg.Queues = append(cfg.Queues, strings.TrimSpace(n))
		}
	}
	for _, fn := range p.configure {
		if fn == nil {
			return ErrInvalidConfig
		}
		fn(&cfg)
	}
	d, err := New(cfg)
	if err != nil {
		return err
	}
	app.QueueConnection(p.name, queue.Connection{Driver: d, Queue: d.cfg.DefaultQueue})
	return nil
}
