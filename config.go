// Package rabbitmq implements a Laravel Go queue driver using RabbitMQ quorum queues.
package rabbitmq

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"
)

var (
	ErrClosed            = errors.New("rabbitmq: driver closed")
	ErrInvalidConfig     = errors.New("rabbitmq: invalid configuration")
	ErrUnknownQueue      = errors.New("rabbitmq: queue not configured")
	ErrUnsupportedBroker = errors.New("rabbitmq: RabbitMQ 4.4 or later required")
	ErrPublishUncertain  = errors.New("rabbitmq: publish outcome uncertain; retry may duplicate")
	ErrUnroutable        = errors.New("rabbitmq: message unroutable")
	ErrPublishNack       = errors.New("rabbitmq: broker negatively confirmed publish")
	ErrPartialClear      = errors.New("rabbitmq: purge cannot guarantee removal of reserved or delayed jobs; opt in to broker purge")
)

// Config is copied by New. Queues is an explicit allowlist of logical names.
// URI is secret. A driver owns separate producer and consumer connections.
type Config struct {
	URI                    string
	Prefix                 string
	Queues                 []string
	DefaultQueue           string
	OperationTimeout       time.Duration
	PollInterval           time.Duration
	MaxReservations        int
	MaxConcurrentPublishes int
	MaxPayloadBytes        int
	TLSConfig              *tls.Config
	AllowPartialClear      bool
	BatchSize              int
	// Prefetch opts into one shared streaming consumer for a single queue.
	// Zero preserves priority-ordered basic.get; positive values are bounded.
	Prefetch               int
	DeadLetter             bool
	FailoverURIs           []string
	AllowDeadLetterReplay  bool
}

var namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$`)

func (c Config) normalized() (Config, error) {
	u, err := url.Parse(c.URI)
	if err != nil || u.Hostname() == "" || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "amqp" && u.Scheme != "amqps") {
		return c, ErrInvalidConfig
	}
	if len(c.FailoverURIs) > 7 || (c.AllowDeadLetterReplay && !c.DeadLetter) {
		return c, ErrInvalidConfig
	}
	c.FailoverURIs = append([]string(nil), c.FailoverURIs...)
	seenURIs := map[string]bool{c.URI: true}
	for _, endpoint := range c.FailoverURIs {
		v, err := url.Parse(endpoint)
		if err != nil || v.Hostname() == "" || v.RawQuery != "" || v.Fragment != "" || v.Scheme != u.Scheme ||
			v.EscapedPath() != u.EscapedPath() || seenURIs[endpoint] {
			return c, ErrInvalidConfig
		}
		seenURIs[endpoint] = true
	}
	if c.TLSConfig != nil {
		if u.Scheme != "amqps" || c.TLSConfig.InsecureSkipVerify {
			return c, ErrInvalidConfig
		}
		c.TLSConfig = c.TLSConfig.Clone()
	} else if u.Scheme == "amqps" {
		c.TLSConfig = &tls.Config{}
	}
	if c.TLSConfig != nil && c.TLSConfig.MinVersion < tls.VersionTLS12 {
		c.TLSConfig.MinVersion = tls.VersionTLS12
	}
	if c.TLSConfig != nil && c.TLSConfig.MaxVersion != 0 && c.TLSConfig.MaxVersion < c.TLSConfig.MinVersion {
		return c, ErrInvalidConfig
	}
	if c.DefaultQueue == "" {
		c.DefaultQueue = "default"
	}
	if len(c.Queues) == 0 {
		c.Queues = []string{c.DefaultQueue}
	} else {
		c.Queues = append([]string(nil), c.Queues...)
	}
	if c.Prefix == "" {
		c.Prefix = "laravel"
	}
	if !namePattern.MatchString(c.Prefix) || len(c.Queues) > 100 {
		return c, ErrInvalidConfig
	}
	seen := map[string]bool{}
	for _, name := range c.Queues {
		if !namePattern.MatchString(name) || seen[name] || strings.HasPrefix(c.Prefix+"."+name, "amq.") {
			return c, ErrInvalidConfig
		}
		seen[name] = true
	}
	if !seen[c.DefaultQueue] {
		return c, ErrInvalidConfig
	}
	if c.DeadLetter {
		for _, name := range c.Queues {
			if seen[name+".dead"] {
				return c, ErrInvalidConfig
			}
		}
	}
	if c.BatchSize == 0 {
		c.BatchSize = 64
	}
	if c.BatchSize < 1 || c.BatchSize > 256 {
		return c, ErrInvalidConfig
	}
	if c.OperationTimeout == 0 {
		c.OperationTimeout = 5 * time.Second
	}
	if c.PollInterval == 0 {
		c.PollInterval = 250 * time.Millisecond
	}
	if c.MaxReservations == 0 {
		c.MaxReservations = 64
	}
	if c.MaxConcurrentPublishes == 0 {
		c.MaxConcurrentPublishes = 16
	}
	if c.MaxPayloadBytes == 0 {
		c.MaxPayloadBytes = 1024 * 1024
	}
	if c.OperationTimeout < time.Millisecond || c.OperationTimeout > 15*time.Second || c.PollInterval < 10*time.Millisecond || c.PollInterval > time.Minute || c.MaxReservations < 1 || c.MaxReservations > 1024 || c.MaxConcurrentPublishes < 1 || c.MaxConcurrentPublishes > 256 || c.MaxPayloadBytes < 1 || c.MaxPayloadBytes > 16*1024*1024 {
		return c, ErrInvalidConfig
	}
	if c.Prefetch < 0 || c.Prefetch > 256 || c.Prefetch > c.MaxReservations || (c.Prefetch > 0 && len(c.Queues) != 1) {
		return c, ErrInvalidConfig
	}
	return c, nil
}

func (c Config) physical(name string) (string, error) {
	for _, q := range c.Queues {
		if q == name {
			return c.Prefix + "." + name, nil
		}
	}
	return "", fmt.Errorf("%w: %q", ErrUnknownQueue, name)
}
