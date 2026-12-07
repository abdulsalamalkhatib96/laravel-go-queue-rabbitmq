package rabbitmq

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// A pooled channel is leased exclusively for a whole batch. It is reusable
// only after every outstanding confirm/return is consumed.
type publishChannel struct {
	g        *generation
	ch       *amqp.Channel
	returns  <-chan amqp.Return
	confirms <-chan amqp.Confirmation
}

func (d *Driver) borrow(ctx context.Context) (*publishChannel, error) {
	g, err := d.publisher.get(ctx)
	if err != nil {
		return nil, err
	}
	for {
		select {
		case p := <-d.idle:
			if p.g == g && !p.ch.IsClosed() && g.alive() {
				d.metrics.poolHits.Add(1)
				return p, nil
			}
			if p.g.alive() && !p.ch.IsClosed() {
				closeChannel(p.g, p.ch, d.cfg.OperationTimeout)
			}
		default:
			ch, err := openChannel(ctx, g)
			if err != nil {
				return nil, err
			}
			if err := void(ctx, g, func() error { return ch.Confirm(false) }); err != nil {
				closeChannel(g, ch, d.cfg.OperationTimeout)
				return nil, err
			}
			d.metrics.channelsOpened.Add(1)
			return &publishChannel{
				g: g, ch: ch,
				returns:  ch.NotifyReturn(make(chan amqp.Return, d.cfg.BatchSize)),
				confirms: ch.NotifyPublish(make(chan amqp.Confirmation, d.cfg.BatchSize)),
			}, nil
		}
	}
}

func (d *Driver) recycle(p *publishChannel, reusable bool) {
	d.poolMu.Lock()
	if reusable && !p.ch.IsClosed() && p.g.alive() {
		select {
		case <-d.done:
		default:
			select {
			case d.idle <- p:
				d.poolMu.Unlock()
				return
			default:
			}
		}
	}
	d.poolMu.Unlock()
	if p.g.alive() && !p.ch.IsClosed() {
		closeChannel(p.g, p.ch, d.cfg.OperationTimeout)
	}
}

// BatchError describes message outcomes across the entire PushBulk call.
// Confirmed means routed and positively confirmed; rejected means returned or
// negatively confirmed (not proof no copy exists). Uncertain means the send
// may have reached the broker. Unsent means no publish was attempted.
type PublishStatus string

const (
	StatusUnsent     PublishStatus = "unsent"
	StatusUncertain PublishStatus = "uncertain"
	StatusConfirmed PublishStatus = "confirmed"
	StatusRejected   PublishStatus = "rejected"
)

// PublishOutcome identifies a message by its original input index.
// MessageID is the broker message ID, not Laravel's opaque job ID.
type PublishOutcome struct {
	Index     int
	MessageID string
	Status    PublishStatus
}

type BatchError struct {
	Outcomes  []PublishOutcome
	Confirmed int
	Rejected  int
	Uncertain int
	Unsent    int
	Err       error
}

func (e *BatchError) Error() string {
	return fmt.Sprintf("rabbitmq: batch confirmed=%d rejected=%d uncertain=%d unsent=%d: %v", e.Confirmed, e.Rejected, e.Uncertain, e.Unsent, e.Err)
}
func (e *BatchError) Unwrap() error { return e.Err }

func messageID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(id[:]), nil
}

func (d *Driver) publish(ctx context.Context, name string, payload []byte, delay time.Duration, attempts int, id string) error {
	physical, err := d.cfg.physical(name)
	if err != nil {
		return err
	}
	if err := d.validatePayload(payload, delay); err != nil {
		return err
	}
	_, err = d.publishBatch(ctx, physical, []amqp.Publishing{publishMessage(payload, delay, attempts, id, time.Now())})
	return err
}

// PushBulk pipelines a bounded number of messages per confirmed channel lease.
// It does not retry uncertain sends and is not transactional.
func (d *Driver) PushBulk(ctx context.Context, name string, payloads [][]byte) error {
	physical, err := d.cfg.physical(name)
	if err != nil {
		return err
	}
	for _, body := range payloads {
		if err := d.validatePayload(body, 0); err != nil {
			return err
		}
	}
	total := BatchError{Unsent: len(payloads), Outcomes: make([]PublishOutcome, len(payloads))}
	for i := range total.Outcomes {
		total.Outcomes[i] = PublishOutcome{Index: i, Status: StatusUnsent}
	}
	for start := 0; start < len(payloads); {
		end := min(start+d.cfg.BatchSize, len(payloads))
		// Keep each batch at approximately 16 MiB or less (unless a single
		// configured maximum-sized payload needs the whole batch).
		bytes := 0
		for i := start; i < end; i++ {
			if i > start && bytes+len(payloads[i]) > 16*1024*1024 {
				end = i
				break
			}
			bytes += len(payloads[i])
		}
		batch := make([]amqp.Publishing, 0, end-start)
		for _, body := range payloads[start:end] {
			id, err := messageID()
			if err != nil {
				total.Err = err
				return &total
			}
			batch = append(batch, publishMessage(body, 0, 0, id, time.Now()))
		}
		counts, err := d.publishBatch(ctx, physical, batch)
		for i, item := range counts.Outcomes {
			item.Index = start + i
			total.Outcomes[start+i] = item
		}
		total.Confirmed += counts.Confirmed
		total.Rejected += counts.Rejected
		total.Uncertain += counts.Uncertain
		total.Unsent -= counts.Confirmed + counts.Rejected + counts.Uncertain
		if err != nil {
			total.Err = err
			return &total
		}
		start = end
	}
	return nil
}

// publishBatch accepts only internally generated unique message IDs. It sends
// at most BatchSize messages and drains every confirm before recycling.
func (d *Driver) publishBatch(ctx context.Context, physical string, messages []amqp.Publishing) (BatchError, error) {
	result := BatchError{Unsent: len(messages), Outcomes: make([]PublishOutcome, len(messages))}
	for i, m := range messages {
		result.Outcomes[i] = PublishOutcome{Index: i, MessageID: m.MessageId, Status: StatusUnsent}
	}
	if len(messages) == 0 || len(messages) > d.cfg.BatchSize {
		return result, ErrInvalidConfig
	}
	ctx, cancel := d.timeout(ctx)
	defer cancel()
	if err := acquire(ctx, d.done, d.publishes); err != nil {
		return result, err
	}
	defer func() { <-d.publishes }()
	p, err := d.borrow(ctx)
	if err != nil {
		return result, err
	}
	reusable := false
	defer func() { d.recycle(p, reusable) }()
	if err := declare(ctx, p.g, p.ch, physical); err != nil {
		return result, err
	}
	err = void(ctx, p.g, func() error {
		first := p.ch.GetNextPublishSeqNo()
		ids := make(map[string]bool, len(messages))
		for _, m := range messages {
			if m.MessageId == "" || ids[m.MessageId] {
				return ErrInvalidConfig
			}
			ids[m.MessageId] = true
		}
		for i, m := range messages {
			if err := ctx.Err(); err != nil {
				return err
			}
			result.Unsent--
			result.Uncertain++
			result.Outcomes[i].Status = StatusUncertain
			if err := p.ch.PublishWithContext(ctx, "", physical, true, false, m); err != nil {
				return errors.Join(ErrPublishUncertain, err)
			}
		}
		return collectConfirms(ctx, first, p.returns, p.confirms, &result)
	})
	if result.Uncertain > 0 {
		err = errors.Join(ErrPublishUncertain, err)
	}
	// A completed positive confirm set is definitive even if the connection
	// was cancelled immediately afterward. Do not provoke duplicate retries.
	allConfirmed := result.Confirmed == len(messages)
	if allConfirmed {
		err = nil
	}
	d.metrics.confirmed.Add(uint64(result.Confirmed))
	d.metrics.rejected.Add(uint64(result.Rejected))
	d.metrics.uncertain.Add(uint64(result.Uncertain))
	reusable = allConfirmed && p.g.alive()
	return result, err
}

// collectConfirms classifies only attempted messages. The AMQP client delivers
// mandatory returns before the corresponding confirm. Confirm delivery tags
// must be contiguous and ordered; unexpected protocol notifications fail closed.
func collectConfirms(ctx context.Context, first uint64, returns <-chan amqp.Return, confirms <-chan amqp.Confirmation, result *BatchError) error {
	ids := make(map[string]int, len(result.Outcomes))
	for i, item := range result.Outcomes {
		if item.Status == StatusUncertain {
			ids[item.MessageID] = i
		}
	}
	returned := make(map[string]bool, len(ids))
	noteReturn := func(ret amqp.Return) error {
		index, ok := ids[ret.MessageId]
		if !ok || result.Outcomes[index].Status != StatusUncertain || returned[ret.MessageId] {
			return ErrPublishUncertain
		}
		returned[ret.MessageId] = true
		return nil
	}
	var failures []error
	for i := 0; i < len(result.Outcomes); {
		select {
		case ret, ok := <-returns:
			if !ok {
				return errors.Join(ErrPublishUncertain, errors.Join(failures...))
			}
			if err := noteReturn(ret); err != nil {
				return errors.Join(err, errors.Join(failures...))
			}
		case confirm, ok := <-confirms:
			if !ok || confirm.DeliveryTag != first+uint64(i) || result.Outcomes[i].Status != StatusUncertain {
				return errors.Join(ErrPublishUncertain, errors.Join(failures...))
			}
		drain:
			for {
				select {
				case ret, ok := <-returns:
					if !ok {
						returns = nil
						break drain
					}
					if err := noteReturn(ret); err != nil {
						return errors.Join(err, errors.Join(failures...))
					}
				default:
					break drain
				}
			}
			result.Uncertain--
			switch {
			case returned[result.Outcomes[i].MessageID]:
				result.Outcomes[i].Status = StatusRejected
				result.Rejected++
				failures = append(failures, ErrUnroutable)
			case !confirm.Ack:
				result.Outcomes[i].Status = StatusRejected
				result.Rejected++
				failures = append(failures, ErrPublishNack)
			default:
				result.Outcomes[i].Status = StatusConfirmed
				result.Confirmed++
			}
			i++
		case <-ctx.Done():
			return errors.Join(ErrPublishUncertain, ctx.Err(), errors.Join(failures...))
		}
	}
	return errors.Join(failures...)
}
