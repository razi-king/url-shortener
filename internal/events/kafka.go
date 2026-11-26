package events

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaBus publishes and consumes clicks on Kafka.
type KafkaBus struct {
	brokers []string
	w       *kafka.Writer
}

func NewKafka(brokers []string) *KafkaBus {
	return &KafkaBus{brokers: brokers, w: &kafka.Writer{
		Addr: kafka.TCP(brokers...), Topic: Topic,
		// KEY = short code → all clicks of one link go to ONE partition → one
		// analytics consumer owns each link's counters (no two consumers ever
		// update the same link at once).
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireOne, // analytics: one replica's ack is enough (faster than All)
		Compression:            kafka.Snappy,     // clicks are repetitive JSON: compresses well
		AllowAutoTopicCreation: true,
	}}
}

func (k *KafkaBus) Publish(ctx context.Context, clicks []Click) error {
	msgs := make([]kafka.Message, len(clicks))
	for i, c := range clicks {
		b, _ := json.Marshal(c)
		msgs[i] = kafka.Message{Key: []byte(c.Code), Value: b}
	}
	return k.w.WriteMessages(ctx, msgs...)
}

// Consume reads up to 500 messages or 1 s worth, hands them over as ONE
// batch, and commits all their offsets after the handler succeeds.
func (k *KafkaBus) Consume(ctx context.Context, group string, handle func(context.Context, []Click) error) error {
	r := kafka.NewReader(kafka.ReaderConfig{Brokers: k.brokers, GroupID: group, Topic: Topic,
		StartOffset: kafka.FirstOffset, MaxWait: 500 * time.Millisecond})
	defer r.Close()
	for ctx.Err() == nil {
		var msgs []kafka.Message
		var clicks []Click
		deadline, cancel := context.WithTimeout(ctx, time.Second)
		for len(msgs) < 500 {
			m, err := r.FetchMessage(deadline)
			if err != nil {
				break // window over (or shutting down): process what we have
			}
			var c Click
			if json.Unmarshal(m.Value, &c) == nil {
				clicks = append(clicks, c)
			}
			msgs = append(msgs, m) // commit even unparseable ones: they would never succeed
		}
		cancel()
		if len(msgs) == 0 {
			continue
		}
		for {
			err := handle(ctx, clicks)
			if err == nil || ctx.Err() != nil {
				break
			}
			slog.Warn("analytics batch failed, retrying", "err", err)
			time.Sleep(time.Second)
		}
		if err := r.CommitMessages(ctx, msgs...); err != nil && !errors.Is(err, context.Canceled) {
			slog.Warn("commit failed", "err", err)
		}
	}
	return nil
}

func (k *KafkaBus) Close() error { return k.w.Close() }
