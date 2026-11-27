package events

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"strconv"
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

// EnsureTopic creates the clicks topic before the first click is published.
//
// Why: relying on auto-creation loses the FIRST batch. The broker creates the
// topic only when that first write arrives, and answers the write itself with
// "Unknown Topic Or Partition", so those clicks were dropped (CI caught it:
// 5 redirects, 0 clicks counted). Creating it up front removes the race.
// It is safe to call from every replica: "already exists" counts as success.
func (k *KafkaBus) EnsureTopic(ctx context.Context, partitions int) error {
	var lastErr error
	// Kafka may still be starting when we boot, so retry for a while.
	for attempt := 0; attempt < 20; attempt++ {
		if lastErr = k.createTopic(partitions); lastErr == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return lastErr
}

// createTopic asks the cluster controller (the only broker allowed to create
// topics) to create the clicks topic.
func (k *KafkaBus) createTopic(partitions int) error {
	conn, err := kafka.Dial("tcp", k.brokers[0])
	if err != nil {
		return err
	}
	defer conn.Close()
	ctrl, err := conn.Controller()
	if err != nil {
		return err
	}
	cc, err := kafka.Dial("tcp", net.JoinHostPort(ctrl.Host, strconv.Itoa(ctrl.Port)))
	if err != nil {
		return err
	}
	defer cc.Close()
	err = cc.CreateTopics(kafka.TopicConfig{Topic: Topic, NumPartitions: partitions, ReplicationFactor: 1})
	if errors.Is(err, kafka.TopicAlreadyExists) {
		return nil // another replica (or an earlier run) made it: that's fine
	}
	return err
}

// Publish writes one batch. A short retry covers the moment right after the
// topic is created, when partition leaders may not be elected yet.
func (k *KafkaBus) Publish(ctx context.Context, clicks []Click) error {
	msgs := make([]kafka.Message, len(clicks))
	for i, c := range clicks {
		b, _ := json.Marshal(c)
		msgs[i] = kafka.Message{Key: []byte(c.Code), Value: b}
	}
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if err = k.w.WriteMessages(ctx, msgs...); err == nil {
			return nil
		}
		// only retry errors Kafka itself marks as temporary (leader moving, topic just made)
		var ke kafka.Error
		if !errors.As(err, &ke) || !ke.Temporary() {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(attempt+1) * 300 * time.Millisecond):
		}
	}
	return err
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
