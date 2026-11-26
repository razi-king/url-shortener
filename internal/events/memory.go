package events

import (
	"context"
	"time"
)

// MemoryBus passes batches through a channel (single process).
type MemoryBus struct{ ch chan []Click }

func NewMemoryBus() *MemoryBus { return &MemoryBus{ch: make(chan []Click, 1024)} }

func (m *MemoryBus) Publish(ctx context.Context, clicks []Click) error {
	cp := append([]Click(nil), clicks...) // the tracker reuses its slice: copy before handing over
	select {
	case m.ch <- cp:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *MemoryBus) Consume(ctx context.Context, _ string, handle func(context.Context, []Click) error) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case b := <-m.ch:
			for handle(ctx, b) != nil && ctx.Err() == nil { // retry until it succeeds (at-least-once)
				time.Sleep(100 * time.Millisecond)
			}
		}
	}
}
