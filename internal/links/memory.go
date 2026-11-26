package links

import (
	"context"
	"sync"
	"sync/atomic"
)

// MemoryStore keeps links in a map (tests, single-process demos).
type MemoryStore struct {
	mu    sync.RWMutex // redirects are reads: many at once with RLock
	links map[string]Link
	seq   atomic.Uint64
}

func NewMemoryStore() *MemoryStore { return &MemoryStore{links: map[string]Link{}} }

func (m *MemoryStore) NextID(context.Context) (uint64, error) { return m.seq.Add(1) - 1, nil }

func (m *MemoryStore) Create(_ context.Context, l Link) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, taken := m.links[l.Code]; taken {
		return ErrCodeTaken
	}
	m.links[l.Code] = l
	return nil
}

func (m *MemoryStore) Get(_ context.Context, code string) (Link, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	l, ok := m.links[code]
	if !ok {
		return Link{}, ErrNotFound
	}
	return l, nil
}

func (m *MemoryStore) AllCodes(_ context.Context, fn func(string)) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for c := range m.links {
		fn(c)
	}
	return nil
}
