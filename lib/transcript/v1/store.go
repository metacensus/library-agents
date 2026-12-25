// Package transcript keeps an Agent's conversation as an append-only chain of
// immutable pages in a Store, as spec/operant/v1/operant.md describes.
package transcript

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
)

// ErrNotFound is what Get returns for a key the store does not hold.
var ErrNotFound = errors.New("transcript: page not found")

// Store holds pages by key. It names no provider: a deployment may scope its
// keys by a prefix of its own.
//
// A key's value never changes. Its last segment carries the sha256 of the
// bytes, so a second Put of a key carries the same bytes: Put of a key the
// store holds leaves the stored bytes and returns nil, and a Put that returns
// nil is visible to every later Get and List.
type Store interface {
	// Put stores data under key, unless the store holds the key already.
	Put(ctx context.Context, key string, data []byte) error
	// Get returns the bytes under key, or ErrNotFound.
	Get(ctx context.Context, key string) ([]byte, error)
	// List returns, in order, the keys that begin with prefix.
	List(ctx context.Context, prefix string) ([]string, error)
}

// Memory is a Store in memory.
type Memory struct {
	mu    sync.Mutex
	pages map[string][]byte
}

func NewMemory() *Memory {
	return &Memory{pages: map[string][]byte{}}
}

func (m *Memory) Put(_ context.Context, key string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.pages[key]; !ok {
		m.pages[key] = append([]byte(nil), data...)
	}
	return nil
}

func (m *Memory) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.pages[key]
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), data...), nil
}

func (m *Memory) List(_ context.Context, prefix string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var keys []string
	for k := range m.pages {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys, nil
}
