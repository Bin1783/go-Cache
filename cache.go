package cache

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

type Cache interface {
	Set(key string, value any, ttl time.Duration)
	Get(key string) (any, bool)
	Del(key string)
}
type entry struct {
	v   any
	exp int64
}

func (e entry) expired(now int64) bool {
	return e.exp > 0 && now >= e.exp
}

type MemoryCache struct {
	mu              sync.RWMutex
	items           map[string]entry
	cleanupInterval time.Duration
	stopCh          chan struct{}
}

var (
	globalOnce  sync.Once
	globalCache *MemoryCache
)

func init() {
	globalOnce.Do(func() {
		globalCache = newMemoryCache(time.Second * 5)
	})
}

func Instance() *MemoryCache {
	return globalCache
}

func Set(key string, value any, ttl time.Duration) { Instance().Set(key, value, ttl) }
func Get(key string) (any, bool)                   { return Instance().Get(key) }
func Del(key string)                               { Instance().Del(key) }
func Values(pattern string) []any                  { return Instance().Values(pattern) }
func StopGlobal() {
	if globalCache != nil {
		globalCache.Stop()
	}
}

func newMemoryCache(cleanupInterval time.Duration) *MemoryCache {
	if cleanupInterval <= 0 {
		cleanupInterval = time.Minute
	}
	m := &MemoryCache{
		items:           make(map[string]entry),
		cleanupInterval: cleanupInterval,
		stopCh:          make(chan struct{}),
	}
	go m.janitor()
	return m
}

func New(cleanupInterval time.Duration) *MemoryCache { return newMemoryCache(cleanupInterval) }
func (m *MemoryCache) Set(key string, value any, ttl time.Duration) {
	var exp int64
	if ttl > 0 {
		exp = time.Now().Add(ttl).UnixNano()
	}
	m.mu.Lock()
	m.items[key] = entry{v: value, exp: exp}
	m.mu.Unlock()
}

func (m *MemoryCache) Get(key string) (any, bool) {
	now := time.Now().UnixNano()
	m.mu.RLock()
	e, ok := m.items[key]
	m.mu.RUnlock()
	if !ok {
		return nil, false
	}
	if e.expired(now) {
		m.mu.Lock()
		if cur, ok2 := m.items[key]; ok2 && cur.expired(time.Now().UnixNano()) {
			delete(m.items, key)
		}
		m.mu.Unlock()
		return nil, false
	}
	return e.v, true
}

func (m *MemoryCache) Del(key string) {
	m.mu.Lock()
	delete(m.items, key)
	m.mu.Unlock()
}

func (m *MemoryCache) janitor() {
	t := time.NewTicker(m.cleanupInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			fmt.Println("cleanup")
			m.cleanup()
		case <-m.stopCh:
			return
		}
	}
}

func (m *MemoryCache) cleanup() {
	now := time.Now().UnixNano()
	m.mu.Lock()
	for k, e := range m.items {
		if e.expired(now) {
			delete(m.items, k)
		}
	}
	m.mu.Unlock()
}

func (m *MemoryCache) Stop() { close(m.stopCh) }
func (m *MemoryCache) Values(pattern string) []any {
	m.mu.RLock()
	defer m.mu.RUnlock()
	values := make([]any, 0)
	for k, v := range m.items {
		if strings.Contains(k, pattern) {
			values = append(values, v.v)
		}
	}
	return values
}
