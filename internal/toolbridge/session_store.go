package toolbridge

import (
	"container/list"
	"encoding/json"
	"sync"
	"time"
)

// SessionSnapshot stores the full DeepSeek-normalized conversation state
// produced by a completed response ID, allowing stateful previous_response_id
// continuations against a stateless upstream.
type SessionSnapshot struct {
	ResponseID       string
	Instructions     string
	HistoryItems     []map[string]any
	EffectiveTools   []map[string]any
	ToolMeta         *ToolMeta
	AllowedToolNames map[string]bool
	UpdatedAt        time.Time
}

type reasoningRecord struct {
	Item      map[string]any
	UpdatedAt time.Time
}

type lruEntry struct {
	key string
	val any
}

// SessionStore is a thread-safe, bounded LRU + TTL cache for response sessions
// and reasoning items (for both previous_response_id stitching and stateless
// reasoning_text restoration by item ID).
type SessionStore struct {
	mu         sync.Mutex
	ttl        time.Duration
	maxEntries int

	sessions     map[string]*list.Element
	sessionOrder *list.List

	reasonings     map[string]*list.Element
	reasoningOrder *list.List
}

func NewSessionStore(ttl time.Duration, maxEntries int) *SessionStore {
	if ttl <= 0 {
		ttl = 2 * time.Hour
	}
	if maxEntries <= 0 {
		maxEntries = 4096
	}
	return &SessionStore{
		ttl:            ttl,
		maxEntries:     maxEntries,
		sessions:       make(map[string]*list.Element),
		sessionOrder:   list.New(),
		reasonings:     make(map[string]*list.Element),
		reasoningOrder: list.New(),
	}
}

func (s *SessionStore) SaveSession(snap *SessionSnapshot) {
	if s == nil || snap == nil || snap.ResponseID == "" {
		return
	}
	copied := &SessionSnapshot{
		ResponseID:       snap.ResponseID,
		Instructions:     snap.Instructions,
		HistoryItems:     deepCloneItems(snap.HistoryItems),
		EffectiveTools:   deepCloneItems(snap.EffectiveTools),
		ToolMeta:         snap.ToolMeta.Clone(),
		AllowedToolNames: cloneStringSet(snap.AllowedToolNames),
		UpdatedAt:        time.Now(),
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if el, ok := s.sessions[copied.ResponseID]; ok {
		el.Value.(*lruEntry).val = copied
		s.sessionOrder.MoveToFront(el)
	} else {
		el := s.sessionOrder.PushFront(&lruEntry{key: copied.ResponseID, val: copied})
		s.sessions[copied.ResponseID] = el
	}
	evictLocked(s.sessions, s.sessionOrder, s.maxEntries)
}

func (s *SessionStore) GetSession(responseID string) (*SessionSnapshot, bool) {
	if s == nil || responseID == "" {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	el, ok := s.sessions[responseID]
	if !ok {
		return nil, false
	}
	snap := el.Value.(*lruEntry).val.(*SessionSnapshot)
	if time.Since(snap.UpdatedAt) > s.ttl {
		s.sessionOrder.Remove(el)
		delete(s.sessions, responseID)
		return nil, false
	}
	s.sessionOrder.MoveToFront(el)
	return &SessionSnapshot{
		ResponseID:       snap.ResponseID,
		Instructions:     snap.Instructions,
		HistoryItems:     deepCloneItems(snap.HistoryItems),
		EffectiveTools:   deepCloneItems(snap.EffectiveTools),
		ToolMeta:         snap.ToolMeta.Clone(),
		AllowedToolNames: cloneStringSet(snap.AllowedToolNames),
		UpdatedAt:        snap.UpdatedAt,
	}, true
}

func (s *SessionStore) SaveReasoning(itemID string, item map[string]any) {
	if s == nil || itemID == "" || len(item) == 0 {
		return
	}
	rec := &reasoningRecord{
		Item:      deepCloneMap(item),
		UpdatedAt: time.Now(),
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if el, ok := s.reasonings[itemID]; ok {
		el.Value.(*lruEntry).val = rec
		s.reasoningOrder.MoveToFront(el)
	} else {
		el := s.reasoningOrder.PushFront(&lruEntry{key: itemID, val: rec})
		s.reasonings[itemID] = el
	}
	evictLocked(s.reasonings, s.reasoningOrder, s.maxEntries*4)
}

func (s *SessionStore) GetReasoning(itemID string) (map[string]any, bool) {
	if s == nil || itemID == "" {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	el, ok := s.reasonings[itemID]
	if !ok {
		return nil, false
	}
	rec := el.Value.(*lruEntry).val.(*reasoningRecord)
	if time.Since(rec.UpdatedAt) > s.ttl {
		s.reasoningOrder.Remove(el)
		delete(s.reasonings, itemID)
		return nil, false
	}
	s.reasoningOrder.MoveToFront(el)
	return deepCloneMap(rec.Item), true
}

func (s *SessionStore) Stats() (sessions int, reasonings int) {
	if s == nil {
		return 0, 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sessions), len(s.reasonings)
}

func evictLocked(m map[string]*list.Element, order *list.List, limit int) {
	for order.Len() > limit {
		back := order.Back()
		if back == nil {
			break
		}
		entry := back.Value.(*lruEntry)
		order.Remove(back)
		delete(m, entry.key)
	}
}

func cloneStringSet(m map[string]bool) map[string]bool {
	if len(m) == 0 {
		return nil
	}
	cp := make(map[string]bool, len(m))
	for k, v := range m {
		if v {
			cp[k] = true
		}
	}
	return cp
}

func deepCloneItems(items []map[string]any) []map[string]any {
	if len(items) == 0 {
		return nil
	}
	out := make([]map[string]any, len(items))
	for i, it := range items {
		out[i] = deepCloneMap(it)
	}
	return out
}

func deepCloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	b, err := json.Marshal(m)
	if err != nil {
		cp := make(map[string]any, len(m))
		for k, v := range m {
			cp[k] = v
		}
		return cp
	}
	var cp map[string]any
	if err := json.Unmarshal(b, &cp); err != nil {
		return nil
	}
	return cp
}
