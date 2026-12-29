package toolbridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"maps"
	"reflect"
	"slices"
	"time"
)

// Bound the work and scratch space of a single compression or I/O operation.
// Every message starts on a block boundary. A change to one message cannot
// shift the boundaries of any subsequent message.
const blockSize = 32 << 10

// SessionSnapshot is a caller-owned, fully materialized DeepSeek history.
type SessionSnapshot struct {
	ResponseID       string
	Instructions     string
	HistoryItems     []map[string]any
	EffectiveTools   []map[string]any
	ToolMeta         *ToolMeta
	AllowedToolNames map[string]bool
	UpdatedAt        time.Time
	generation       uint64
}

// SessionReuse is a lookup hint. It pins neither the previous snapshot nor
// its cache blocks while the gateway waits for an upstream response.
type SessionReuse struct {
	id         string
	generation uint64
	prefix     int
	header     bool
}

// ReuseFor compares the original snapshot with the final normalized inputs.
// The gateway can change tool pairings, strip images, or rewrite old outputs.
// Only a verified prefix may be linked directly into the new snapshot.
func (prev *SessionSnapshot) ReuseFor(next *SessionSnapshot) SessionReuse {
	if prev == nil || prev.generation == 0 || next == nil {
		return SessionReuse{}
	}
	r := SessionReuse{id: prev.ResponseID, generation: prev.generation}
	r.header = prev.Instructions == next.Instructions &&
		slices.EqualFunc(prev.EffectiveTools, next.EffectiveTools, sameObject) &&
		reflect.DeepEqual(prev.ToolMeta, next.ToolMeta) &&
		reflect.DeepEqual(prev.AllowedToolNames, next.AllowedToolNames)
	for i := range min(len(prev.HistoryItems), len(next.HistoryItems)) {
		if !sameObject(prev.HistoryItems[i], next.HistoryItems[i]) {
			break
		}
		r.prefix++
	}
	return r
}

// The previous snapshot contains only decoded JSON. Compare those values
// directly, without reflection or marshaling the entire request again.
func sameObject(a, b map[string]any) bool {
	return (a == nil) == (b == nil) && maps.EqualFunc(a, b, sameJSON)
}

func sameJSON(a, b any) bool {
	switch x := a.(type) {
	case map[string]any:
		y, ok := b.(map[string]any)
		return ok && sameObject(x, y)
	case []any:
		y, ok := b.([]any)
		return ok && (x == nil) == (y == nil) && slices.EqualFunc(x, y, sameJSON)
	case nil, string, bool, json.Number:
		return a == b
	default:
		return false
	}
}

type encodedBlock struct {
	hash  [sha256.Size]byte
	data  []byte
	first bool // first block of a history item
}

type blockWriter struct {
	blocks []encodedBlock
	tail   []byte
}

func (w *blockWriter) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		take := min(blockSize-len(w.tail), len(p))
		w.tail = append(w.tail, p[:take]...)
		p = p[take:]
		if len(w.tail) == blockSize {
			w.flush()
		}
	}
	return n, nil
}

func (w *blockWriter) flush() {
	if len(w.tail) == 0 {
		return
	}
	data := w.tail
	if cap(data) > len(data)+1024 {
		data = bytes.Clone(data)
		w.tail = w.tail[:0]
	} else {
		w.tail = nil
	}
	w.blocks = append(w.blocks, encodedBlock{hash: sha256.Sum256(data), data: data})
}

func (s *SessionStore) SaveSession(snap *SessionSnapshot) {
	s.SaveContinuation(snap, SessionReuse{})
}

// SaveContinuation takes the normalized inputs passed to ReuseFor and
// streams the new outputs separately, without copying the input slice.
func (s *SessionStore) SaveContinuation(snap *SessionSnapshot, reuse SessionReuse, outputs ...map[string]any) {
	if s == nil || snap == nil || snap.ResponseID == "" {
		return
	}
	if reuse.prefix > len(snap.HistoryItems) {
		reuse = SessionReuse{}
	}
	var w blockWriter
	enc := json.NewEncoder(&w)
	enc.SetEscapeHTML(false)
	if !reuse.header {
		header := *snap
		header.ResponseID, header.UpdatedAt, header.HistoryItems = "", time.Time{}, nil
		if err := enc.Encode(&header); err != nil {
			return
		}
		w.flush()
	}
	headerLen := len(w.blocks)
	for _, items := range [2][]map[string]any{snap.HistoryItems[reuse.prefix:], outputs} {
		for _, item := range items {
			first := len(w.blocks)
			if err := enc.Encode(item); err != nil {
				return
			}
			w.flush()
			w.blocks[first].first = true
		}
	}
	if !s.save(cacheKey{sessionKind, snap.ResponseID}, w.blocks[:headerLen], w.blocks[headerLen:], reuse) {
		// The source expired, was evicted or was replaced during the request.
		s.SaveContinuation(snap, SessionReuse{}, outputs...)
	}
}

func (s *SessionStore) GetSession(responseID string) (*SessionSnapshot, bool) {
	data, info, ok := s.get(cacheKey{sessionKind, responseID})
	if !ok {
		return nil, false
	}
	dec := blockDecoder(data)
	var snap SessionSnapshot
	if err := dec.Decode(&snap); err != nil {
		return nil, false
	}
	snap.ResponseID, snap.UpdatedAt, snap.generation = responseID, info.updated, info.generation
	if info.items > 0 {
		snap.HistoryItems = make([]map[string]any, 0, info.items)
	}
	if snap.ToolMeta == nil {
		snap.ToolMeta = NewToolMeta()
	}
	for {
		var item map[string]any
		if err := dec.Decode(&item); err == io.EOF {
			return &snap, true
		} else if err != nil {
			return nil, false
		}
		snap.HistoryItems = append(snap.HistoryItems, item)
	}
}

func (s *SessionStore) SaveReasoning(itemID string, item map[string]any) {
	if s == nil || itemID == "" || len(item) == 0 {
		return
	}
	var w blockWriter
	enc := json.NewEncoder(&w)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(item); err != nil {
		return
	}
	w.flush()
	s.save(cacheKey{reasoningKind, itemID}, w.blocks, nil, SessionReuse{})
}

func (s *SessionStore) GetReasoning(itemID string) (map[string]any, bool) {
	data, _, ok := s.get(cacheKey{reasoningKind, itemID})
	if !ok {
		return nil, false
	}
	var item map[string]any
	if err := blockDecoder(data).Decode(&item); err != nil {
		return nil, false
	}
	return item, true
}

// Consume only the lookup's slice headers, never modifying the block data.
// One reader spans the whole conversation, including multi-block items.
type blockReader [][]byte

func (r *blockReader) Read(p []byte) (int, error) {
	if len(*r) == 0 {
		return 0, io.EOF
	}
	n := 0
	for n < len(p) && len(*r) > 0 {
		block := (*r)[0]
		take := copy(p[n:], block)
		n += take
		if take == len(block) {
			*r = (*r)[1:]
		} else {
			(*r)[0] = block[take:]
		}
	}
	return n, nil
}

func blockDecoder(data [][]byte) *json.Decoder {
	r := blockReader(data)
	dec := json.NewDecoder(&r)
	dec.UseNumber()
	return dec
}
