package toolbridge

import (
	"container/list"
	"crypto/sha256"
	"log"
	"math"
	"strings"
	"sync"
	"time"
)

type SessionStoreOptions struct {
	TTL            time.Duration
	MaxEntries     int
	MaxMemoryBytes int64
	MaxHotBytes    int64
	MaxDiskBytes   int64
	DiskDir        string
	Logger         *log.Logger
}

type SessionCacheStats struct {
	Sessions       int    `json:"-"`
	Reasonings     int    `json:"-"`
	MemoryBytes    int64  `json:"memory_bytes"`
	MaxMemoryBytes int64  `json:"max_memory_bytes"`
	HotBytes       int64  `json:"hot_bytes"`
	MaxHotBytes    int64  `json:"max_hot_bytes"`
	WarmBytes      int64  `json:"warm_bytes"`
	IndexBytes     int64  `json:"index_bytes"`
	DiskBytes      int64  `json:"disk_bytes"`
	DiskFileBytes  int64  `json:"disk_file_bytes"`
	MaxDiskBytes   int64  `json:"max_disk_bytes"`
	SharedBytes    int64  `json:"shared_bytes"`
	LZ4SavedBytes  int64  `json:"lz4_saved_bytes"`
	ZstdSavedBytes int64  `json:"zstd_saved_bytes"`
	ReusedItems    uint64 `json:"reused_items"`
	MemoryHits     uint64 `json:"memory_hits"`
	WarmHits       uint64 `json:"warm_hits"`
	DiskHits       uint64 `json:"disk_hits"`
	Spills         uint64 `json:"spills"`
	AsyncSpills    uint64 `json:"async_spills"`
	Misses         uint64 `json:"misses"`
	Evictions      uint64 `json:"evictions"`
	Expirations    uint64 `json:"expirations"`
	Rejected       uint64 `json:"rejected"`
	DiskErrors     uint64 `json:"disk_errors"`
}

const (
	sessionKind = iota
	reasoningKind
)

// Budget for keys, pointers, list nodes, hash tables and page metadata
// in addition to the actual capacity of retained byte buffers.
const (
	entryOverhead   = 384
	blockOverhead   = 384
	historyOverhead = 64
)

type cacheKey struct {
	kind int
	id   string
}

type recordInfo struct {
	updated    time.Time
	generation uint64
	items      int
}

type cacheEntry struct {
	recordInfo
	key     cacheKey
	used    uint64
	lru     *list.Element
	expiry  *list.Element
	header  []*cacheBlock // session metadata or a standalone reasoning item
	history *historyNode
}

// An immutable, backwards-linked history. Each entry or following node
// owns one reference to the preceding node, regardless of prefix length.
// No lookup depends on a parent response ID remaining in the cache.
type historyNode struct {
	prev  *historyNode
	block *cacheBlock
	refs  int
	items int
	count int
	bytes int64
}

func (e *cacheEntry) cost() int64 {
	return int64(entryOverhead + len(e.key.id) + 8*len(e.header))
}

func (e *cacheEntry) size() int64 {
	var n int64
	for _, b := range e.header {
		n += int64(b.size)
	}
	if e.history != nil {
		n += e.history.bytes
	}
	return n
}

// Only reads and exceptional oversized admissions need a flat view.
func (e *cacheEntry) blocks() []*cacheBlock {
	if e.history == nil {
		return e.header
	}
	out := make([]*cacheBlock, len(e.header)+e.history.count)
	copy(out, e.header)
	for h := e.history; h != nil; h = h.prev {
		out[len(e.header)+h.count-1] = h.block
	}
	return out
}

type cacheTier uint8

const (
	hot cacheTier = iota
	warm
	cold
)

// A block has one owner tier at a time. Its hash and size always describe
// the uncompressed JSON. Published buffers are never modified in place.
type cacheBlock struct {
	hash [sha256.Size]byte
	refs int
	size int
	tier cacheTier
	data []byte
	lru  *list.Element
	slot diskSlot
}

type SessionStore struct {
	// writer protects ownership changes and disk page reuse. Concurrent
	// disk reads take a shared lock. RAM hits only need mu to snapshot
	// immutable buffers. Never acquire writer with mu held.
	writer sync.RWMutex
	mu     sync.Mutex
	closed bool
	ttl    time.Duration
	limits [2]int
	logger *log.Logger

	entries  map[cacheKey]*cacheEntry
	order    [2]list.List
	sequence uint64
	expiry   list.List // oldest save first, independent of reads
	timer    *time.Timer

	blocks       map[[sha256.Size]byte]*cacheBlock
	resident     [2]list.List // hot and warm, most recent first
	dataBytes    [2]int64
	indexBytes   int64
	logicalBytes int64
	uniqueBytes  int64
	disk         spillFile
	draining     chan struct{}
	stats        SessionCacheStats
}

// NewSessionStore retains the memory-only constructor for embedded callers.
func NewSessionStore(ttl time.Duration, maxEntries int) *SessionStore {
	return NewSessionStoreWithOptions(SessionStoreOptions{TTL: ttl, MaxEntries: maxEntries})
}

func NewSessionStoreWithOptions(opts SessionStoreOptions) *SessionStore {
	if opts.TTL <= 0 {
		opts.TTL = 2 * time.Hour
	}
	if opts.MaxEntries <= 0 {
		opts.MaxEntries = 4096
	}
	if opts.MaxMemoryBytes <= 0 {
		opts.MaxMemoryBytes = 128 << 20
	}
	if opts.MaxHotBytes <= 0 {
		opts.MaxHotBytes = opts.MaxMemoryBytes / 4
	}
	if opts.Logger == nil {
		opts.Logger = log.Default()
	}
	s := &SessionStore{
		ttl:     opts.TTL,
		limits:  [2]int{opts.MaxEntries, min(opts.MaxEntries, math.MaxInt/4) * 4},
		entries: make(map[cacheKey]*cacheEntry),
		blocks:  make(map[[sha256.Size]byte]*cacheBlock),
		logger:  opts.Logger,
	}
	s.stats.MaxMemoryBytes = opts.MaxMemoryBytes
	s.stats.MaxHotBytes = min(opts.MaxHotBytes, opts.MaxMemoryBytes)
	if opts.MaxDiskBytes > 0 {
		if err := s.disk.open(opts.DiskDir, opts.MaxDiskBytes); err != nil {
			s.stats.DiskErrors++
			s.logger.Printf("session cache: disk unavailable, using bounded memory only: %v", err)
		} else {
			s.stats.MaxDiskBytes = opts.MaxDiskBytes
		}
	}
	return s
}

// save returns false only when the caller must retry without a stale hint.
func (s *SessionStore) save(key cacheKey, header, history []encodedBlock, reuse SessionReuse) bool {
	s.writer.Lock()
	defer s.writer.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return true
	}
	now := time.Now()
	s.expireLocked(now)
	e := &cacheEntry{key: cacheKey{key.kind, strings.Clone(key.id)}}
	if reuse.header || reuse.prefix > 0 {
		parent := s.entries[cacheKey{sessionKind, reuse.id}]
		if parent == nil || parent.generation != reuse.generation || reuse.prefix > parent.items {
			s.finishLocked(nil)
			return false
		}
		if reuse.header {
			e.header = parent.header
			for _, b := range e.header {
				b.refs++
			}
		}
		if reuse.prefix > 0 {
			h := parent.history
			for h.items > reuse.prefix {
				h = h.prev
			}
			h.refs++
			e.history = h
		}
	}
	if !reuse.header {
		e.header = make([]*cacheBlock, len(header))
		for i, part := range header {
			e.header[i] = s.internLocked(part)
		}
	}
	for _, part := range history {
		b := s.internLocked(part)
		h := &historyNode{prev: e.history, block: b, refs: 1, count: 1, bytes: int64(b.size)}
		if h.prev != nil {
			h.count += h.prev.count
			h.items = h.prev.items
			h.bytes += h.prev.bytes
		}
		if part.first {
			h.items++
		}
		e.history = h
		s.indexBytes += historyOverhead
	}
	// Keep shared instructions and tool definitions ahead of the history
	// tail when cooling multiple blocks from the same snapshot.
	for _, b := range e.header {
		if b.tier != cold {
			s.resident[b.tier].MoveToFront(b.lru)
		}
	}
	// Link the new history before dropping the old one, even for same-ID
	// replacements and max_entries=1.
	if old := s.entries[key]; old != nil {
		s.removeLocked(old)
	}
	s.sequence++
	e.recordInfo = recordInfo{updated: now, generation: s.sequence}
	if e.history != nil {
		e.items = e.history.items
	}
	e.used = s.sequence
	s.indexBytes += e.cost()
	s.logicalBytes += e.size()
	s.entries[e.key] = e
	e.lru = s.order[key.kind].PushFront(e)
	e.expiry = s.expiry.PushBack(e)
	s.finishLocked(e)
	if s.entries[key] == e {
		s.stats.ReusedItems += uint64(reuse.prefix)
	}
	return true
}

func (s *SessionStore) internLocked(part encodedBlock) *cacheBlock {
	if b := s.blocks[part.hash]; b != nil {
		b.refs++
		if b.tier != cold {
			s.resident[b.tier].MoveToFront(b.lru)
		}
		return b
	}
	b := &cacheBlock{hash: part.hash, size: len(part.data), refs: 1}
	s.blocks[b.hash] = b
	s.indexBytes += blockOverhead
	s.uniqueBytes += int64(b.size)
	s.attachLocked(b, hot, part.data)
	return b
}

func (s *SessionStore) releaseBlockLocked(b *cacheBlock) {
	b.refs--
	if b.refs > 0 {
		return
	}
	delete(s.blocks, b.hash)
	s.uniqueBytes -= int64(b.size)
	s.indexBytes -= blockOverhead
	s.detachLocked(b)
}

func (s *SessionStore) removeLocked(e *cacheEntry) {
	delete(s.entries, e.key)
	s.order[e.key.kind].Remove(e.lru)
	s.expiry.Remove(e.expiry)
	s.indexBytes -= e.cost()
	s.logicalBytes -= e.size()
	for _, b := range e.header {
		s.releaseBlockLocked(b)
	}
	for h := e.history; h != nil; h = h.prev {
		h.refs--
		if h.refs > 0 {
			break
		}
		s.indexBytes -= historyOverhead
		s.releaseBlockLocked(h.block)
	}
}

func (s *SessionStore) evictLocked(e *cacheEntry) {
	s.stats.Evictions++
	s.removeLocked(e)
}

func (s *SessionStore) oldestLocked() *cacheEntry {
	var oldest *cacheEntry
	for i := range s.order {
		if el := s.order[i].Back(); el != nil {
			if e := el.Value.(*cacheEntry); oldest == nil || e.used < oldest.used {
				oldest = e
			}
		}
	}
	return oldest
}

func (s *SessionStore) diskErrorLocked(err error) {
	s.stats.DiskErrors++
	if s.stats.DiskErrors == 1 {
		s.logger.Printf("session cache: disk I/O failed, affected entries may be evicted: %v", err)
	}
}

func (s *SessionStore) expireLocked(now time.Time) {
	for s.expiry.Len() > 0 {
		e := s.expiry.Front().Value.(*cacheEntry)
		if now.Sub(e.updated) < s.ttl {
			break
		}
		s.removeLocked(e)
		s.stats.Expirations++
	}
}

func (s *SessionStore) expire() {
	s.writer.Lock()
	defer s.writer.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.expireLocked(time.Now())
		s.finishLocked(nil)
	}
}

// Exactly one timer per active store. Reads never change the expiry order.
func (s *SessionStore) armTimerLocked() {
	if first := s.expiry.Front(); first != nil {
		delay := time.Until(first.Value.(*cacheEntry).updated.Add(s.ttl))
		if s.timer == nil {
			s.timer = time.AfterFunc(delay, s.expire)
		} else {
			s.timer.Reset(delay)
		}
	} else if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
		// Drop the high-water allocations of both maps after idle expiry.
		s.entries = make(map[cacheKey]*cacheEntry)
		s.blocks = make(map[[sha256.Size]byte]*cacheBlock)
	}
}

func (s *SessionStore) Usage() SessionCacheStats {
	if s == nil {
		return SessionCacheStats{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

func (s *SessionStore) Stats() (sessions int, reasonings int) {
	st := s.Usage()
	return st.Sessions, st.Reasonings
}

// Close stops cleanup and spill work and releases the temporary file.
func (s *SessionStore) Close() error {
	if s == nil {
		return nil
	}
	s.writer.Lock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.writer.Unlock()
		return nil
	}
	s.closed = true
	if s.timer != nil {
		s.timer.Stop()
	}
	done := s.draining
	s.entries, s.blocks = nil, nil
	s.order, s.resident = [2]list.List{}, [2]list.List{}
	s.expiry.Init()
	s.stats = SessionCacheStats{}
	s.mu.Unlock()
	err := s.disk.close()
	s.writer.Unlock()
	if done != nil {
		<-done
	}
	return err
}
