package toolbridge

import (
	"bytes"
	"sync"

	"github.com/pierrec/lz4/v4"
)

// Codec scratch is transient. No cache record ever points into it.
type lz4Workspace struct {
	encoder lz4.Compressor
	output  [blockSize]byte
}

var lz4Workspaces = sync.Pool{New: func() any { return new(lz4Workspace) }}

func packMemory(raw []byte) []byte {
	if len(raw) < 256 {
		return raw
	}
	w := lz4Workspaces.Get().(*lz4Workspace)
	defer lz4Workspaces.Put(w)
	n, err := w.encoder.CompressBlock(raw, w.output[:len(raw)])
	if err != nil || n == 0 || n > len(raw)-len(raw)/8 {
		return raw
	}
	return bytes.Clone(w.output[:n])
}

func (s *SessionStore) attachLocked(b *cacheBlock, tier cacheTier, data []byte) {
	b.tier = tier
	b.data = data
	b.lru = s.resident[tier].PushFront(b)
	s.dataBytes[tier] += int64(cap(data))
	s.stats.LZ4SavedBytes += int64(b.size - len(data))
}

func (s *SessionStore) detachLocked(b *cacheBlock) {
	if b.tier == cold {
		s.stats.ZstdSavedBytes -= int64(b.size - b.slot.length)
		s.disk.release(b.slot)
		b.slot = diskSlot{}
		return
	}
	s.dataBytes[b.tier] -= int64(cap(b.data))
	s.stats.LZ4SavedBytes -= int64(b.size - len(b.data))
	s.resident[b.tier].Remove(b.lru)
	b.data, b.lru = nil, nil
}

func (s *SessionStore) indexCost() int64 {
	// The free page stack is released as soon as the spill file empties.
	if s.disk.used() == 0 {
		return s.indexBytes
	}
	return s.indexBytes + int64(cap(s.disk.free))*8
}

func (s *SessionStore) memoryCost() int64 {
	return s.indexCost() + s.dataBytes[hot] + s.dataBytes[warm]
}

// Preserve an uncompressed working set. Incompressible blocks enter the
// warm LRU as raw buffers, so we only try LZ4 once per demotion.
func (s *SessionStore) coolLocked() {
	target := min(s.stats.MaxHotBytes, max(0, s.stats.MaxMemoryBytes-s.indexCost()))
	for s.dataBytes[hot] > target {
		b := s.resident[hot].Back().Value.(*cacheBlock)
		s.mu.Unlock()
		data := packMemory(b.data)
		s.mu.Lock()
		s.detachLocked(b)
		s.attachLocked(b, warm, data)
	}
}

// An oversized insert must not evict useful records just to discover it
// cannot fit even in an empty store. Only the exceptional oversized path
// walks the retained prefix or estimates compressed disk allocations.
func (s *SessionStore) admissionLocked(e *cacheEntry) (fits, needsDisk bool) {
	maxMem := s.stats.MaxMemoryBytes
	count := 0
	if e.history != nil {
		count = e.history.count
	}
	index := e.cost() + int64(count)*historyOverhead
	if index+int64(count+len(e.header))*blockOverhead+e.size() <= maxMem {
		return true, false
	}
	seen := make(map[*cacheBlock]bool)
	var data int64
	var diskUpper int64
	blocks := e.blocks()
	for _, b := range blocks {
		if seen[b] {
			continue
		}
		seen[b] = true
		index += blockOverhead
		data += int64(cap(b.data))
		diskUpper += int64((b.size + pageSize - 1) / pageSize * pageSize)
	}
	if index > maxMem {
		return false, false
	}
	if index+data <= maxMem {
		return true, false
	}
	if s.disk.limit < pageSize {
		return false, false
	}
	if diskUpper <= s.disk.limit {
		return true, true
	}

	// Near the combined limit, count partially occupied small pages once
	// per size class. Existing disk blocks already have a stored length.
	s.mu.Unlock()
	defer s.mu.Lock()
	var needed int64
	var small [4]int
	for i := len(blocks) - 1; i >= 0; i-- {
		b := blocks[i]
		if !seen[b] {
			continue
		}
		delete(seen, b)
		length := b.slot.length
		if b.tier != cold {
			if index+data <= maxMem {
				continue
			}
			raw, err := unpackMemory(b.data, b.size)
			if err != nil {
				return false, false
			}
			length = len(s.disk.pack(raw))
			data -= int64(cap(b.data))
		}
		size := diskSize(length)
		if size >= pageSize {
			needed += int64(size)
		} else {
			class := slotClass(size)
			if small[class]%(pageSize/size) == 0 {
				needed += pageSize
			}
			small[class]++
		}
		if needed > s.disk.limit {
			return false, false
		}
	}
	return true, true
}

// The writer prevents page reuse and ownership changes across I/O. RAM
// lookups and health checks can still proceed while the disk is busy.
func (s *SessionStore) spillLocked(b *cacheBlock, background bool) (bool, error) {
	s.mu.Unlock()
	raw, err := unpackMemory(b.data, b.size)
	if err != nil {
		s.mu.Lock()
		return false, err
	}
	payload := s.disk.pack(raw)
	s.mu.Lock()
	for !s.disk.canFit(len(payload)) {
		if background {
			return false, nil
		}
		s.evictLocked(s.oldestLocked())
		if b.refs == 0 || s.memoryCost() <= s.stats.MaxMemoryBytes {
			return false, nil
		}
	}
	s.mu.Unlock()
	slot, err := s.disk.write(payload)
	s.mu.Lock()
	if err != nil {
		return false, err
	}
	s.detachLocked(b)
	b.tier, b.slot = cold, slot
	s.stats.ZstdSavedBytes += int64(b.size - slot.length)
	s.stats.Spills++
	if background {
		s.stats.AsyncSpills++
	}
	return true, nil
}

func (s *SessionStore) balanceLocked(incoming *cacheEntry) {
	s.coolLocked()
	var requiresDisk bool
	if incoming != nil && s.memoryCost() > s.stats.MaxMemoryBytes {
		fits, required := s.admissionLocked(incoming)
		if !fits {
			s.removeLocked(incoming)
			s.stats.Rejected++
			incoming = nil
		} else if required {
			requiresDisk = true
			// Prefer spilling this record's own blocks first.
			for _, b := range incoming.blocks() {
				if b.tier == warm {
					s.resident[warm].MoveToBack(b.lru)
				}
			}
		}
	}
	if incoming != nil && !requiresDisk {
		s.enforceCountLocked(incoming.key.kind)
	}
	canSpill := s.disk.limit >= pageSize
	for {
		if s.memoryCost() <= s.stats.MaxMemoryBytes {
			if !requiresDisk {
				return
			}
			// Delay count eviction until the necessary write succeeded.
			// Releasing disk pages can grow the free page index.
			s.enforceCountLocked(incoming.key.kind)
			requiresDisk = false
			continue
		}
		if canSpill && s.indexCost() <= s.stats.MaxMemoryBytes && s.resident[warm].Len() > 0 {
			b := s.resident[warm].Back().Value.(*cacheBlock)
			_, err := s.spillLocked(b, false)
			if err != nil {
				s.diskErrorLocked(err)
				canSpill = false
				if requiresDisk && s.entries[incoming.key] == incoming {
					s.removeLocked(incoming)
					s.stats.Rejected++
				}
			}
			continue
		}
		s.evictLocked(s.oldestLocked())
	}
}

func (s *SessionStore) enforceCountLocked(kind int) {
	order := &s.order[kind]
	if order.Len() > s.limits[kind] {
		s.evictLocked(order.Back().Value.(*cacheEntry))
	}
}

func (s *SessionStore) publishLocked() {
	s.stats.Sessions = s.order[sessionKind].Len()
	s.stats.Reasonings = s.order[reasoningKind].Len()
	s.stats.MemoryBytes = s.memoryCost()
	s.stats.IndexBytes = s.indexCost()
	s.stats.HotBytes = s.dataBytes[hot]
	s.stats.WarmBytes = s.dataBytes[warm]
	s.stats.DiskBytes = s.disk.used()
	s.stats.DiskFileBytes = s.disk.next
	s.stats.SharedBytes = s.logicalBytes - s.uniqueBytes
}

func (s *SessionStore) finishLocked(incoming *cacheEntry) {
	s.balanceLocked(incoming)
	if s.disk.next > 0 && s.disk.used() == 0 {
		s.mu.Unlock()
		err := s.disk.trimEmpty()
		s.mu.Lock()
		if err != nil {
			s.diskErrorLocked(err)
		}
	}
	s.publishLocked()
	s.armTimerLocked()
	if s.draining == nil && s.shouldDrainLocked() {
		s.draining = make(chan struct{})
		go s.drain()
	}
}

func (s *SessionStore) shouldDrainLocked() bool {
	reserve := min(s.stats.MaxMemoryBytes/16, 8<<20)
	return !s.closed && s.disk.limit-s.disk.used() >= pageSize && s.resident[warm].Len() > 0 &&
		s.memoryCost() > s.stats.MaxMemoryBytes-reserve
}

// A single coalesced worker selects the next victim from the charged warm
// LRU, with no queue of copied payloads. Yield the writer lock between
// blocks. Only foreground pressure at the hard cap may evict records.
func (s *SessionStore) drain() {
	for {
		s.writer.Lock()
		s.mu.Lock()
		more := false
		if s.shouldDrainLocked() {
			b := s.resident[warm].Back().Value.(*cacheBlock)
			moved, err := s.spillLocked(b, true)
			if err != nil {
				s.diskErrorLocked(err)
			}
			s.publishLocked()
			more = moved && s.shouldDrainLocked()
		}
		if !more {
			close(s.draining)
			s.draining = nil
		}
		s.mu.Unlock()
		s.writer.Unlock()
		if !more {
			return
		}
	}
}
