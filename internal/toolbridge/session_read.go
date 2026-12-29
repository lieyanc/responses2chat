package toolbridge

import (
	"errors"
	"time"

	"github.com/pierrec/lz4/v4"
)

func unpackMemory(data []byte, size int) ([]byte, error) {
	if len(data) == size {
		return data, nil
	}
	raw := make([]byte, size)
	n, err := lz4.UncompressBlock(data, raw)
	if err != nil || n != size {
		return nil, errors.New("invalid LZ4 session block")
	}
	return raw, nil
}

// Snapshot the buffers under mu, then decompress and decode outside it.
// Only a disk miss in RAM requires a read lock against page reuse.
func (s *SessionStore) get(key cacheKey) ([][]byte, recordInfo, bool) {
	if s == nil || key.id == "" {
		return nil, recordInfo{}, false
	}
	hasReadLock := false
	for {
		s.mu.Lock()
		e := s.entries[key]
		if e == nil || time.Since(e.updated) >= s.ttl {
			s.stats.Misses++
			s.mu.Unlock()
			if hasReadLock {
				s.writer.RUnlock()
			}
			return nil, recordInfo{}, false
		}
		blocks := e.blocks()
		data := make([][]byte, len(blocks))
		tier := hot
		for i, b := range blocks {
			data[i] = b.data
			tier = max(tier, b.tier)
		}
		if tier == cold && !hasReadLock {
			s.mu.Unlock()
			s.writer.RLock()
			hasReadLock = true
			continue // recheck identity, residency and TTL after the lock handoff
		}
		s.sequence++
		e.used = s.sequence
		s.order[key.kind].MoveToFront(e.lru)
		for i := len(blocks) - 1; i >= 0; i-- {
			b := blocks[i]
			if b.tier != cold {
				s.resident[b.tier].MoveToFront(b.lru)
			}
		}
		if tier == hot {
			s.stats.MemoryHits++
		}
		s.mu.Unlock()

		var err error
		if tier != hot {
			for i, b := range blocks {
				if data[i] == nil {
					data[i], err = s.disk.read(b)
				} else {
					data[i], err = unpackMemory(data[i], b.size)
				}
				if err != nil {
					break
				}
			}
		}
		if hasReadLock {
			s.writer.RUnlock()
		}
		if err != nil {
			s.discardUnreadable(e, tier, err)
			return nil, recordInfo{}, false
		}
		if tier != hot {
			s.promote(e, blocks, data, tier)
		}
		return data, e.recordInfo, true
	}
}

func (s *SessionStore) discardUnreadable(e *cacheEntry, tier cacheTier, err error) {
	s.writer.Lock()
	defer s.writer.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if tier == cold {
		s.diskErrorLocked(err)
	}
	s.stats.Misses++
	if s.entries[e.key] == e {
		s.removeLocked(e)
		s.finishLocked(nil)
	}
}

func (s *SessionStore) promote(e *cacheEntry, blocks []*cacheBlock, data [][]byte, tier cacheTier) {
	s.mu.Lock()
	if tier == cold {
		s.stats.DiskHits++
	} else {
		s.stats.MemoryHits++
		s.stats.WarmHits++
	}
	s.mu.Unlock()
	// Promotion is optional. Never queue behind a writer or replace an
	// updated record using bytes from an earlier version.
	if !s.writer.TryLock() {
		return
	}
	defer s.writer.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries[e.key] != e || e.size()+s.indexCost() > s.stats.MaxMemoryBytes {
		return
	}
	promoteWarm := e.size() <= s.stats.MaxHotBytes
	if tier == warm && !promoteWarm {
		return
	}
	for i := len(blocks) - 1; i >= 0; i-- {
		b := blocks[i]
		// Reading one cold item from a long conversation must not turn
		// every warm block back into raw JSON just to recompress it.
		if b.tier == cold || (b.tier == warm && promoteWarm) {
			s.detachLocked(b)
			s.attachLocked(b, hot, data[i])
		}
	}
	s.finishLocked(nil)
}
