package toolbridge

import (
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// Base64-like payloads exercise the raw fallback and real disk pressure.
func cacheTestText(seed, size int) string {
	random := rand.New(rand.NewPCG(uint64(seed), 7))
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+/"
	data := make([]byte, size)
	for i := range data {
		data[i] = alphabet[random.IntN(len(alphabet))]
	}
	return string(data)
}

func TestSessionStoreSpillPromotionAndSharedLRU(t *testing.T) {
	s := NewSessionStoreWithOptions(SessionStoreOptions{
		MaxMemoryBytes: 12 << 10, MaxDiskBytes: 8 << 10, DiskDir: t.TempDir(),
	})
	defer s.Close()

	message := cacheTestText(1, 6<<10)
	reasoning := cacheTestText(2, 6<<10)
	s.SaveSession(&SessionSnapshot{ResponseID: "a", HistoryItems: []map[string]any{{"text": message}}})
	s.SaveReasoning("b", map[string]any{"text": reasoning})
	if st := s.Usage(); st.DiskBytes == 0 || st.MemoryBytes > st.MaxMemoryBytes || st.Evictions != 0 {
		t.Fatalf("expected spill without eviction: %+v", st)
	}

	got, ok := s.GetSession("a")
	if !ok || got.HistoryItems[0]["text"] != message {
		t.Fatal("lost cold session")
	}
	got.HistoryItems[0]["text"] = "changed"
	if got, ok = s.GetSession("a"); !ok || got.HistoryItems[0]["text"] != message || s.Usage().MemoryHits != 1 {
		t.Fatal("promotion did not preserve an isolated copy")
	}
	if got, ok := s.GetReasoning("b"); !ok || got["text"] != reasoning {
		t.Fatal("lost cold reasoning")
	}
	// Both tiers are full. The session is now the least recently used.
	s.SaveReasoning("c", map[string]any{"text": cacheTestText(3, 6<<10)})
	if _, ok := s.GetSession("a"); ok {
		t.Fatal("expected the older session to be evicted")
	}
	if got, ok := s.GetReasoning("b"); !ok || got["text"] != reasoning {
		t.Fatal("recently used reasoning was evicted")
	}
	st := s.Usage()
	info, err := s.disk.file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if st.Evictions != 1 || st.DiskHits < 3 || st.MemoryBytes > st.MaxMemoryBytes || st.DiskBytes > st.MaxDiskBytes || info.Size() > st.MaxDiskBytes {
		t.Fatalf("limits not respected after swapping: %+v, file size %d", st, info.Size())
	}
	s.SaveReasoning("c", map[string]any{"text": "replacement"})
	if got, ok := s.GetReasoning("c"); !ok || got["text"] != "replacement" || s.Usage().DiskBytes != 0 {
		t.Fatal("replacement did not reclaim the old disk record")
	}
}

func TestSessionStoreSharesHistoryAfterParentEviction(t *testing.T) {
	s := NewSessionStoreWithOptions(SessionStoreOptions{MaxEntries: 16, MaxMemoryBytes: 1 << 20})
	defer s.Close()
	snap := &SessionSnapshot{
		ToolMeta:       NewToolMeta(),
		EffectiveTools: []map[string]any{{"name": "search", "description": strings.Repeat("x", 16<<10)}},
	}
	for turn := range 17 {
		prev, _ := s.GetSession(snap.ResponseID)
		snap.ResponseID = fmt.Sprintf("turn-%d", turn)
		snap.HistoryItems = append(snap.HistoryItems, map[string]any{"text": strings.Repeat(string(rune('a'+turn)), 24<<10)})
		s.SaveContinuation(snap, prev.ReuseFor(snap))
	}

	// These snapshots exceed 3 MiB if every turn owns a separate history.
	st := s.Usage()
	if st.Sessions != 16 || st.MemoryBytes > 1<<20 || st.SharedBytes < 2<<20 || st.DiskBytes != 0 || st.ReusedItems < 100 || st.LZ4SavedBytes == 0 {
		t.Fatalf("history was not shared within the memory budget: %+v", st)
	}
	if _, ok := s.GetSession("turn-0"); ok {
		t.Fatal("expected the oldest turn to be evicted")
	}
	got, ok := s.GetSession("turn-16")
	if !ok || len(got.HistoryItems) != 17 || got.HistoryItems[0]["text"] != snap.HistoryItems[0]["text"] || got.EffectiveTools[0]["name"] != "search" {
		t.Fatal("evicting the parent broke the continuation")
	}
	t.Logf("16 live turns: %+v", st)
}

func TestSessionStoreIdleExpiry(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		s := NewSessionStoreWithOptions(SessionStoreOptions{
			TTL: time.Hour, MaxMemoryBytes: 4096, MaxDiskBytes: 32 << 10, DiskDir: dir,
		})
		defer s.Close()
		s.SaveReasoning("r", map[string]any{"text": cacheTestText(4, 9000)})
		s.SaveSession(&SessionSnapshot{ResponseID: "s"})
		time.Sleep(45 * time.Minute)
		if _, ok := s.GetReasoning("r"); !ok || s.Usage().DiskBytes == 0 {
			t.Fatal("expected a live disk-backed record")
		}
		time.Sleep(16 * time.Minute)
		synctest.Wait()
		if st := s.Usage(); st.Expirations != 2 || st.MemoryBytes != 0 || st.DiskBytes != 0 || st.DiskFileBytes != 0 {
			t.Fatalf("idle expiry did not release both tiers: %+v", st)
		}
	})
}

func TestSessionStoreFailureAndOversizedRecord(t *testing.T) {
	dir := t.TempDir()
	opts := SessionStoreOptions{
		MaxMemoryBytes: 4096, MaxDiskBytes: 16 << 10, DiskDir: dir, Logger: log.New(io.Discard, "", 0),
	}
	s := NewSessionStoreWithOptions(opts)
	defer s.Close()
	s.SaveSession(&SessionSnapshot{ResponseID: "keep"})
	s.SaveReasoning("too-big", map[string]any{"text": cacheTestText(5, 64<<10)})
	if _, ok := s.GetSession("keep"); !ok || s.Usage().Rejected != 1 {
		t.Fatal("oversized insert flushed a valid session")
	}
	s.SaveReasoning("cold", map[string]any{"text": cacheTestText(4, 9000)})
	if err := s.disk.file.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.GetReasoning("cold"); ok || s.Usage().DiskErrors == 0 {
		t.Fatal("truncated data should be a cache miss")
	}
	if err := s.disk.file.Close(); err != nil {
		t.Fatal(err)
	}
	s.SaveReasoning("write-failure", map[string]any{"text": cacheTestText(6, 9000)})
	if _, ok := s.GetSession("keep"); !ok || s.Usage().Reasonings != 0 {
		t.Fatal("a failed disk write displaced an existing session")
	}

	opts.DiskDir = filepath.Join(dir, "regular-file")
	if err := os.WriteFile(opts.DiskDir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	fallback := NewSessionStoreWithOptions(opts)
	defer fallback.Close()
	fallback.SaveReasoning("r", map[string]any{"text": "small"})
	fallback.SaveReasoning("r", map[string]any{"text": cacheTestText(4, 9000)})
	if _, ok := fallback.GetReasoning("r"); ok || fallback.Usage().MaxDiskBytes != 0 || fallback.Usage().DiskErrors != 1 {
		t.Fatal("unavailable disk left stale data or unbounded memory")
	}
}

func TestSessionStoreConcurrentSpill(t *testing.T) {
	s := NewSessionStoreWithOptions(SessionStoreOptions{
		MaxMemoryBytes: 16 << 10, MaxDiskBytes: 128 << 10, DiskDir: t.TempDir(),
	})
	defer s.Close()
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Go(func() {
			id := fmt.Sprint(worker)
			for turn := range 8 {
				data := fmt.Sprintf("%s/%d/%s", id, turn, cacheTestText(worker*10+turn, 8000))
				s.SaveReasoning(id, map[string]any{"text": data})
				if got, ok := s.GetReasoning(id); !ok || got["text"] != data {
					t.Errorf("lost concurrent write for worker %s turn %d", id, turn)
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestSessionStoreContinuationAcrossEditsAndReplacement(t *testing.T) {
	s := NewSessionStore(time.Hour, 2)
	defer s.Close()
	prefix := strings.Repeat("多块历史", 6000)
	s.SaveSession(&SessionSnapshot{ResponseID: "root", Instructions: "old", HistoryItems: []map[string]any{
		{"text": prefix}, {"type": "message", "id": "raw", "text": "tail"},
	}})
	parent, ok := s.GetSession("root")
	if !ok {
		t.Fatal("missing root")
	}
	child := &SessionSnapshot{ResponseID: "child", Instructions: "new", HistoryItems: []map[string]any{
		{"text": prefix}, {"type": "message", "text": "normalized"},
	}}
	output := map[string]any{"text": "next"}
	hint := parent.ReuseFor(child)
	s.SaveContinuation(child, hint, output)
	if st := s.Usage(); st.ReusedItems != 1 {
		t.Fatalf("expected only the unchanged prefix to be reused: %+v", st)
	}
	s.SaveSession(&SessionSnapshot{ResponseID: "root", HistoryItems: []map[string]any{{"text": "replaced"}}})
	// This response was in flight during replacement. It must not pick up
	// the other branch's history, even though the response ID is identical.
	child.ResponseID = "branch"
	if _, ok := s.GetSession("child"); !ok {
		t.Fatal("lost child")
	}
	s.SaveContinuation(child, hint, output)
	for _, id := range []string{"child", "branch"} {
		got, ok := s.GetSession(id)
		if !ok || got.Instructions != "new" || len(got.HistoryItems) != 3 || got.HistoryItems[0]["text"] != prefix ||
			got.HistoryItems[1]["id"] != nil || got.HistoryItems[1]["text"] != "normalized" || got.HistoryItems[2]["text"] != "next" {
			t.Fatalf("invalid continuation for %s: %+v", id, got)
		}
	}
}

func TestSessionStoreZstdAndSharedPages(t *testing.T) {
	s := NewSessionStoreWithOptions(SessionStoreOptions{
		MaxMemoryBytes: 2600, MaxDiskBytes: pageSize, DiskDir: t.TempDir(),
	})
	defer s.Close()
	// Both codecs save space, but the warm representation still exceeds
	// the RAM budget. Only the Zstd form fits into a single disk page.
	text := strings.Repeat(cacheTestText(19, 3000), 8)
	s.SaveReasoning("large", map[string]any{"text": text})
	if got, ok := s.GetReasoning("large"); !ok || got["text"] != text || s.Usage().ZstdSavedBytes < 16<<10 {
		t.Fatalf("compressed disk round trip failed: %+v", s.Usage())
	}

	small := NewSessionStoreWithOptions(SessionStoreOptions{
		MaxMemoryBytes: 6700, MaxDiskBytes: pageSize, DiskDir: t.TempDir(),
	})
	defer small.Close()
	for i := range 8 {
		small.SaveReasoning(fmt.Sprint(i), map[string]any{"text": cacheTestText(i, 180)})
	}
	if st := small.Usage(); st.Spills < 4 || st.DiskBytes != pageSize || st.Evictions != 0 {
		t.Fatalf("small records did not share a single page: %+v", st)
	}
	for i := range 8 {
		if got, ok := small.GetReasoning(fmt.Sprint(i)); !ok || got["text"] != cacheTestText(i, 180) {
			t.Fatalf("lost record %d during slot reuse: %+v", i, small.Usage())
		}
	}
}

func TestSessionStoreBackgroundSpillAndClose(t *testing.T) {
	s := NewSessionStoreWithOptions(SessionStoreOptions{
		MaxMemoryBytes: 34 << 10, MaxDiskBytes: 64 << 10, DiskDir: t.TempDir(),
	})
	defer s.Close()
	// Just below the hard cap. No foreground spill is necessary.
	text := cacheTestText(8, 32<<10-64)
	s.SaveReasoning("r", map[string]any{"text": text})
	s.mu.Lock()
	done := s.draining
	s.mu.Unlock()
	if done != nil {
		<-done
	}
	if st := s.Usage(); st.AsyncSpills == 0 || st.MemoryBytes > st.MaxMemoryBytes || st.DiskBytes > st.MaxDiskBytes {
		t.Fatalf("background spill failed: %+v", st)
	}
	if got, ok := s.GetReasoning("r"); !ok || got["text"] != text {
		t.Fatal("lost asynchronously spilled record")
	}
	// The read may have triggered another drain.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.GetReasoning("r"); ok {
		t.Fatal("closed store returned data")
	}
}
