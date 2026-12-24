package toolbridge

import (
	"strings"
	"testing"
	"time"
)

func TestJSONInputExtractor_ByteByByteAndSurrogates(t *testing.T) {
	raw := `{"meta":{"nested":[1,2]},"input":"*** Begin Patch\n+hello \"world\" \u4e2d\u6587\ud83d\ude80\n*** End Patch","tail":true}`
	want := "*** Begin Patch\n+hello \"world\" 中文🚀\n*** End Patch"

	var ext JSONInputExtractor
	var got strings.Builder
	for i := 0; i < len(raw); i++ {
		got.WriteString(ext.Feed(raw[i : i+1]))
	}
	if got.String() != want {
		t.Fatalf("got %q, want %q", got.String(), want)
	}
}

func TestSessionStore_LRUTTLAndDeepCopy(t *testing.T) {
	s := NewSessionStore(50*time.Millisecond, 2)

	item := map[string]any{"type": "message", "role": "user", "content": "orig"}
	s.SaveSession(&SessionSnapshot{
		ResponseID:   "resp_1",
		Instructions: "sys1",
		HistoryItems: []map[string]any{item},
		ToolMeta:     NewToolMeta(),
	})
	item["content"] = "mutated"

	got1, ok := s.GetSession("resp_1")
	if !ok || got1.HistoryItems[0]["content"] != "orig" {
		t.Fatalf("deep copy failed: ok=%v got=%+v", ok, got1)
	}

	s.SaveSession(&SessionSnapshot{ResponseID: "resp_2"})
	_, _ = s.GetSession("resp_1") // touch resp_1 so resp_2 is LRU
	s.SaveSession(&SessionSnapshot{ResponseID: "resp_3"})

	if _, ok := s.GetSession("resp_2"); ok {
		t.Fatal("expected resp_2 to be evicted")
	}
	if _, ok := s.GetSession("resp_1"); !ok {
		t.Fatal("expected resp_1 to remain")
	}

	s.SaveReasoning("rs_1", map[string]any{"type": "reasoning", "id": "rs_1"})
	if _, ok := s.GetReasoning("rs_1"); !ok {
		t.Fatal("expected rs_1 in cache")
	}
	time.Sleep(70 * time.Millisecond)
	if _, ok := s.GetReasoning("rs_1"); ok {
		t.Fatal("expected rs_1 to expire")
	}
	if _, ok := s.GetSession("resp_3"); ok {
		t.Fatal("expected resp_3 to expire")
	}
}

func TestToolMeta_RewriteFunctionCallItem(t *testing.T) {
	meta := NewToolMeta()
	meta.WrappedCustomTools["sql_tool"] = true
	meta.NamespaceByFlat["git__status"] = NamespaceTarget{Namespace: "git", Name: "status"}
	meta.BuiltinApplyPatch = BuiltinApplyPatchFuncName
	meta.LocalShellFunc = LocalShellFuncName
	meta.ShellFunc = ShellFuncName

	c1 := meta.RewriteFunctionCallItem("id1", "call1", "sql_tool", `{"input":"SELECT 1;"}`, "completed")
	if c1["type"] != "custom_tool_call" || c1["input"] != "SELECT 1;" {
		t.Fatalf("unexpected custom rewrite: %+v", c1)
	}

	c2 := meta.RewriteFunctionCallItem("id2", "call2", "git__status", `{"short":true}`, "completed")
	if c2["type"] != "function_call" || c2["name"] != "status" || c2["namespace"] != "git" {
		t.Fatalf("unexpected namespace rewrite: %+v", c2)
	}

	c3 := meta.RewriteFunctionCallItem("id3", "call3", LocalShellFuncName, `{"command":["ls"]}`, "completed")
	if c3["type"] != "local_shell_call" || c3["action"].(map[string]any)["type"] != "exec" {
		t.Fatalf("unexpected local_shell rewrite: %+v", c3)
	}
}
