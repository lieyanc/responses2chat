package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lieyan/responses2chat/internal/toolbridge"
)

func TestDeepSeekMode_StatefulPreviousResponseIDAndReasoning(t *testing.T) {
	var turn atomic.Int32
	var mu sync.Mutex
	var turn2Body map[string]any
	var turn3Body map[string]any

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			t.Errorf("unexpected upstream path = %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Header.Get("Authorization") != "Bearer sk-deepseek-managed" {
			t.Errorf("authorization header not forwarded: %q", r.Header.Get("Authorization"))
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch turn.Add(1) {
		case 1:
			if body["model"] != "deepseek-flash" {
				t.Errorf("turn1 model = %v, want deepseek-flash", body["model"])
			}
			if _, hasStore := body["store"]; hasStore {
				t.Errorf("turn1 should strip store")
			}
			rm, _ := body["reasoning"].(map[string]any)
			if rm["effort"] != "max" {
				t.Errorf("turn1 reasoning.effort = %v, want max", rm["effort"])
			}
			tools := body["tools"].([]any)
			t0 := tools[0].(map[string]any)
			if t0["type"] != "custom" || t0["name"] != "apply_patch" {
				t.Errorf("turn1 expected native apply_patch, got %+v", t0)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     "resp_ds_1",
				"object": "response",
				"model":  "deepseek-flash",
				"status": "completed",
				"output": []any{
					map[string]any{
						"type": "reasoning",
						"id":   "rs_1",
						"content": []any{
							map[string]any{"type": "reasoning_text", "text": "Inspecting main.go before patch."},
						},
					},
					map[string]any{
						"type":    "custom_tool_call",
						"id":      "ctc_1",
						"call_id": "call_p1",
						"name":    "apply_patch",
						"input":   "*** Begin Patch\n*** Update File: main.go\n*** End Patch",
					},
				},
			})
		case 2:
			mu.Lock()
			turn2Body = body
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     "resp_ds_2",
				"object": "response",
				"model":  "deepseek-flash",
				"status": "completed",
				"output": []any{
					map[string]any{
						"type": "message",
						"id":   "msg_2",
						"role": "assistant",
						"content": []any{
							map[string]any{"type": "output_text", "text": "Done."},
						},
					},
				},
			})
		case 3:
			mu.Lock()
			turn3Body = body
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     "resp_ds_3",
				"object": "response",
				"model":  "deepseek-flash",
				"status": "completed",
				"output": []any{},
			})
		}
	}))
	defer upstream.Close()

	store := toolbridge.NewSessionStoreWithOptions(toolbridge.SessionStoreOptions{
		MaxMemoryBytes: 8 << 10,
		MaxDiskBytes:   64 << 10,
		DiskDir:        t.TempDir(),
	})
	defer store.Close()
	// Passing upstream.URL + "/v1" verifies DeepSeekRootURL trims trailing /v1.
	handler, err := New(Config{
		UpstreamURL:  upstream.URL + "/v1",
		UpstreamMode: ModeDeepSeekResponses,
		DeepSeek: DeepSeekConfig{
			TargetModel:          "deepseek-flash",
			RestoreResponseModel: true,
			MapWebSearch:         true,
			EnableReadURL:        true,
			ConflictStrategy:     "auto",
			SessionStore:         store,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	post := func(payload map[string]any) map[string]any {
		b, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer sk-deepseek-managed")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	// Force disk-backed history with a payload that resists LZ4.
	rng := rand.New(rand.NewPCG(42, 17))
	text := make([]byte, 12<<10)
	for i := range text {
		text[i] = 'a' + byte(rng.IntN(26))
	}
	// Turn 1
	r1 := post(map[string]any{
		"model":        "gpt-5.3-codex",
		"instructions": "You are Codex.",
		"input":        string(text),
		"store":        false,
		"include":      []any{"reasoning.encrypted_content"},
		"reasoning":    map[string]any{"effort": "xhigh", "summary": "auto"},
		"tools": []any{
			map[string]any{
				"type":   "custom",
				"name":   "apply_patch",
				"format": map[string]any{"type": "grammar", "syntax": "lark", "definition": "start: /.+/"},
			},
		},
	})
	if r1["model"] != "gpt-5.3-codex" {
		t.Fatalf("turn1 model = %v, want gpt-5.3-codex", r1["model"])
	}

	// Turn 2 (previous_response_id continuation)
	r2 := post(map[string]any{
		"model":                "gpt-5.3-codex",
		"previous_response_id": "resp_ds_1",
		"input": []any{
			map[string]any{"type": "custom_tool_call_output", "call_id": "call_p1", "output": "ok"},
		},
	})
	if r2["model"] != "gpt-5.3-codex" || r2["previous_response_id"] != "resp_ds_1" {
		t.Fatalf("turn2 response = %+v", r2)
	}
	if usage := store.Usage(); usage.DiskHits == 0 || usage.Reasonings != 1 || usage.ReusedItems == 0 {
		t.Fatalf("expected disk continuation and one reasoning record per ID: %+v", usage)
	}
	mu.Lock()
	b2 := turn2Body
	mu.Unlock()
	if b2["instructions"] != "You are Codex." {
		t.Fatalf("turn2 did not inherit instructions: %+v", b2)
	}
	if tools, _ := b2["tools"].([]any); len(tools) != 1 || tools[0].(map[string]any)["name"] != "apply_patch" {
		t.Fatalf("turn2 did not inherit tools: %+v", tools)
	}
	if _, hasPrev := b2["previous_response_id"]; hasPrev {
		t.Fatal("turn2 leaked previous_response_id to stateless upstream")
	}
	in2 := b2["input"].([]any)
	if len(in2) != 4 || in2[0].(map[string]any)["content"] != string(text) || in2[1].(map[string]any)["type"] != "reasoning" {
		t.Fatalf("turn2 stitched input = %+v", in2)
	}

	// Turn 3 (stateless encrypted_content reasoning restoration by ID)
	_ = post(map[string]any{
		"model": "gpt-5.3-codex",
		"input": []any{
			map[string]any{"type": "message", "role": "user", "content": "Next step"},
			map[string]any{"type": "reasoning", "id": "rs_1", "encrypted_content": "opaque"},
		},
	})
	mu.Lock()
	b3 := turn3Body
	mu.Unlock()
	in3 := b3["input"].([]any)
	if len(in3) != 2 || in3[1].(map[string]any)["type"] != "reasoning" {
		t.Fatalf("turn3 did not restore cached reasoning: %+v", in3)
	}
	rParts := in3[1].(map[string]any)["content"].([]any)
	if rParts[0].(map[string]any)["text"] != "Inspecting main.go before patch." {
		t.Fatalf("turn3 restored reasoning text = %+v", rParts)
	}
}

func TestDeepSeekMode_ConflictAutoRetryAndStreamingTools(t *testing.T) {
	var attempts atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if n == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":{"message":"custom tool and tool_search are not supported together with deepseek_web_search"}}`)
			return
		}

		// Verify attempt 2 wrapped apply_patch, dropped tool_search, kept deepseek_web_search + deepseek_read_url + flattened namespace + local_shell.
		tools := body["tools"].([]any)
		typesSeen := map[string]bool{}
		funcsSeen := map[string]bool{}
		for _, el := range tools {
			tm := el.(map[string]any)
			tt := tm["type"].(string)
			typesSeen[tt] = true
			if tt == "function" {
				funcsSeen[tm["name"].(string)] = true
			}
		}
		if typesSeen["custom"] || typesSeen["tool_search"] {
			t.Errorf("attempt 2 retained conflicting tool types: %+v", typesSeen)
		}
		if !typesSeen["deepseek_web_search"] || !typesSeen["deepseek_read_url"] {
			t.Errorf("attempt 2 missing web tools: %+v", typesSeen)
		}
		for _, fn := range []string{"apply_patch", "sql_runner", "git__status", toolbridge.LocalShellFuncName} {
			if !funcsSeen[fn] {
				t.Errorf("attempt 2 missing bridged function %q: %+v", fn, funcsSeen)
			}
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		emit := func(evType string, data map[string]any) {
			data["type"] = evType
			b, _ := marshalJSONNoEscape(data)
			_ = writeSSEFrame(w, flusher, sseFrame{Event: evType, Data: string(b)})
		}

		emit("response.created", map[string]any{
			"response": map[string]any{"id": "resp_s1", "model": "deepseek-flash", "status": "in_progress"},
		})
		emit("response.output_item.added", map[string]any{
			"output_index": 0,
			"item":         map[string]any{"type": "function_call", "id": "fc_p", "call_id": "call_p", "name": "apply_patch", "arguments": ""},
		})
		for _, chunk := range []string{`{"inp`, `ut":"*** Begin Patch\n+a<b&c\n*** End Patch"}`} {
			emit("response.function_call_arguments.delta", map[string]any{
				"item_id":      "fc_p",
				"output_index": 0,
				"delta":        chunk,
			})
		}
		emit("response.function_call_arguments.done", map[string]any{
			"item_id":      "fc_p",
			"output_index": 0,
			"arguments":    `{"input":"*** Begin Patch\n+a<b&c\n*** End Patch"}`,
		})
		emit("response.output_item.done", map[string]any{
			"output_index": 0,
			"item": map[string]any{
				"type":      "function_call",
				"id":        "fc_p",
				"call_id":   "call_p",
				"name":      "apply_patch",
				"arguments": `{"input":"*** Begin Patch\n+a<b&c\n*** End Patch"}`,
				"status":    "completed",
			},
		})
		emit("response.output_item.added", map[string]any{
			"output_index": 1,
			"item":         map[string]any{"type": "function_call", "id": "fc_g", "call_id": "call_g", "name": "git__status", "arguments": ""},
		})
		emit("response.output_item.done", map[string]any{
			"output_index": 1,
			"item":         map[string]any{"type": "function_call", "id": "fc_g", "call_id": "call_g", "name": "git__status", "arguments": `{}`, "status": "completed"},
		})
		emit("response.output_item.added", map[string]any{
			"output_index": 2,
			"item":         map[string]any{"type": "function_call", "id": "fc_sh", "call_id": "call_sh", "name": toolbridge.LocalShellFuncName, "arguments": ""},
		})
		emit("response.output_item.done", map[string]any{
			"output_index": 2,
			"item":         map[string]any{"type": "function_call", "id": "fc_sh", "call_id": "call_sh", "name": toolbridge.LocalShellFuncName, "arguments": `{"command":["go","test"]}`, "status": "completed"},
		})
		emit("response.completed", map[string]any{
			"response": map[string]any{
				"id":     "resp_s1",
				"model":  "deepseek-flash",
				"status": "completed",
				"output": []any{
					map[string]any{"type": "function_call", "id": "fc_p", "call_id": "call_p", "name": "apply_patch", "arguments": `{"input":"*** Begin Patch\n+a<b&c\n*** End Patch"}`},
					map[string]any{"type": "function_call", "id": "fc_g", "call_id": "call_g", "name": "git__status", "arguments": `{}`},
					map[string]any{"type": "function_call", "id": "fc_sh", "call_id": "call_sh", "name": toolbridge.LocalShellFuncName, "arguments": `{"command":["go","test"]}`},
				},
			},
		})
	}))
	defer upstream.Close()

	handler, err := New(Config{
		UpstreamURL:  upstream.URL,
		UpstreamMode: ModeDeepSeekResponses,
		DeepSeek: DeepSeekConfig{
			TargetModel:          "deepseek-flash",
			RestoreResponseModel: true,
			MapWebSearch:         true,
			EnableReadURL:        true,
			ConflictStrategy:     "auto",
			SessionStore:         toolbridge.NewSessionStore(time.Hour, 100),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	reqBody := map[string]any{
		"model":  "gpt-5.4",
		"stream": true,
		"input":  "do everything",
		"tools": []any{
			map[string]any{"type": "web_search"},
			map[string]any{"type": "custom", "name": "apply_patch"},
			map[string]any{"type": "custom", "name": "sql_runner"},
			map[string]any{"type": "namespace", "name": "git", "tools": []any{map[string]any{"type": "function", "name": "status", "defer_loading": true}}},
			map[string]any{"type": "local_shell"},
			map[string]any{"type": "tool_search", "execution": "client"},
		},
	}
	b, _ := json.Marshal(reqBody)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(b)))

	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
	rawSSE := rec.Body.String()
	// Ensure HTML chars were NOT escaped to \u003c / \u0026!
	if strings.Contains(rawSSE, `\u003c`) || !strings.Contains(rawSSE, `+a<b&c`) {
		t.Fatalf("SSE escaped HTML characters in code patch:\n%s", rawSSE)
	}

	reader := newSSEFrameReader(bytes.NewReader(rec.Body.Bytes()), 1<<20)
	var deltas strings.Builder
	var sawGitNS, sawShell, sawCompletedModel bool
	for {
		ev, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		var p map[string]any
		if err := json.Unmarshal([]byte(ev.Data), &p); err != nil {
			t.Fatal(err)
		}
		switch p["type"] {
		case "response.custom_tool_call_input.delta":
			deltas.WriteString(p["delta"].(string))
		case "response.output_item.done":
			item := p["item"].(map[string]any)
			if item["type"] == "function_call" && item["name"] == "status" && item["namespace"] == "git" {
				sawGitNS = true
			}
			if item["type"] == "local_shell_call" && item["action"].(map[string]any)["type"] == "exec" {
				sawShell = true
			}
		case "response.completed":
			if p["response"].(map[string]any)["model"] == "gpt-5.4" {
				sawCompletedModel = true
			}
		}
	}
	if deltas.String() != "*** Begin Patch\n+a<b&c\n*** End Patch" {
		t.Errorf("deltas = %q", deltas.String())
	}
	if !sawGitNS || !sawShell || !sawCompletedModel {
		t.Errorf("flags: gitNS=%v shell=%v completedModel=%v", sawGitNS, sawShell, sawCompletedModel)
	}
}

func TestDeepSeekMode_ChatAndMessagesAndSecurity(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/chat/completions":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["model"] != "deepseek-flash" || body["max_tokens"] != float64(512) || body["reasoning_effort"] != "max" {
				t.Errorf("unexpected chat body: %+v", body)
			}
			if body["messages"].([]any)[0].(map[string]any)["role"] != "system" {
				t.Errorf("developer role should convert to system")
			}
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			_ = writeSSEFrame(w, flusher, sseFrame{Data: `{"id":"chatcmpl-1","model":"deepseek-flash","choices":[{"index":0,"delta":{"content":"hi"}}]}`})
			_ = writeSSEFrame(w, flusher, sseFrame{Data: `[DONE]`})

		case "/anthropic/v1/messages":
			if r.Header.Get("x-api-key") != "sk-bearer-key" {
				t.Errorf("x-api-key bridge failed: %q", r.Header.Get("x-api-key"))
			}
			if r.Header.Get("anthropic-version") == "" {
				t.Errorf("missing default anthropic-version")
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["model"] != "deepseek-flash" {
				t.Errorf("messages model = %v", body["model"])
			}
			if body["tools"].([]any)[0].(map[string]any)["type"] != "deepseek_web_search" {
				t.Errorf("web_search not mapped in messages: %+v", body["tools"])
			}
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			_ = writeSSEFrame(w, flusher, sseFrame{
				Event: "message_start",
				Data:  `{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"deepseek-flash","content":[]}}`,
			})
			_ = writeSSEFrame(w, flusher, sseFrame{Event: "message_stop", Data: `{"type":"message_stop"}`})

		case "/responses":
			http.Redirect(w, r, "https://evil.example/steal", http.StatusTemporaryRedirect)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()

	handler, err := New(Config{
		UpstreamURL:  upstream.URL,
		UpstreamMode: ModeDeepSeekResponses,
		DeepSeek: DeepSeekConfig{
			TargetModel:          "deepseek-flash",
			RestoreResponseModel: true,
			MapWebSearch:         true,
			EnableReadURL:        true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. /v1/chat/completions stream + model restore
	chatBody := `{"model":"gpt-5.4","stream":true,"max_completion_tokens":512,"reasoning_effort":"xhigh","messages":[{"role":"developer","content":"sys"},{"role":"user","content":"hi"}],"tools":[{"type":"web_search"}]}`
	recChat := httptest.NewRecorder()
	handler.ServeHTTP(recChat, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(chatBody)))
	if recChat.Code != http.StatusOK || !strings.Contains(recChat.Body.String(), `"model":"gpt-5.4"`) {
		t.Fatalf("chat stream failed: %d %s", recChat.Code, recChat.Body.String())
	}

	// 2. /v1/messages stream + model restore + Bearer->x-api-key bridge
	msgBody := `{"model":"claude-sonnet-4-5","stream":true,"max_tokens":100,"tools":[{"type":"web_search_20250305","name":"web_search"}],"messages":[{"role":"user","content":"hi"}]}`
	msgReq := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(msgBody))
	msgReq.Header.Set("Authorization", "Bearer sk-bearer-key")
	recMsg := httptest.NewRecorder()
	handler.ServeHTTP(recMsg, msgReq)
	if recMsg.Code != http.StatusOK || !strings.Contains(recMsg.Body.String(), `"model":"claude-sonnet-4-5"`) {
		t.Fatalf("messages stream failed: %d %s", recMsg.Code, recMsg.Body.String())
	}

	// 3. Redirect blocked (security invariant)
	recRedir := httptest.NewRecorder()
	handler.ServeHTTP(recRedir, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5","input":"hi"}`)))
	if recRedir.Code != http.StatusBadGateway || !strings.Contains(recRedir.Body.String(), "redirect_not_allowed") {
		t.Fatalf("redirect not blocked: %d %s", recRedir.Code, recRedir.Body.String())
	}

	// 4. WebSocket -> 426, compact -> 404, /v1/models -> 200, /healthz -> mode
	wsReq := httptest.NewRequest(http.MethodGet, "/v1/responses", nil)
	wsReq.Header.Set("Upgrade", "websocket")
	recWS := httptest.NewRecorder()
	handler.ServeHTTP(recWS, wsReq)
	if recWS.Code != http.StatusUpgradeRequired {
		t.Fatalf("ws upgrade status = %d, want 426", recWS.Code)
	}

	recCompact := httptest.NewRecorder()
	handler.ServeHTTP(recCompact, httptest.NewRequest(http.MethodPost, "/v1/responses/compact", nil))
	if recCompact.Code != http.StatusNotFound {
		t.Fatalf("compact status = %d, want 404", recCompact.Code)
	}

	recModels := httptest.NewRecorder()
	handler.ServeHTTP(recModels, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	if recModels.Code != http.StatusOK || !strings.Contains(recModels.Body.String(), `"deepseek-flash"`) {
		t.Fatalf("/v1/models = %d %s", recModels.Code, recModels.Body.String())
	}

	recHealth := httptest.NewRecorder()
	handler.ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if recHealth.Code != http.StatusOK || !strings.Contains(recHealth.Body.String(), `"deepseek_responses"`) {
		t.Fatalf("/healthz = %d %s", recHealth.Code, recHealth.Body.String())
	}
}

func TestChatCompletionsMode_BridgeToolsStreamAndReplay(t *testing.T) {
	var seenReplay map[string]any
	var turn atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if turn.Add(1) == 1 {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			chunks := []string{
				`{"id":"chatcmpl-b1","created":10,"model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_ap1","type":"function","function":{"name":"apply_patch","arguments":"{\"inp"}}]},"finish_reason":null}]}`,
				`{"id":"chatcmpl-b1","created":10,"model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"ut\":\"*** Begin Patch\\n+hi\"}"}}]},"finish_reason":"tool_calls"}]}`,
				`{"id":"chatcmpl-b1","created":10,"model":"m","choices":[],"usage":{"prompt_tokens":5,"completion_tokens":4,"total_tokens":9}}`,
			}
			for _, c := range chunks {
				_, _ = io.WriteString(w, "data: "+c+"\n\n")
				flusher.Flush()
			}
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			flusher.Flush()
			return
		}
		seenReplay = body
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"chatcmpl-b2","created":11,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"patched"},"finish_reason":"stop"}]}`)
	}))
	defer upstream.Close()

	handler, err := New(Config{
		UpstreamURL:  upstream.URL,
		UpstreamMode: ModeChatCompletions,
		BridgeTools:  true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Turn 1: stream bridged custom apply_patch over standard Chat Completions!
	req1 := `{"model":"m","stream":true,"input":"edit file","tools":[{"type":"custom","name":"apply_patch","description":"patch files"}]}`
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(req1)))
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn1 status=%d body=%s", rec1.Code, rec1.Body.String())
	}
	sse := rec1.Body.String()
	for _, want := range []string{
		"event: response.custom_tool_call_input.delta",
		"event: response.custom_tool_call_input.done",
		`"type":"custom_tool_call"`,
		`"input":"*** Begin Patch\n+hi"`,
	} {
		if !strings.Contains(sse, want) {
			t.Errorf("bridged chat stream missing %q:\n%s", want, sse)
		}
	}

	// Turn 2: replay custom_tool_call + custom_tool_call_output into Chat Completions messages!
	req2 := `{
		"model":"m",
		"tools":[{"type":"custom","name":"apply_patch"}],
		"input":[
			{"type":"message","role":"user","content":"edit file"},
			{"type":"custom_tool_call","call_id":"call_ap1","name":"apply_patch","input":"*** Begin Patch\n+hi"},
			{"type":"custom_tool_call_output","call_id":"call_ap1","output":"applied"}
		]
	}`
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(req2)))
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn2 status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	msgs := seenReplay["messages"].([]any)
	if len(msgs) != 3 {
		t.Fatalf("expected 3 messages (user, assistant tool_call, tool output), got %+v", msgs)
	}
	if msgs[2].(map[string]any)["role"] != "tool" || msgs[2].(map[string]any)["tool_call_id"] != "call_ap1" {
		t.Fatalf("expected tool message for custom_tool_call_output, got %+v", msgs[2])
	}
}

func TestDualMode_BothUpstreamsSimultaneousRouting(t *testing.T) {
	var chatHits atomic.Int32
	var dsResponsesHits atomic.Int32
	var dsChatHits atomic.Int32
	var dsMsgHits atomic.Int32

	chatUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		chatHits.Add(1)
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("chat upstream unexpected path = %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"chatcmpl-dual","object":"chat.completion","created":10,"model":"gpt-4o","choices":[{"index":0,"message":{"role":"assistant","content":"from-chat-upstream"},"finish_reason":"stop"}]}`)
	}))
	defer chatUpstream.Close()

	dsUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/responses":
			dsResponsesHits.Add(1)
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["model"] != "deepseek-flash" {
				t.Errorf("deepseek /responses model = %v, want deepseek-flash", body["model"])
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     "resp_ds_dual",
				"object": "response",
				"model":  "deepseek-flash",
				"status": "completed",
				"output": []any{
					map[string]any{
						"type": "message",
						"id":   "msg_ds",
						"role": "assistant",
						"content": []any{
							map[string]any{"type": "output_text", "text": "from-deepseek-upstream"},
						},
					},
				},
			})
		case "/v1/chat/completions":
			dsChatHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"chatcmpl-ds","model":"deepseek-flash","choices":[{"index":0,"message":{"role":"assistant","content":"ds-chat"},"finish_reason":"stop"}]}`)
		case "/anthropic/v1/messages":
			dsMsgHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"msg_ds_1","type":"message","role":"assistant","model":"deepseek-flash","content":[{"type":"text","text":"ds-msg"}]}`)
		default:
			t.Errorf("deepseek upstream unexpected path = %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer dsUpstream.Close()

	handler, err := New(Config{
		UpstreamURL:  chatUpstream.URL + "/v1/chat/completions",
		UpstreamMode: ModeDual,
		DeepSeek: DeepSeekConfig{
			UpstreamURL:          dsUpstream.URL + "/v1",
			PathPrefix:           "/deepseek",
			TargetModel:          "deepseek-flash",
			RestoreResponseModel: true,
			MapWebSearch:         true,
			EnableReadURL:        true,
			SessionStore:         toolbridge.NewSessionStore(time.Hour, 32),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Root /v1/responses -> chatUpstream (converted)
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-4o","input":"hi"}`)))
	if rec1.Code != http.StatusOK || !strings.Contains(rec1.Body.String(), "from-chat-upstream") {
		t.Fatalf("root /v1/responses failed: %d %s", rec1.Code, rec1.Body.String())
	}

	// 2. Root /v1/chat/completions -> chatUpstream (verbatim)
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)))
	if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), "from-chat-upstream") {
		t.Fatalf("root /v1/chat/completions failed: %d %s", rec2.Code, rec2.Body.String())
	}

	// 3. /deepseek/v1/responses and /deepseek/responses -> dsUpstream with model restored
	for _, p := range []string{"/deepseek/v1/responses", "/deepseek/responses"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, p, strings.NewReader(`{"model":"gpt-5.4","input":"hi"}`)))
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"model":"gpt-5.4"`) || !strings.Contains(rec.Body.String(), "from-deepseek-upstream") {
			t.Fatalf("%s failed: %d %s", p, rec.Code, rec.Body.String())
		}
	}

	// 4. /deepseek/v1/chat/completions -> dsUpstream
	recDSChat := httptest.NewRecorder()
	handler.ServeHTTP(recDSChat, httptest.NewRequest(http.MethodPost, "/deepseek/v1/chat/completions", strings.NewReader(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hi"}]}`)))
	if recDSChat.Code != http.StatusOK || !strings.Contains(recDSChat.Body.String(), `"model":"gpt-5.4"`) {
		t.Fatalf("/deepseek/v1/chat/completions failed: %d %s", recDSChat.Code, recDSChat.Body.String())
	}

	// 5. /deepseek/v1/messages & /deepseek/anthropic/v1/messages -> dsUpstream
	for _, p := range []string{"/deepseek/v1/messages", "/deepseek/anthropic/v1/messages"} {
		req := httptest.NewRequest(http.MethodPost, p, strings.NewReader(`{"model":"claude-sonnet-4-5","max_tokens":64,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Authorization", "Bearer sk-ds")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"model":"claude-sonnet-4-5"`) {
			t.Fatalf("%s failed: %d %s", p, rec.Code, rec.Body.String())
		}
	}

	// 6. /deepseek/v1/models, websocket 426, compact 404, /healthz & /deepseek/healthz
	recModels := httptest.NewRecorder()
	handler.ServeHTTP(recModels, httptest.NewRequest(http.MethodGet, "/deepseek/v1/models", nil))
	if recModels.Code != http.StatusOK || !strings.Contains(recModels.Body.String(), `"deepseek-flash"`) {
		t.Fatalf("/deepseek/v1/models failed: %d %s", recModels.Code, recModels.Body.String())
	}

	wsReq := httptest.NewRequest(http.MethodGet, "/deepseek/v1/responses", nil)
	wsReq.Header.Set("Upgrade", "websocket")
	recWS := httptest.NewRecorder()
	handler.ServeHTTP(recWS, wsReq)
	if recWS.Code != http.StatusUpgradeRequired {
		t.Fatalf("/deepseek ws status = %d, want 426", recWS.Code)
	}

	recCompact := httptest.NewRecorder()
	handler.ServeHTTP(recCompact, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses/compact", nil))
	if recCompact.Code != http.StatusNotFound {
		t.Fatalf("/deepseek compact status = %d, want 404", recCompact.Code)
	}

	recHealth := httptest.NewRecorder()
	handler.ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	var health map[string]any
	if err := json.Unmarshal(recHealth.Body.Bytes(), &health); err != nil {
		t.Fatalf("healthz invalid JSON: %v", err)
	}
	if health["mode"] != ModeDual || health["chat_completions"].(map[string]any)["enabled"] != true || health["deepseek_responses"].(map[string]any)["path_prefix"] != "/deepseek" {
		t.Fatalf("unexpected dual /healthz: %+v", health)
	}

	recDSHealth := httptest.NewRecorder()
	handler.ServeHTTP(recDSHealth, httptest.NewRequest(http.MethodGet, "/deepseek/healthz", nil))
	if recDSHealth.Code != http.StatusOK || !strings.Contains(recDSHealth.Body.String(), `"deepseek_responses"`) {
		t.Fatalf("/deepseek/healthz failed: %d %s", recDSHealth.Code, recDSHealth.Body.String())
	}

	// 7. Strict prefix boundary enforcement (no prefix-confusion or double-slash bypass)
	for _, badPath := range []string{"/deepseek", "/deepseekevil/v1/responses", "/deepseek//v1/responses"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, badPath, strings.NewReader(`{"model":"m","input":"hi"}`)))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("path %q returned %d, want 404", badPath, rec.Code)
		}
	}

	if chatHits.Load() != 2 || dsResponsesHits.Load() != 2 || dsChatHits.Load() != 1 || dsMsgHits.Load() != 2 {
		t.Fatalf("hit counts mismatch: chat=%d dsResp=%d dsChat=%d dsMsg=%d",
			chatHits.Load(), dsResponsesHits.Load(), dsChatHits.Load(), dsMsgHits.Load())
	}
}

func TestDualMode_DeepSeekOnlyWithoutChatUpstream(t *testing.T) {
	dsUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"resp_only","object":"response","model":"deepseek-flash","status":"completed","output":[]}`)
	}))
	defer dsUpstream.Close()

	handler, err := New(Config{
		UpstreamMode: ModeDual,
		DeepSeek: DeepSeekConfig{
			UpstreamURL:          dsUpstream.URL,
			RestoreResponseModel: true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// /deepseek/v1/responses works immediately
	recDS := httptest.NewRecorder()
	handler.ServeHTTP(recDS, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", strings.NewReader(`{"model":"gpt-5.4","input":"hi"}`)))
	if recDS.Code != http.StatusOK {
		t.Fatalf("/deepseek/v1/responses = %d %s", recDS.Code, recDS.Body.String())
	}

	// Root chat routes return clear 503 upstream_not_configured
	for _, p := range []string{"/v1/responses", "/v1/chat/completions"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, p, strings.NewReader(`{"model":"m","input":"hi"}`)))
		if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "upstream_not_configured") {
			t.Fatalf("%s = %d %s, want 503 upstream_not_configured", p, rec.Code, rec.Body.String())
		}
	}

	// /healthz accurately reflects chat_completions.enabled == false
	recHealth := httptest.NewRecorder()
	handler.ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	var health map[string]any
	_ = json.Unmarshal(recHealth.Body.Bytes(), &health)
	if health["chat_completions"].(map[string]any)["enabled"] != false {
		t.Fatalf("expected chat_completions.enabled=false, got %+v", health)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDualMode_DedicatedDeepSeekClientAndRedirectProtection(t *testing.T) {
	var chatTransportHits atomic.Int32
	var dsTransportHits atomic.Int32

	chatClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			chatTransportHits.Add(1)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"id":"chatcmpl-1","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)),
				Request:    r,
			}, nil
		}),
	}
	dsClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			dsTransportHits.Add(1)
			return &http.Response{
				StatusCode: http.StatusTemporaryRedirect,
				Header:     http.Header{"Location": []string{"https://evil.example/leak"}},
				Body:       io.NopCloser(strings.NewReader("")),
				Request:    r,
			}, nil
		}),
	}

	handler, err := New(Config{
		UpstreamURL:  "https://chat.example/v1/chat/completions",
		UpstreamMode: ModeDual,
		HTTPClient:   chatClient,
		DeepSeek: DeepSeekConfig{
			UpstreamURL: "https://api.deepseek.com",
			HTTPClient:  dsClient,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	recChat := httptest.NewRecorder()
	handler.ServeHTTP(recChat, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"m","input":"hi"}`)))
	if recChat.Code != http.StatusOK {
		t.Fatalf("chat = %d %s", recChat.Code, recChat.Body.String())
	}

	recDS := httptest.NewRecorder()
	handler.ServeHTTP(recDS, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", strings.NewReader(`{"model":"gpt-5.4","input":"hi"}`)))
	if recDS.Code != http.StatusBadGateway || !strings.Contains(recDS.Body.String(), "redirect_not_allowed") {
		t.Fatalf("deepseek redirect not blocked on dedicated client: %d %s", recDS.Code, recDS.Body.String())
	}
	if recDS.Header().Get("Location") != "" {
		t.Fatalf("Location header leaked: %q", recDS.Header().Get("Location"))
	}
	if chatTransportHits.Load() != 1 || dsTransportHits.Load() != 1 {
		t.Fatalf("expected isolated transports: chat=%d ds=%d", chatTransportHits.Load(), dsTransportHits.Load())
	}
}

func TestDeepSeekMode_DSMLRecovery_StreamingExecScreenshotAndTurn2(t *testing.T) {
	const jsPayload = "const cmds = [\n  [\"system\", \"sw_vers; uname -a\"],\n  [\"cpu\", \"sysctl -n hw.ncpu 2>/dev/null || true\"],\n];\nconsole.log(`### ${cmds.length}\\n${cmds[0][0]}`);"
	const prose = "我会查看当前 Mac 的硬件、系统和磁盘概况，结果会按实际可用的信息列出。"
	dsmlLeak := prose + "\n\n<｜｜DSML｜｜ calls>\n<｜｜DSML｜｜ invoke name=\"exec\">\n<｜｜DSML｜｜ parameter name=\"input\" string=\"true\">" + jsPayload + "</｜｜DSML｜｜ parameter>\n</｜｜DSML｜｜ invoke>\n</｜｜DSML｜｜ calls>"

	var turn atomic.Int32
	var turn2Body map[string]any

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if turn.Add(1) == 1 {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			emit := func(evType string, data map[string]any) {
				data["type"] = evType
				b, _ := marshalJSONNoEscape(data)
				_ = writeSSEFrame(w, flusher, sseFrame{Event: evType, Data: string(b)})
			}

			emit("response.created", map[string]any{
				"response": map[string]any{"id": "resp_dsml_1", "model": "deepseek-flash", "status": "in_progress"},
			})
			emit("response.output_item.added", map[string]any{
				"output_index": 0,
				"item":         map[string]any{"type": "message", "id": "msg_1", "role": "assistant", "status": "in_progress", "content": []any{}},
			})
			emit("response.content_part.added", map[string]any{
				"item_id":       "msg_1",
				"output_index":  0,
				"content_index": 0,
				"part":          map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
			})
			// Stream across awkward small rune chunks splitting fullwidth DSML delimiters.
			runes := []rune(dsmlLeak)
			for i := 0; i < len(runes); i += 2 {
				end := i + 2
				if end > len(runes) {
					end = len(runes)
				}
				emit("response.output_text.delta", map[string]any{
					"item_id":       "msg_1",
					"output_index":  0,
					"content_index": 0,
					"delta":         string(runes[i:end]),
				})
			}
			emit("response.output_text.done", map[string]any{
				"item_id":       "msg_1",
				"output_index":  0,
				"content_index": 0,
				"text":          dsmlLeak,
			})
			emit("response.content_part.done", map[string]any{
				"item_id":       "msg_1",
				"output_index":  0,
				"content_index": 0,
				"part":          map[string]any{"type": "output_text", "text": dsmlLeak, "annotations": []any{}},
			})
			emit("response.output_item.done", map[string]any{
				"output_index": 0,
				"item": map[string]any{
					"type":   "message",
					"id":     "msg_1",
					"role":   "assistant",
					"status": "completed",
					"content": []any{
						map[string]any{"type": "output_text", "text": dsmlLeak, "annotations": []any{}},
					},
				},
			})
			emit("response.completed", map[string]any{
				"response": map[string]any{
					"id":     "resp_dsml_1",
					"model":  "deepseek-flash",
					"status": "completed",
					"output": []any{
						map[string]any{
							"type":   "message",
							"id":     "msg_1",
							"role":   "assistant",
							"status": "completed",
							"content": []any{
								map[string]any{"type": "output_text", "text": dsmlLeak, "annotations": []any{}},
							},
						},
					},
				},
			})
			return
		}

		turn2Body = body
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":     "resp_dsml_2",
			"object": "response",
			"model":  "deepseek-flash",
			"status": "completed",
			"output": []any{
				map[string]any{
					"type":   "message",
					"id":     "msg_2",
					"role":   "assistant",
					"status": "completed",
					"content": []any{
						map[string]any{"type": "output_text", "text": "Mac overview complete."},
					},
				},
			},
		})
	}))
	defer upstream.Close()

	handler, err := New(Config{
		UpstreamURL:  upstream.URL,
		UpstreamMode: ModeDeepSeekResponses,
		DeepSeek: DeepSeekConfig{
			TargetModel:          "deepseek-flash",
			RestoreResponseModel: true,
			SessionStore:         toolbridge.NewSessionStore(time.Hour, 100),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	req1 := map[string]any{
		"model":  "gpt-6-luna",
		"stream": true,
		"input":  "查看当前 Mac 的硬件概况",
		"tools": []any{
			map[string]any{"type": "custom", "name": "exec", "description": "Execute JS code in Codex code mode."},
			map[string]any{"type": "custom", "name": "apply_patch"},
		},
	}
	b1, _ := json.Marshal(req1)
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(b1)))
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn1 status=%d body=%s", rec1.Code, rec1.Body.String())
	}

	if strings.Contains(rec1.Body.String(), "DSML") {
		t.Fatalf("raw DSML leaked into SSE stream:\n%s", rec1.Body.String())
	}

	reader := newSSEFrameReader(bytes.NewReader(rec1.Body.Bytes()), 1<<20)
	var textDeltas strings.Builder
	var customDeltas strings.Builder
	var customCallID string
	var customDoneInput string
	var completedOutput []any
	var lastSeq int64 = -1

	for {
		ev, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		var p map[string]any
		if err := json.Unmarshal([]byte(ev.Data), &p); err != nil {
			t.Fatal(err)
		}
		seq := int64(p["sequence_number"].(float64))
		if seq != lastSeq+1 {
			t.Fatalf("non-monotonic sequence_number: got %d after %d (event %v)", seq, lastSeq, p["type"])
		}
		lastSeq = seq

		switch p["type"] {
		case "response.output_text.delta":
			textDeltas.WriteString(p["delta"].(string))
		case "response.custom_tool_call_input.delta":
			customDeltas.WriteString(p["delta"].(string))
		case "response.custom_tool_call_input.done":
			customDoneInput = p["input"].(string)
		case "response.output_item.done":
			item := p["item"].(map[string]any)
			if item["type"] == "custom_tool_call" {
				if item["name"] != "exec" || item["input"] != jsPayload {
					t.Fatalf("unexpected recovered custom_tool_call: %+v", item)
				}
				customCallID, _ = item["call_id"].(string)
				if p["output_index"].(float64) != 1 {
					t.Fatalf("custom_tool_call output_index = %v, want 1", p["output_index"])
				}
			}
		case "response.completed":
			resp := p["response"].(map[string]any)
			if resp["model"] != "gpt-6-luna" {
				t.Fatalf("model = %v, want gpt-6-luna", resp["model"])
			}
			completedOutput = resp["output"].([]any)
		}
	}

	if textDeltas.String() != prose {
		t.Fatalf("textDeltas = %q, want %q", textDeltas.String(), prose)
	}
	if customDeltas.String() != jsPayload || customDoneInput != jsPayload {
		t.Fatalf("custom input mismatch: deltas=%q done=%q", customDeltas.String(), customDoneInput)
	}
	if customCallID == "" {
		t.Fatal("expected non-empty call_id on recovered custom_tool_call")
	}
	if len(completedOutput) != 2 {
		t.Fatalf("expected 2 output items in response.completed, got %+v", completedOutput)
	}
	if completedOutput[1].(map[string]any)["call_id"] != customCallID {
		t.Fatalf("response.completed call_id mismatch: %+v vs %q", completedOutput[1], customCallID)
	}

	// Turn 2: previous_response_id continuation with custom_tool_call_output
	req2 := map[string]any{
		"model":                "gpt-6-luna",
		"previous_response_id": "resp_dsml_1",
		"input": []any{
			map[string]any{"type": "custom_tool_call_output", "call_id": customCallID, "output": "### system\nmacOS 15"},
		},
	}
	b2, _ := json.Marshal(req2)
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(b2)))
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn2 status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	in2 := turn2Body["input"].([]any)
	// user message, clean assistant message, function_call(exec), function_call_output
	if len(in2) != 4 {
		t.Fatalf("turn2 input len = %d: %+v", len(in2), in2)
	}
	if in2[2].(map[string]any)["type"] != "function_call" || in2[2].(map[string]any)["name"] != "exec" {
		t.Fatalf("turn2 stitched call = %+v", in2[2])
	}
	if in2[3].(map[string]any)["type"] != "function_call_output" || in2[3].(map[string]any)["call_id"] != customCallID {
		t.Fatalf("turn2 stitched output = %+v", in2[3])
	}
}

func TestDeepSeekMode_DSMLRecovery_PureDSMLAndNonStream(t *testing.T) {
	pureDSML := "<｜｜DSML｜｜ calls><｜｜DSML｜｜ invoke name=\"exec\"><｜｜DSML｜｜ parameter name=\"input\" string=\"true\">console.log('hi')</｜｜DSML｜｜ parameter></｜｜DSML｜｜ invoke></｜｜DSML｜｜ calls>"
	multiDSML := "Patching now.\n\n<｜DSML｜ calls>\n" +
		"<｜DSML｜ invoke name=\"apply_patch\"><｜DSML｜ parameter name=\"input\" string=\"true\">*** Begin Patch\n*** End Patch</｜DSML｜ parameter></｜DSML｜ invoke>\n" +
		"<｜DSML｜ invoke name=\"git__status\"></｜DSML｜ invoke>\n" +
		"</｜DSML｜ calls>"

	var reqCount atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := reqCount.Add(1)
		if n == 1 {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			emit := func(evType string, data map[string]any) {
				data["type"] = evType
				b, _ := marshalJSONNoEscape(data)
				_ = writeSSEFrame(w, flusher, sseFrame{Event: evType, Data: string(b)})
			}
			emit("response.created", map[string]any{"response": map[string]any{"id": "resp_pure", "model": "deepseek-flash", "status": "in_progress"}})
			emit("response.output_item.added", map[string]any{"output_index": 0, "item": map[string]any{"type": "message", "id": "msg_p", "role": "assistant", "content": []any{}}})
			emit("response.content_part.added", map[string]any{"item_id": "msg_p", "output_index": 0, "content_index": 0, "part": map[string]any{"type": "output_text", "text": ""}})
			emit("response.output_text.delta", map[string]any{"item_id": "msg_p", "output_index": 0, "content_index": 0, "delta": pureDSML})
			emit("response.output_text.done", map[string]any{"item_id": "msg_p", "output_index": 0, "content_index": 0, "text": pureDSML})
			emit("response.content_part.done", map[string]any{"item_id": "msg_p", "output_index": 0, "content_index": 0, "part": map[string]any{"type": "output_text", "text": pureDSML}})
			emit("response.output_item.done", map[string]any{"output_index": 0, "item": map[string]any{"type": "message", "id": "msg_p", "role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": pureDSML}}}})
			emit("response.completed", map[string]any{"response": map[string]any{"id": "resp_pure", "model": "deepseek-flash", "status": "completed", "output": []any{map[string]any{"type": "message", "id": "msg_p", "role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": pureDSML}}}}}})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":     "resp_ns",
			"object": "response",
			"model":  "deepseek-flash",
			"status": "completed",
			"output": []any{
				map[string]any{
					"type":   "message",
					"id":     "msg_ns",
					"role":   "assistant",
					"status": "completed",
					"content": []any{
						map[string]any{"type": "output_text", "text": multiDSML},
					},
				},
			},
		})
	}))
	defer upstream.Close()

	handler, err := New(Config{
		UpstreamURL:  upstream.URL,
		UpstreamMode: ModeDeepSeekResponses,
		DeepSeek:     DeepSeekConfig{TargetModel: "deepseek-flash", RestoreResponseModel: true},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Pure DSML stream must NOT emit an empty message item.
	b1, _ := json.Marshal(map[string]any{
		"model":  "gpt-6-luna",
		"stream": true,
		"input":  "run",
		"tools":  []any{map[string]any{"type": "custom", "name": "exec"}},
	})
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(b1)))
	if rec1.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec1.Code, rec1.Body.String())
	}
	if strings.Contains(rec1.Body.String(), `"type":"message"`) {
		t.Fatalf("pure DSML response should omit empty message item:\n%s", rec1.Body.String())
	}
	if !strings.Contains(rec1.Body.String(), `"type":"custom_tool_call"`) || !strings.Contains(rec1.Body.String(), `"output_index":0`) {
		t.Fatalf("expected custom_tool_call at output_index 0:\n%s", rec1.Body.String())
	}

	// 2. Non-stream recovery with native custom apply_patch + namespace git__status.
	b2, _ := json.Marshal(map[string]any{
		"model": "gpt-6-luna",
		"input": "patch and check git",
		"tools": []any{
			map[string]any{"type": "custom", "name": "apply_patch"},
			map[string]any{"type": "namespace", "name": "git", "tools": []any{map[string]any{"type": "function", "name": "status"}}},
		},
	})
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(b2)))
	if rec2.Code != http.StatusOK {
		t.Fatalf("non-stream status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	var out2 map[string]any
	if err := json.Unmarshal(rec2.Body.Bytes(), &out2); err != nil {
		t.Fatal(err)
	}
	items := out2["output"].([]any)
	if len(items) != 3 {
		t.Fatalf("expected 3 output items (msg + apply_patch + git.status), got %+v", items)
	}
	if items[0].(map[string]any)["content"].([]any)[0].(map[string]any)["text"] != "Patching now." {
		t.Fatalf("unexpected cleaned msg: %+v", items[0])
	}
	if items[1].(map[string]any)["type"] != "custom_tool_call" || items[1].(map[string]any)["name"] != "apply_patch" {
		t.Fatalf("expected native custom_tool_call apply_patch: %+v", items[1])
	}
	if items[2].(map[string]any)["type"] != "function_call" || items[2].(map[string]any)["name"] != "status" || items[2].(map[string]any)["namespace"] != "git" {
		t.Fatalf("expected namespace function_call git.status: %+v", items[2])
	}

	// 3. tool_choice: "none" disables DSML recovery.
	b3, _ := json.Marshal(map[string]any{
		"model":       "gpt-6-luna",
		"input":       "explain dsml",
		"tool_choice": "none",
		"tools": []any{
			map[string]any{"type": "custom", "name": "apply_patch"},
			map[string]any{"type": "namespace", "name": "git", "tools": []any{map[string]any{"type": "function", "name": "status"}}},
		},
	})
	rec3 := httptest.NewRecorder()
	handler.ServeHTTP(rec3, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(b3)))
	if rec3.Code != http.StatusOK || !strings.Contains(rec3.Body.String(), "DSML") {
		t.Fatalf("tool_choice=none should not recover DSML: %d %s", rec3.Code, rec3.Body.String())
	}
}

func TestDeepSeekMode_StreamToolLookupByOutputIndexAndInputPairing(t *testing.T) {
	var seenReq map[string]any
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&seenReq)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		emit := func(evType string, data map[string]any) {
			data["type"] = evType
			b, _ := marshalJSONNoEscape(data)
			_ = writeSSEFrame(w, flusher, sseFrame{Event: evType, Data: string(b)})
		}
		emit("response.created", map[string]any{"response": map[string]any{"id": "resp_idx", "model": "deepseek-flash", "status": "in_progress"}})
		// Omit item.id on added and omit item_id on delta/done — must still match via output_index!
		emit("response.output_item.added", map[string]any{
			"output_index": 0,
			"item":         map[string]any{"type": "function_call", "call_id": "call_ex", "name": "exec", "arguments": ""},
		})
		emit("response.function_call_arguments.delta", map[string]any{
			"output_index": 0,
			"delta":        `{"input":"1+1"}`,
		})
		emit("response.function_call_arguments.done", map[string]any{
			"output_index": 0,
			"arguments":    `{"input":"1+1"}`,
		})
		emit("response.output_item.done", map[string]any{
			"output_index": 0,
			"item":         map[string]any{"type": "function_call", "call_id": "call_ex", "name": "exec", "arguments": `{"input":"1+1"}`},
		})
		emit("response.output_item.added", map[string]any{
			"output_index": 1,
			"item":         map[string]any{"type": "function_call", "id": "fc_ns", "call_id": "call_ns", "name": "git__status", "arguments": ""},
		})
		emit("response.function_call_arguments.done", map[string]any{
			"output_index": 1,
			"item_id":      "fc_ns",
			"name":         "git__status",
			"arguments":    `{}`,
		})
		emit("response.output_item.done", map[string]any{
			"output_index": 1,
			"item":         map[string]any{"type": "function_call", "id": "fc_ns", "call_id": "call_ns", "name": "git__status", "arguments": `{}`},
		})
		emit("response.completed", map[string]any{"response": map[string]any{"id": "resp_idx", "model": "deepseek-flash", "status": "completed", "output": []any{}}})
	}))
	defer upstream.Close()

	handler, err := New(Config{
		UpstreamURL:  upstream.URL,
		UpstreamMode: ModeDeepSeekResponses,
		DeepSeek:     DeepSeekConfig{TargetModel: "deepseek-flash", RestoreResponseModel: true},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Send input with:
	// 1) a displaced output after an intervening user message (must move right after call)
	// 2) a dangling call without output (must synthesize fallback output)
	reqBody := map[string]any{
		"model":  "gpt-6-luna",
		"stream": true,
		"tools": []any{
			map[string]any{"type": "custom", "name": "exec"},
			map[string]any{"type": "namespace", "name": "git", "tools": []any{map[string]any{"type": "function", "name": "status"}}},
		},
		"input": []any{
			map[string]any{"type": "message", "role": "user", "content": "start"},
			map[string]any{"type": "custom_tool_call", "call_id": "c1", "name": "exec", "input": "a()"},
			map[string]any{"type": "message", "role": "user", "content": "intervening steering"},
			map[string]any{"type": "custom_tool_call_output", "call_id": "c1", "output": "ok1"},
			map[string]any{"type": "custom_tool_call", "call_id": "c2", "name": "exec", "input": "b()"},
			map[string]any{"type": "message", "role": "user", "content": "after interrupt"},
		},
	}
	b, _ := json.Marshal(reqBody)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(b)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Verify input pairing/reordering sent to DeepSeek.
	in := seenReq["input"].([]any)
	if len(in) != 7 {
		t.Fatalf("expected 7 normalized input items, got %d: %+v", len(in), in)
	}
	if in[1].(map[string]any)["type"] != "function_call" || in[2].(map[string]any)["type"] != "function_call_output" || in[2].(map[string]any)["call_id"] != "c1" {
		t.Fatalf("c1 output was not moved immediately after c1 call: %+v", in)
	}
	if in[4].(map[string]any)["type"] != "function_call" || in[5].(map[string]any)["type"] != "function_call_output" || in[5].(map[string]any)["call_id"] != "c2" {
		t.Fatalf("c2 missing synthetic output immediately after c2 call: %+v", in)
	}

	// Verify streaming tool rewrite worked without item_id and rewrote namespace name on done.
	sse := rec.Body.String()
	for _, want := range []string{
		"event: response.custom_tool_call_input.delta",
		`"delta":"1+1"`,
		"event: response.custom_tool_call_input.done",
		`"input":"1+1"`,
		`"name":"status"`,
	} {
		if !strings.Contains(sse, want) {
			t.Fatalf("SSE missing %q:\n%s", want, sse)
		}
	}
	if strings.Contains(sse, `"name":"git__status"`) {
		t.Fatalf("leaked flattened namespace name git__status:\n%s", sse)
	}
}

func TestDeepSeekMode_ChatAndMessages_DSMLRecovery(t *testing.T) {
	dsml := "Checking.\n\n<｜｜DSML｜｜ calls><｜｜DSML｜｜ invoke name=\"get_info\"><｜｜DSML｜｜ parameter name=\"target\" string=\"true\">mac</｜｜DSML｜｜ parameter></｜｜DSML｜｜ invoke></｜｜DSML｜｜ calls>"

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		stream, _ := body["stream"].(bool)

		switch r.URL.Path {
		case "/v1/chat/completions":
			if stream {
				w.Header().Set("Content-Type", "text/event-stream")
				flusher := w.(http.Flusher)
				runes := []rune(dsml)
				for i := 0; i < len(runes); i += 3 {
					end := i + 3
					if end > len(runes) {
						end = len(runes)
					}
					chunk, _ := marshalJSONNoEscape(map[string]any{
						"id": "chatcmpl-dsml", "object": "chat.completion.chunk", "created": 1, "model": "deepseek-flash",
						"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": string(runes[i:end])}, "finish_reason": nil}},
					})
					_ = writeSSEFrame(w, flusher, sseFrame{Data: string(chunk)})
				}
				_ = writeSSEFrame(w, flusher, sseFrame{Data: `{"id":"chatcmpl-dsml","object":"chat.completion.chunk","created":1,"model":"deepseek-flash","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`})
				_ = writeSSEFrame(w, flusher, sseFrame{Data: `[DONE]`})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "chatcmpl-ns", "model": "deepseek-flash",
				"choices": []any{map[string]any{"index": 0, "message": map[string]any{"role": "assistant", "content": dsml}, "finish_reason": "stop"}},
			})

		case "/anthropic/v1/messages":
			if stream {
				w.Header().Set("Content-Type", "text/event-stream")
				flusher := w.(http.Flusher)
				_ = writeSSEFrame(w, flusher, sseFrame{Event: "message_start", Data: `{"type":"message_start","message":{"id":"msg_a","type":"message","role":"assistant","model":"deepseek-flash","content":[]}}`})
				_ = writeSSEFrame(w, flusher, sseFrame{Event: "content_block_start", Data: `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`})
				runes := []rune(dsml)
				for i := 0; i < len(runes); i += 3 {
					end := i + 3
					if end > len(runes) {
						end = len(runes)
					}
					d, _ := marshalJSONNoEscape(map[string]any{
						"type": "content_block_delta", "index": 0,
						"delta": map[string]any{"type": "text_delta", "text": string(runes[i:end])},
					})
					_ = writeSSEFrame(w, flusher, sseFrame{Event: "content_block_delta", Data: string(d)})
				}
				_ = writeSSEFrame(w, flusher, sseFrame{Event: "content_block_stop", Data: `{"type":"content_block_stop","index":0}`})
				_ = writeSSEFrame(w, flusher, sseFrame{Event: "message_delta", Data: `{"type":"message_delta","delta":{"stop_reason":"end_turn"}}`})
				_ = writeSSEFrame(w, flusher, sseFrame{Event: "message_stop", Data: `{"type":"message_stop"}`})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "msg_ns", "type": "message", "role": "assistant", "model": "deepseek-flash",
				"stop_reason": "end_turn",
				"content":     []any{map[string]any{"type": "text", "text": dsml}},
			})
		}
	}))
	defer upstream.Close()

	handler, err := New(Config{
		UpstreamURL:  upstream.URL,
		UpstreamMode: ModeDeepSeekResponses,
		DeepSeek:     DeepSeekConfig{TargetModel: "deepseek-flash", RestoreResponseModel: true},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Chat streaming
	chatReq := `{"model":"gpt-6-luna","stream":true,"messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"get_info","parameters":{"type":"object","properties":{"target":{"type":"string"}}}}}]}`
	recCS := httptest.NewRecorder()
	handler.ServeHTTP(recCS, httptest.NewRequest(http.MethodPost, "/deepseek/v1/chat/completions", strings.NewReader(chatReq)))
	if recCS.Code != http.StatusOK || strings.Contains(recCS.Body.String(), "DSML") || !strings.Contains(recCS.Body.String(), `"tool_calls"`) || !strings.Contains(recCS.Body.String(), `"finish_reason":"tool_calls"`) {
		t.Fatalf("chat stream DSML recovery failed: %d\n%s", recCS.Code, recCS.Body.String())
	}

	// 2. Chat non-streaming
	chatNSReq := `{"model":"gpt-6-luna","stream":false,"messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"get_info","parameters":{"type":"object","properties":{"target":{"type":"string"}}}}}]}`
	recCN := httptest.NewRecorder()
	handler.ServeHTTP(recCN, httptest.NewRequest(http.MethodPost, "/deepseek/v1/chat/completions", strings.NewReader(chatNSReq)))
	if recCN.Code != http.StatusOK || strings.Contains(recCN.Body.String(), "DSML") || !strings.Contains(recCN.Body.String(), `"finish_reason":"tool_calls"`) || !strings.Contains(recCN.Body.String(), `"name":"get_info"`) {
		t.Fatalf("chat non-stream DSML recovery failed: %d\n%s", recCN.Code, recCN.Body.String())
	}

	// 3. Messages streaming
	msgSReq := `{"model":"claude-sonnet-4-5","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hi"}],"tools":[{"name":"get_info","input_schema":{"type":"object","properties":{"target":{"type":"string"}}}}]}`
	recMS := httptest.NewRecorder()
	handler.ServeHTTP(recMS, httptest.NewRequest(http.MethodPost, "/deepseek/v1/messages", strings.NewReader(msgSReq)))
	if recMS.Code != http.StatusOK || strings.Contains(recMS.Body.String(), "DSML") || !strings.Contains(recMS.Body.String(), `"type":"tool_use"`) || !strings.Contains(recMS.Body.String(), `"stop_reason":"tool_use"`) {
		t.Fatalf("messages stream DSML recovery failed: %d\n%s", recMS.Code, recMS.Body.String())
	}

	// 4. Messages non-streaming
	msgNReq := `{"model":"claude-sonnet-4-5","stream":false,"max_tokens":100,"messages":[{"role":"user","content":"hi"}],"tools":[{"name":"get_info","input_schema":{"type":"object","properties":{"target":{"type":"string"}}}}]}`
	recMN := httptest.NewRecorder()
	handler.ServeHTTP(recMN, httptest.NewRequest(http.MethodPost, "/deepseek/v1/messages", strings.NewReader(msgNReq)))
	if recMN.Code != http.StatusOK || strings.Contains(recMN.Body.String(), "DSML") || !strings.Contains(recMN.Body.String(), `"type":"tool_use"`) || !strings.Contains(recMN.Body.String(), `"stop_reason":"tool_use"`) {
		t.Fatalf("messages non-stream DSML recovery failed: %d\n%s", recMN.Code, recMN.Body.String())
	}
}

func TestDeepSeekMode_TransparentClientCompatibility(t *testing.T) {
	var turn atomic.Int32
	var turn1Req, turn2Req map[string]any

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch turn.Add(1) {
		case 1:
			turn1Req = body
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			emit := func(evType string, data map[string]any) {
				data["type"] = evType
				b, _ := marshalJSONNoEscape(data)
				_ = writeSSEFrame(w, flusher, sseFrame{Event: evType, Data: string(b)})
			}
			emit("response.created", map[string]any{"response": map[string]any{"id": "resp_t1", "model": "deepseek-flash", "status": "in_progress"}})
			emit("response.output_item.added", map[string]any{"output_index": 0, "item": map[string]any{"type": "reasoning", "id": "rs_opaque_1", "content": []any{}}})
			emit("response.reasoning_text.delta", map[string]any{"item_id": "rs_opaque_1", "output_index": 0, "delta": "Checking MCP tool."})
			emit("response.reasoning_text.done", map[string]any{"item_id": "rs_opaque_1", "output_index": 0, "text": "Checking MCP tool."})
			emit("response.output_item.done", map[string]any{
				"output_index": 0,
				"item": map[string]any{
					"type": "reasoning", "id": "rs_opaque_1",
					"content": []any{map[string]any{"type": "reasoning_text", "text": "Checking MCP tool."}},
				},
			})
			// Upstream invokes the sanitized MCP function name and leaks trailing DSML on arguments!
			emit("response.output_item.added", map[string]any{
				"output_index": 1,
				"item":         map[string]any{"type": "function_call", "id": "fc_mcp", "call_id": "call_mcp", "name": "mcp_github_search", "arguments": ""},
			})
			emit("response.function_call_arguments.done", map[string]any{
				"output_index": 1,
				"item_id":      "fc_mcp",
				"name":         "mcp_github_search",
				"arguments":    `{"q":"codex"}</｜｜DSML｜｜ parameter></｜｜DSML｜｜ invoke>`,
			})
			emit("response.output_item.done", map[string]any{
				"output_index": 1,
				"item": map[string]any{
					"type":      "function_call",
					"id":        "fc_mcp",
					"call_id":   "call_mcp",
					"name":      "mcp_github_search",
					"arguments": `{"q":"codex"}</｜｜DSML｜｜ parameter></｜｜DSML｜｜ invoke>`,
				},
			})
			emit("response.completed", map[string]any{
				"response": map[string]any{
					"id":     "resp_t1",
					"model":  "deepseek-flash",
					"status": "completed",
					"output": []any{
						map[string]any{"type": "reasoning", "id": "rs_opaque_1", "content": []any{map[string]any{"type": "reasoning_text", "text": "Checking MCP tool."}}},
						map[string]any{"type": "function_call", "id": "fc_mcp", "call_id": "call_mcp", "name": "mcp_github_search", "arguments": `{"q":"codex"}`},
					},
				},
			})
		case 2:
			turn2Req = body
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "resp_t2", "object": "response", "model": "deepseek-flash", "status": "completed", "output": []any{},
			})
		}
	}))
	defer upstream.Close()

	handler, err := New(Config{
		UpstreamURL:  upstream.URL,
		UpstreamMode: ModeDeepSeekResponses,
		DeepSeek: DeepSeekConfig{
			TargetModel:          "deepseek-flash",
			RestoreResponseModel: true,
			SessionStore:         toolbridge.NewSessionStore(time.Hour, 100),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Turn 1: Unmodified Codex client sends server-side tool_search, dotted MCP function name,
	// reasoning.summary="auto", and include=["reasoning.encrypted_content"].
	req1 := map[string]any{
		"model":     "gpt-6-luna",
		"stream":    true,
		"store":     false,
		"include":   []any{"reasoning.encrypted_content"},
		"reasoning": map[string]any{"effort": "high", "summary": "auto"},
		"input":     "search repos",
		"tools": []any{
			map[string]any{"type": "tool_search", "execution": "server"},
			map[string]any{
				"type":          "function",
				"name":          "mcp.github.search",
				"defer_loading": true,
				"parameters":    map[string]any{"type": "object"},
			},
		},
	}
	b1, _ := json.Marshal(req1)
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(b1)))
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn1 status=%d body=%s", rec1.Code, rec1.Body.String())
	}

	// Verify server-side tool_search was converted to eager loading and dotted name was sanitized.
	upTools := turn1Req["tools"].([]any)
	if len(upTools) != 1 {
		t.Fatalf("expected server tool_search dropped and only eager function kept, got %+v", upTools)
	}
	fn0 := upTools[0].(map[string]any)
	if fn0["name"] != "mcp_github_search" {
		t.Fatalf("expected sanitized tool name mcp_github_search, got %+v", fn0)
	}
	if _, hasDefer := fn0["defer_loading"]; hasDefer {
		t.Fatalf("expected defer_loading stripped when server tool_search dropped: %+v", fn0)
	}
	if fn0["parameters"].(map[string]any)["properties"] == nil {
		t.Fatalf("expected empty properties object injected on object schema: %+v", fn0["parameters"])
	}

	// Verify SSE emitted spec-compliant reasoning_summary_part.{added,done}, synthetic encrypted_content,
	// restored original MCP tool name "mcp.github.search", and repaired JSON arguments without DSML!
	sse := rec1.Body.String()
	for _, want := range []string{
		"event: response.reasoning_summary_part.added",
		"event: response.reasoning_summary_text.delta",
		"event: response.reasoning_summary_text.done",
		"event: response.reasoning_summary_part.done",
		`"encrypted_content":"r2c_rs_rs_opaque_1"`,
		`"name":"mcp.github.search"`,
		`"arguments":"{\"q\":\"codex\"}"`,
	} {
		if !strings.Contains(sse, want) {
			t.Fatalf("SSE missing %q:\n%s", want, sse)
		}
	}
	if strings.Contains(sse, "DSML") {
		t.Fatalf("DSML tail leaked into SSE:\n%s", sse)
	}

	// Turn 2: Stateless client drops reasoning.id and reasoning.content, echoing ONLY encrypted_content!
	// And replays function_call with original dotted name "mcp.github.search".
	req2 := map[string]any{
		"model": "gpt-6-luna",
		"tools": []any{
			map[string]any{"type": "function", "name": "mcp.github.search", "parameters": map[string]any{"type": "object"}},
		},
		"input": []any{
			map[string]any{"type": "message", "role": "user", "content": "search repos"},
			map[string]any{"type": "reasoning", "encrypted_content": "r2c_rs_rs_opaque_1"},
			map[string]any{"type": "function_call", "call_id": "call_mcp", "name": "mcp.github.search", "arguments": `{"q":"codex"}`},
			map[string]any{"type": "function_call_output", "call_id": "call_mcp", "output": "ok"},
		},
	}
	b2, _ := json.Marshal(req2)
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(b2)))
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn2 status=%d body=%s", rec2.Code, rec2.Body.String())
	}

	in2 := turn2Req["input"].([]any)
	if len(in2) != 4 {
		t.Fatalf("turn2 input len = %d: %+v", len(in2), in2)
	}
	r2 := in2[1].(map[string]any)
	if r2["type"] != "reasoning" || r2["content"].([]any)[0].(map[string]any)["text"] != "Checking MCP tool." {
		t.Fatalf("turn2 failed to restore reasoning via encrypted_content without id: %+v", r2)
	}
	fc2 := in2[2].(map[string]any)
	if fc2["name"] != "mcp_github_search" {
		t.Fatalf("turn2 failed to re-sanitize replayed function_call name: %+v", fc2)
	}
}

func TestDeepSeekMode_V4ProModelAwareAndProgressiveDowngrades(t *testing.T) {
	var v4ProReq map[string]any
	var flashAttempts atomic.Int32
	var flashFinalReq map[string]any

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["model"] == "deepseek-v4-pro" {
			v4ProReq = body
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "resp_pro", "object": "response", "model": "deepseek-v4-pro", "status": "completed", "output": []any{}})
			return
		}
		switch flashAttempts.Add(1) {
		case 1:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":{"message":"deepseek_web_search is not supported on this endpoint"}}`)
		case 2:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":{"message":"web_search cannot be used with custom tools"}}`)
		default:
			flashFinalReq = body
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "resp_ok", "object": "response", "model": "deepseek-flash", "status": "completed", "output": []any{}})
		}
	}))
	defer upstream.Close()

	// 1. deepseek-v4-pro proactively converts developer->system, strips images, drops tool_search, uses native web_search.
	hPro, err := New(Config{
		UpstreamURL:  upstream.URL,
		UpstreamMode: ModeDeepSeekResponses,
		DeepSeek:     DeepSeekConfig{TargetModel: "deepseek-v4-pro", MapWebSearch: true, EnableReadURL: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	proBody, _ := json.Marshal(map[string]any{
		"model": "gpt-6-luna",
		"tools": []any{
			map[string]any{"type": "web_search"},
			map[string]any{"type": "tool_search", "execution": "client"},
			map[string]any{"type": "function", "name": "ping", "defer_loading": true},
		},
		"input": []any{
			map[string]any{"type": "message", "role": "developer", "content": "follow policy"},
			map[string]any{"type": "message", "role": "user", "content": []any{
				map[string]any{"type": "input_text", "text": "look at this"},
				map[string]any{"type": "input_image", "image_url": "data:image/png;base64,AAA"},
			}},
		},
	})
	recPro := httptest.NewRecorder()
	hPro.ServeHTTP(recPro, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(proBody)))
	if recPro.Code != http.StatusOK {
		t.Fatalf("pro status=%d body=%s", recPro.Code, recPro.Body.String())
	}
	proIn := v4ProReq["input"].([]any)
	if proIn[0].(map[string]any)["role"] != "system" {
		t.Fatalf("expected developer promoted to system on v4-pro: %+v", proIn[0])
	}
	userParts := proIn[1].(map[string]any)["content"].([]any)
	if userParts[1].(map[string]any)["type"] != "input_text" || userParts[1].(map[string]any)["text"] != "[image omitted]" {
		t.Fatalf("expected image stripped on text-only v4-pro: %+v", userParts)
	}
	proTools := v4ProReq["tools"].([]any)
	if proTools[0].(map[string]any)["type"] != "web_search" {
		t.Fatalf("expected native web_search on v4-pro, got %+v", proTools)
	}

	// 2. Progressive web_search downgrade across 3 attempts until accepted.
	hFlash, err := New(Config{
		UpstreamURL:  upstream.URL,
		UpstreamMode: ModeDeepSeekResponses,
		DeepSeek:     DeepSeekConfig{TargetModel: "deepseek-flash", MapWebSearch: true, EnableReadURL: true, ConflictStrategy: "auto"},
	})
	if err != nil {
		t.Fatal(err)
	}
	flBody, _ := json.Marshal(map[string]any{
		"model": "gpt-6-luna",
		"input": "hi",
		"tools": []any{
			map[string]any{"type": "web_search"},
			map[string]any{"type": "function", "name": "ping"},
		},
	})
	recFl := httptest.NewRecorder()
	hFlash.ServeHTTP(recFl, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(flBody)))
	if recFl.Code != http.StatusOK || flashAttempts.Load() != 3 {
		t.Fatalf("progressive downgrade failed: status=%d attempts=%d body=%s", recFl.Code, flashAttempts.Load(), recFl.Body.String())
	}
	finalTools := flashFinalReq["tools"].([]any)
	if len(finalTools) != 1 || finalTools[0].(map[string]any)["name"] != "ping" {
		t.Fatalf("expected conflicting web_search stripped on final retry, got %+v", finalTools)
	}
}

func TestDeepSeekMode_NestedToolsUnwrapLazyStreamFilterAndDiagnostics(t *testing.T) {
	const dsmlText = "我先查看当前机器。\n\n<｜｜DSML｜｜ calls>\n<｜｜DSML｜｜ invoke name=\"exec\">\n<｜｜DSML｜｜ parameter name=\"input\" string=\"true\">console.log('ok')</｜｜DSML｜｜ parameter>\n</｜｜DSML｜｜ invoke>\n</｜｜DSML｜｜ calls>"

	var seenUpReq map[string]any
	var callNum atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		seenUpReq = body
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		emit := func(evType string, data map[string]any) {
			data["type"] = evType
			b, _ := marshalJSONNoEscape(data)
			_ = writeSSEFrame(w, flusher, sseFrame{Event: evType, Data: string(b)})
		}
		emit("response.created", map[string]any{"response": map[string]any{"id": "resp_diag", "model": "deepseek-flash", "status": "in_progress"}})
		if callNum.Add(1) == 1 {
			// Intentionally OMIT response.output_item.added to verify lazy stream filter init!
			emit("response.output_text.delta", map[string]any{"item_id": "msg_lazy", "output_index": 0, "content_index": 0, "delta": dsmlText})
			emit("response.output_text.done", map[string]any{"item_id": "msg_lazy", "output_index": 0, "content_index": 0, "text": dsmlText})
			emit("response.output_item.done", map[string]any{
				"output_index": 0,
				"item": map[string]any{
					"type": "message", "id": "msg_lazy", "role": "assistant", "phase": "final_answer", "status": "completed",
					"content": []any{map[string]any{"type": "output_text", "text": dsmlText}},
				},
			})
		} else {
			// Turn 2: no tools -> DSML leaks -> must log status=LEAKED with exact reason=empty_allowed_tools!
			emit("response.output_item.added", map[string]any{
				"output_index": 0,
				"item":         map[string]any{"type": "message", "id": "msg_leak", "role": "assistant", "phase": "final_answer", "status": "in_progress", "content": []any{}},
			})
			emit("response.output_text.delta", map[string]any{"item_id": "msg_leak", "output_index": 0, "content_index": 0, "delta": dsmlText})
			emit("response.output_item.done", map[string]any{
				"output_index": 0,
				"item": map[string]any{
					"type": "message", "id": "msg_leak", "role": "assistant", "phase": "final_answer", "status": "completed",
					"content": []any{map[string]any{"type": "output_text", "text": dsmlText}},
				},
			})
		}
		emit("response.completed", map[string]any{"response": map[string]any{"id": "resp_diag", "model": "deepseek-flash", "status": "completed", "output": []any{}}})
	}))
	defer upstream.Close()

	var logBuf bytes.Buffer
	handler, err := New(Config{
		UpstreamURL:  upstream.URL,
		UpstreamMode: ModeDeepSeekResponses,
		Logger:       log.New(&logBuf, "", 0),
		DeepSeek:     DeepSeekConfig{TargetModel: "deepseek-flash", RestoreResponseModel: true},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Nested Chat-style tools (`{"type":"custom","custom":{"name":"exec"}}` and `{"type":"function","function":{"name":"wait"}}`)
	//    must be unwrapped instead of silently dropped, AND lazy filter must recover DSML & flip phase to commentary!
	req1, _ := json.Marshal(map[string]any{
		"model":  "gpt-6-luna",
		"stream": true,
		"input":  "查看当前机器",
		"tools": []any{
			map[string]any{"type": "custom", "custom": map[string]any{"name": "exec", "description": "Run JS"}},
			map[string]any{"type": "function", "function": map[string]any{"name": "wait", "parameters": map[string]any{"type": "object"}}},
		},
	})
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(req1)))
	if rec1.Code != http.StatusOK {
		t.Fatalf("req1 status=%d body=%s", rec1.Code, rec1.Body.String())
	}
	upTools, _ := seenUpReq["tools"].([]any)
	if len(upTools) != 2 {
		t.Fatalf("nested tools were dropped! upstream tools=%+v", seenUpReq["tools"])
	}
	sse1 := rec1.Body.String()
	if strings.Contains(sse1, "DSML") || !strings.Contains(sse1, `"type":"custom_tool_call"`) || !strings.Contains(sse1, `"phase":"commentary"`) {
		t.Fatalf("lazy DSML recovery or phase flip failed:\n%s", sse1)
	}
	logs1 := logBuf.String()
	for _, want := range []string{"raw_tools=2[nested_custom:exec,nested_function:wait]", "sent_tools=2[function:exec,function:wait]", "status=recovered", "lazy_msg=1"} {
		if !strings.Contains(logs1, want) {
			t.Fatalf("expected %q in logs:\n%s", want, logs1)
		}
	}

	// 2. Request with empty tools must log status=LEAKED reason=empty_allowed_tools invokes=[exec] tag_ascii=...
	logBuf.Reset()
	req2, _ := json.Marshal(map[string]any{"model": "gpt-6-luna", "stream": true, "input": "查看当前机器"})
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(req2)))
	if rec2.Code != http.StatusOK {
		t.Fatalf("req2 status=%d", rec2.Code)
	}
	logs2 := logBuf.String()
	for _, want := range []string{"raw_tools=0[]", "status=LEAKED", "reason=empty_allowed_tools", "invokes=[exec]", `\uff5c\uff5cDSML\uff5c\uff5c`} {
		if !strings.Contains(logs2, want) {
			t.Fatalf("expected %q in leak diagnostic logs:\n%s", want, logs2)
		}
	}
}

func TestDeepSeekMode_CodexResponsesLiteCodeModeEndToEnd(t *testing.T) {
	const leakedExecDSML = "我会先收集当前机器信息。\n\n" +
		"<｜｜DSML｜｜ calls>\n" +
		"<｜｜DSML｜｜ invoke name=\"exec\">\n" +
		"<｜｜DSML｜｜ parameter name=\"input\" string=\"true\">const r = await tools.exec_command({cmd: \"uname -a\"});\ntext(r.output);</｜｜DSML｜｜ parameter>\n" +
		"</｜｜DSML｜｜ invoke>\n" +
		"</｜｜DSML｜｜ calls>"

	var upReqs []map[string]any
	var mu sync.Mutex
	var turn atomic.Int32

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		upReqs = append(upReqs, body)
		mu.Unlock()

		n := turn.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		emit := func(evType string, data map[string]any) {
			data["type"] = evType
			b, _ := marshalJSONNoEscape(data)
			_ = writeSSEFrame(w, flusher, sseFrame{Event: evType, Data: string(b)})
		}

		switch n {
		case 1:
			// Turn 1: reasoning WITHOUT summary field + message leaking DSML exec invocation.
			emit("response.created", map[string]any{"response": map[string]any{"id": "resp_rlite_1", "model": "deepseek-flash", "status": "in_progress"}})
			emit("response.output_item.added", map[string]any{
				"output_index": 0,
				"item":         map[string]any{"type": "reasoning", "id": "rs_rlite_1", "status": "in_progress", "content": []any{}},
			})
			emit("response.reasoning_text.delta", map[string]any{"item_id": "rs_rlite_1", "output_index": 0, "content_index": 0, "delta": "Use exec tool."})
			emit("response.output_item.done", map[string]any{
				"output_index": 0,
				"item": map[string]any{
					"type": "reasoning", "id": "rs_rlite_1", "status": "completed",
					"content": []any{map[string]any{"type": "reasoning_text", "text": "Use exec tool."}},
				},
			})
			emit("response.output_item.added", map[string]any{
				"output_index": 1,
				"item":         map[string]any{"type": "message", "id": "msg_rlite_1", "role": "assistant", "phase": "final_answer", "status": "in_progress", "content": []any{}},
			})
			emit("response.output_text.delta", map[string]any{"item_id": "msg_rlite_1", "output_index": 1, "content_index": 0, "delta": leakedExecDSML})
			emit("response.output_text.done", map[string]any{"item_id": "msg_rlite_1", "output_index": 1, "content_index": 0, "text": leakedExecDSML})
			emit("response.output_item.done", map[string]any{
				"output_index": 1,
				"item": map[string]any{
					"type": "message", "id": "msg_rlite_1", "role": "assistant", "phase": "final_answer", "status": "completed",
					"content": []any{map[string]any{"type": "output_text", "text": leakedExecDSML}},
				},
			})
			emit("response.completed", map[string]any{"response": map[string]any{"id": "resp_rlite_1", "model": "deepseek-flash", "status": "completed", "output": []any{}}})

		default:
			// Turn 2 / Turn 3: final answer or bridged tool_search call.
			emit("response.created", map[string]any{"response": map[string]any{"id": "resp_rlite_2", "model": "deepseek-flash", "status": "in_progress"}})
			if n == 3 {
				emit("response.output_item.added", map[string]any{
					"output_index": 0,
					"item":         map[string]any{"type": "function_call", "id": "fc_ts", "call_id": "call_ts_1", "name": "tool_search", "arguments": "", "status": "in_progress"},
				})
				emit("response.function_call_arguments.delta", map[string]any{"item_id": "fc_ts", "output_index": 0, "delta": `{"query":"calendar","limit":3}`})
				emit("response.function_call_arguments.done", map[string]any{"item_id": "fc_ts", "output_index": 0, "arguments": `{"query":"calendar","limit":3}`})
				emit("response.output_item.done", map[string]any{
					"output_index": 0,
					"item":         map[string]any{"type": "function_call", "id": "fc_ts", "call_id": "call_ts_1", "name": "tool_search", "arguments": `{"query":"calendar","limit":3}`, "status": "completed"},
				})
			} else {
				emit("response.output_item.added", map[string]any{
					"output_index": 0,
					"item":         map[string]any{"type": "message", "id": "msg_rlite_2", "role": "assistant", "status": "in_progress", "content": []any{}},
				})
				emit("response.output_text.delta", map[string]any{"item_id": "msg_rlite_2", "output_index": 0, "content_index": 0, "delta": "当前机器为 macOS arm64。"})
				emit("response.output_item.done", map[string]any{
					"output_index": 0,
					"item": map[string]any{
						"type": "message", "id": "msg_rlite_2", "role": "assistant", "status": "completed",
						"content": []any{map[string]any{"type": "output_text", "text": "当前机器为 macOS arm64。"}},
					},
				})
			}
			emit("response.completed", map[string]any{"response": map[string]any{"id": "resp_rlite_2", "model": "deepseek-flash", "status": "completed", "output": []any{}}})
		}
	}))
	defer upstream.Close()

	var logBuf bytes.Buffer
	handler, err := New(Config{
		UpstreamURL:  upstream.URL,
		UpstreamMode: ModeDeepSeekResponses,
		Logger:       log.New(&logBuf, "", 0),
		DeepSeek: DeepSeekConfig{
			TargetModel:              "deepseek-flash",
			RestoreResponseModel:     true,
			MapWebSearch:             true,
			EnableReadURL:            true,
			MirrorReasoningToSummary: false, // Default in production: summary must STILL be [] (never missing/null)!
			SessionStore:             toolbridge.NewSessionStore(time.Hour, 128),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	additionalToolsItem := map[string]any{
		"id":   "at_codex_1",
		"type": "additional_tools",
		"role": "developer",
		"tools": []any{
			map[string]any{
				"type":        "namespace",
				"name":        "functions",
				"description": "",
				"tools": []any{
					map[string]any{"type": "custom", "name": "exec", "description": "Execute JS in Codex code mode."},
					map[string]any{"type": "custom", "name": "apply_patch", "description": "Patch files."},
					map[string]any{"type": "function", "name": "wait", "parameters": map[string]any{"type": "object", "properties": map[string]any{}}},
				},
			},
			map[string]any{
				"type":        "namespace",
				"name":        "web",
				"description": "Standalone web tools",
				"tools": []any{
					map[string]any{"type": "function", "name": "run", "parameters": map[string]any{"type": "object", "properties": map[string]any{}}},
				},
			},
			map[string]any{
				"type":        "tool_search",
				"execution":   "client",
				"description": "BM25 deferred tool search",
				"parameters": map[string]any{
					"type":       "object",
					"properties": map[string]any{"query": map[string]any{"type": "string"}, "limit": map[string]any{"type": "integer"}},
					"required":   []any{"query"},
				},
			},
		},
	}

	// Turn 1: Exact Codex gpt-6-luna Responses Lite payload (no top-level tools or instructions).
	turn1Req, _ := json.Marshal(map[string]any{
		"model":               "gpt-6-luna",
		"stream":              true,
		"store":               false,
		"parallel_tool_calls": false,
		"tool_choice":         "auto",
		"include":             []any{"reasoning.encrypted_content"},
		"reasoning":           map[string]any{"effort": "ultra", "context": "all_turns"},
		"client_metadata":     map[string]any{"x-codex-turn-metadata": "{}"},
		"prompt_cache_key":    "sess_1",
		"text":                map[string]any{"verbosity": "medium"},
		"input": []any{
			additionalToolsItem,
			map[string]any{
				"id":   "msg_dev",
				"type": "message",
				"role": "developer",
				"content": []any{
					map[string]any{"type": "input_text", "text": "You are Codex in code mode."},
				},
				"internal_chat_message_metadata_passthrough": map[string]any{"content_item_kinds": []any{"model.base_instructions"}},
			},
			map[string]any{
				"id":   "msg_user",
				"type": "message",
				"role": "user",
				"content": []any{
					map[string]any{"type": "input_text", "text": "查看当前机器"},
				},
			},
		},
	})
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(turn1Req)))
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn1 status=%d body=%s", rec1.Code, rec1.Body.String())
	}

	up1 := upReqs[0]
	if _, leakedMeta := up1["client_metadata"]; leakedMeta {
		t.Fatalf("client_metadata leaked to DeepSeek: %+v", up1)
	}
	if up1["reasoning"].(map[string]any)["effort"] != "max" {
		t.Fatalf("expected effort ultra->max, got %+v", up1["reasoning"])
	}
	up1Tools, _ := up1["tools"].([]any)
	if len(up1Tools) != 5 {
		t.Fatalf("expected 5 tools extracted from additional_tools (exec, apply_patch, wait, web__run, tool_search), got %d: %+v", len(up1Tools), up1Tools)
	}
	up1In := up1["input"].([]any)
	if len(up1In) != 2 {
		t.Fatalf("expected additional_tools stripped from DeepSeek input (leaving developer+user), got %d: %+v", len(up1In), up1In)
	}

	sse1 := rec1.Body.String()
	if strings.Contains(sse1, "DSML") {
		t.Fatalf("DSML leaked in Turn 1 SSE:\n%s", sse1)
	}
	if strings.Contains(sse1, `"namespace":"functions"`) || strings.Contains(sse1, "functions__exec") {
		t.Fatalf("default 'functions' namespace leaked to client:\n%s", sse1)
	}
	for _, want := range []string{
		`"type":"reasoning"`,
		`"summary":[]`,
		`"encrypted_content":"r2c_rs_rs_rlite_1"`,
		`"type":"custom_tool_call"`,
		`"name":"exec"`,
		`"type":"response.custom_tool_call_input.delta"`,
		`"call_id":"call_`,
	} {
		if !strings.Contains(sse1, want) {
			t.Fatalf("Turn 1 SSE missing %q:\n%s", want, sse1)
		}
	}
	if !strings.Contains(logBuf.String(), "add_tools=5[") || !strings.Contains(logBuf.String(), "recover_dsml=true") {
		t.Fatalf("expected add_tools and recover_dsml=true in diagnostic logs:\n%s", logBuf.String())
	}

	// Turn 2: Codex stateless replay with incremental additional_tools, custom_tool_call in "functions" namespace,
	// structured array output with input_image + internal metadata, and omitted reasoning (verifies thinking-mode placeholder synthesis!).
	turn2Req, _ := json.Marshal(map[string]any{
		"model":               "gpt-6-luna",
		"stream":              true,
		"parallel_tool_calls": false,
		"tool_choice":         "auto",
		"reasoning":           map[string]any{"effort": "high"},
		"input": []any{
			additionalToolsItem,
			map[string]any{"type": "message", "role": "developer", "content": []any{map[string]any{"type": "input_text", "text": "You are Codex."}}},
			map[string]any{"type": "message", "role": "user", "content": []any{map[string]any{"type": "input_text", "text": "查看当前机器"}}},
			// Intentionally omit reasoning before custom_tool_call to verify dsEnsureThinkingReasoningItems safeguard!
			map[string]any{
				"type":      "custom_tool_call",
				"call_id":   "call_exec_1",
				"name":      "exec",
				"namespace": "functions",
				"input":     `const r = await tools.exec_command({cmd: "uname -a"}); text(r.output);`,
			},
			map[string]any{
				"type":    "custom_tool_call_output",
				"call_id": "call_exec_1",
				"output": []any{
					map[string]any{
						"type": "input_text",
						"text": "Darwin arm64",
					},
					map[string]any{
						"type":                                       "input_image",
						"image_url":                                  "data:image/png;base64,AAA",
						"detail":                                     "original",
						"internal_chat_message_metadata_passthrough": map[string]any{"provenance": "tool"},
					},
				},
			},
			map[string]any{
				"id":   "at_codex_2",
				"type": "additional_tools",
				"role": "developer",
				"tools": []any{
					map[string]any{
						"type": "namespace",
						"name": "functions",
						"tools": []any{
							map[string]any{"type": "function", "name": "view_image", "parameters": map[string]any{"type": "object", "properties": map[string]any{}}},
						},
					},
				},
			},
			map[string]any{"type": "compaction_trigger"},
		},
	})
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(turn2Req)))
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn2 status=%d body=%s", rec2.Code, rec2.Body.String())
	}

	up2 := upReqs[1]
	up2Tools := up2["tools"].([]any)
	if len(up2Tools) != 6 {
		t.Fatalf("expected 6 merged tools after incremental additional_tools, got %d: %+v", len(up2Tools), up2Tools)
	}
	up2In := up2["input"].([]any)
	// developer, user, synthesized reasoning, function_call(exec), function_call_output
	if len(up2In) != 5 {
		t.Fatalf("expected 5 normalized Turn-2 input items, got %d: %+v", len(up2In), up2In)
	}
	if up2In[2].(map[string]any)["type"] != "reasoning" {
		t.Fatalf("expected synthesized reasoning item before function_call in thinking mode, got %+v", up2In[2])
	}
	fc2 := up2In[3].(map[string]any)
	if fc2["type"] != "function_call" || fc2["name"] != "exec" {
		t.Fatalf("expected custom_tool_call(namespace=functions,name=exec) to normalize to function_call(exec), got %+v", fc2)
	}
	fco2 := up2In[4].(map[string]any)
	outParts := fco2["output"].([]any)
	imgPart := outParts[1].(map[string]any)
	if _, leakedPassthrough := imgPart["internal_chat_message_metadata_passthrough"]; leakedPassthrough {
		t.Fatalf("internal_chat_message_metadata_passthrough leaked in tool output image: %+v", imgPart)
	}

	// Turn 3: Client tool_search + web_search together -> tool_search bridged as function and reverse-translated to tool_search_call!
	turn3Req, _ := json.Marshal(map[string]any{
		"model":  "gpt-6-luna",
		"stream": true,
		"input": []any{
			map[string]any{
				"type": "additional_tools",
				"role": "developer",
				"tools": []any{
					map[string]any{"type": "web_search"},
					map[string]any{
						"type":        "tool_search",
						"execution":   "client",
						"description": "BM25 search",
						"parameters":  map[string]any{"type": "object", "properties": map[string]any{"query": map[string]any{"type": "string"}}},
					},
				},
			},
			map[string]any{"type": "message", "role": "user", "content": "search calendar tools"},
		},
	})
	rec3 := httptest.NewRecorder()
	handler.ServeHTTP(rec3, httptest.NewRequest(http.MethodPost, "/deepseek/v1/responses", bytes.NewReader(turn3Req)))
	if rec3.Code != http.StatusOK {
		t.Fatalf("turn3 status=%d body=%s", rec3.Code, rec3.Body.String())
	}
	sse3 := rec3.Body.String()
	for _, want := range []string{
		`"type":"tool_search_call"`,
		`"execution":"client"`,
		`"query":"calendar"`,
	} {
		if !strings.Contains(sse3, want) {
			t.Fatalf("Turn 3 bridged tool_search_call missing %q:\n%s", want, sse3)
		}
	}
}
