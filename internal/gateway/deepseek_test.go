package gateway

import (
	"bytes"
	"encoding/json"
	"io"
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

	// Note: passing upstream.URL + "/v1" verifies DeepSeekRootURL trims trailing /v1!
	handler, err := New(Config{
		UpstreamURL:  upstream.URL + "/v1",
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

	// Turn 1
	r1 := post(map[string]any{
		"model":        "gpt-5.3-codex",
		"instructions": "You are Codex.",
		"input":        "Patch main.go",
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
	mu.Lock()
	b2 := turn2Body
	mu.Unlock()
	if b2["instructions"] != "You are Codex." {
		t.Fatalf("turn2 did not inherit instructions: %+v", b2)
	}
	if _, hasPrev := b2["previous_response_id"]; hasPrev {
		t.Fatal("turn2 leaked previous_response_id to stateless upstream")
	}
	in2 := b2["input"].([]any)
	if len(in2) != 4 || in2[1].(map[string]any)["type"] != "reasoning" {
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
			map[string]any{"type": "tool_search", "execution": "server"},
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
