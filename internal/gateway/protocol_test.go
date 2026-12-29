package gateway

import (
	"bytes"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lieyan/responses2chat/internal/toolbridge"
)

func protocolJSON(t *testing.T, raw string) map[string]any {
	t.Helper()
	obj, err := decodeJSONObject(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	return obj
}

func liteRequest(t *testing.T, cfg DeepSeekConfig, raw string) *dsTransformedRequest {
	t.Helper()
	tr, err := transformDeepSeekResponsesRequest(protocolJSON(t, raw), cfg, dsTransformFlags{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func TestResponsesLiteSearchReplacementAndSelection(t *testing.T) {
	cfg := DeepSeekConfig{SessionStore: toolbridge.NewSessionStore(time.Hour, 10), MapWebSearch: true}
	defer cfg.SessionStore.Close()
	one := liteRequest(t, cfg, `{"model":"lite","input":[
		{"type":"additional_tools","tools":[
			{"type":"namespace","name":"functions","tools":[{"type":"custom","name":"exec","defer_loading":true}]},
			{"type":"namespace","name":"docs","tools":[{"type":"function","name":"old"}]},
			{"type":"tool_search","execution":"client","parameters":{"type":"object"}}
		]},
		{"type":"tool_search_call","call_id":"ts","execution":"client","arguments":{"query":"docs"}},
		{"type":"tool_search_output","call_id":"ts","execution":"client","tools":[
			{"type":"namespace","name":"docs","tools":[{"type":"function","name":"found"}]},
			{"type":"namespace","name":"mail","tools":[{"type":"custom","name":"read"}]}
		]}
	]}`)
	wire := dsExtractOutputMaps(one.payload["input"])
	found := dsExtractOutputMaps(wire[len(wire)-1]["tools"])
	if len(found) != 2 || found[0]["name"] != "docs__found" || found[1]["name"] != "mail__read" || len(one.payload["tools"].([]any)) != 3 {
		t.Fatalf("native tool search definitions: %v", one.payload)
	}
	dsSaveTurnToStore(cfg.SessionStore, "one", one, nil)

	two := liteRequest(t, cfg, `{"model":"lite","previous_response_id":"one","input":[
		{"type":"additional_tools","tools":[
			{"type":"namespace","name":"docs","tools":[{"type":"function","name":"new"}]},
			{"type":"web_search"}
		]}
	]}`)
	wire = dsExtractOutputMaps(two.payload["input"])
	if len(wire) != 2 || wire[0]["name"] != "tool_search" || wire[1]["type"] != "function_call_output" || wire[1]["call_id"] != "ts" {
		t.Fatalf("search fallback lost its result: %v", wire)
	}
	if strings.Contains(dsStringifyAny(two.payload), "defer_loading") || len(two.payload["tools"].([]any)) != 5 {
		t.Fatalf("wrapped search with web: %v", two.payload)
	}
	body, err := transformDeepSeekNonStreamResponse([]byte(`{"id":"two","output":[
		{"type":"message","content":"<|DSML| invoke name='docs__old'/>"},
		{"type":"message","content":"<|DSML| invoke name='docs__found'/>"},
		{"type":"message","content":"<|DSML| invoke name='mail.read'>look</|DSML| invoke>"},
		{"type":"message","content":"<|DSML| invoke name='docs.new'/>"}
	]}`), two, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	items := dsExtractOutputMaps(protocolJSON(t, string(body))["output"])
	if len(items) != 4 || items[0]["type"] != "message" || items[1]["type"] != "message" ||
		items[2]["type"] != "custom_tool_call" || items[2]["namespace"] != "mail" || items[2]["input"] != "look" ||
		items[3]["namespace"] != "docs" || items[3]["name"] != "new" {
		t.Fatalf("wrong tool identities after replacing docs: %s", body)
	}
	three := liteRequest(t, cfg, `{"model":"lite","previous_response_id":"two","input":"next",
		"tool_choice":{"type":"allowed_tools","mode":"required","tools":[{"type":"custom","namespace":"functions","name":"exec"}]}}`)
	defs := dsExtractOutputMaps(three.payload["tools"])
	if len(defs) != 1 || defs[0]["name"] != "exec" || three.payload["tool_choice"] != "required" {
		t.Fatalf("wrong tools sent to DeepSeek: %v", three.payload)
	}
	body, err = transformDeepSeekNonStreamResponse([]byte(`{"id":"three","tool_choice":"required","output":[
		{"type":"message","content":"<|DSML| invoke name='docs.new'/>"},
		{"type":"message","content":"<|DSML| invoke name='functions.exec'>print(1)</|DSML| invoke>"}
	]}`), three, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	threeResp := protocolJSON(t, string(body))
	if asMap(threeResp["tool_choice"])["type"] != "allowed_tools" {
		t.Fatalf("upstream mode leaked through the Responses choice: %s", body)
	}
	items = dsExtractOutputMaps(threeResp["output"])
	if len(items) != 2 || items[0]["type"] != "message" || items[1]["type"] != "custom_tool_call" || items[1]["input"] != "print(1)" {
		t.Fatalf("DSML escaped tool_choice: %s", body)
	}
	four := liteRequest(t, cfg, `{"model":"lite","previous_response_id":"three","input":"again","tool_choice":{"type":"function","namespace":"docs","name":"new"}}`)
	if asMap(four.payload["tool_choice"])["name"] != "docs__new" || len(four.payload["tools"].([]any)) != 5 {
		t.Fatalf("per-turn selection leaked to next turn: %v", four.payload)
	}
}

func TestResponsesLiteStreamOutputOrderAndParts(t *testing.T) {
	cfg := DeepSeekConfig{SessionStore: toolbridge.NewSessionStore(time.Hour, 10), RestoreResponseModel: true}
	defer cfg.SessionStore.Close()
	tr := liteRequest(t, cfg, `{"model":"lite","stream":true,"input":[{"type":"additional_tools","tools":[
		{"type":"custom","name":"exec"},{"type":"function","name":"wait"},
		{"type":"namespace","name":"docs","tools":[{"type":"function","name":"get"}]}
	]}]}`)
	var input strings.Builder
	event := func(kind, data string) {
		input.WriteString("event: " + kind + "\ndata: " + strings.ReplaceAll(data, "\n", "") + "\n\n")
	}
	event("response.output_item.added", `{"output_index":0,"item":{"id":"a","call_id":"c1","type":"function_call","name":"exec"}}`)
	event("response.output_item.added", `{"output_index":1,"item":{"id":"b","call_id":"c2","type":"function_call","name":"docs__get"}}`)
	event("response.function_call_arguments.delta", `{"item_id":"b","delta":"{\"page\":1}"}`)
	event("response.output_item.done", `{"output_index":1,"item":{"id":"b","type":"function_call","name":"docs__get"}}`)
	event("response.function_call_arguments.delta", `{"item_id":"a","delta":"{\"input\":\"he"}`)
	event("response.function_call_arguments.done", `{"item_id":"a","arguments":"{\"input\":\"hello\"}"}`)
	event("response.output_item.done", `{"output_index":0,"item":{"id":"a","type":"function_call","name":"exec"}}`)
	event("response.output_item.added", `{"output_index":2,"item":{"id":"m","type":"message","content":[]}}`)
	event("response.content_part.added", `{"item_id":"m","content_index":0,"part":{"type":"output_text","text":""}}`)
	event("response.output_text.delta", `{"item_id":"m","content_index":0,"delta":"first"}`)
	event("response.content_part.done", `{"item_id":"m","content_index":0,"part":{"type":"output_text","text":"first","annotations":[{"type":"url_citation","url":"https://example.org"}]}}`)
	event("response.output_text.delta", `{"item_id":"m","content_index":1,"delta":"<|DSML| invoke name='exec'>x</|DSML| invoke>"}`)
	event("response.output_text.done", `{"item_id":"m","content_index":1}`)
	event("response.output_text.delta", `{"item_id":"m","content_index":2,"delta":"second<|DSML| invoke name='docs.get'/>"}`)
	event("response.output_item.done", `{"output_index":2,"item":{"type":"message","id":"m","phase":"final_answer","content":[
		{"type":"output_text","text":"first"},{"type":"output_text","text":"<|DSML| invoke name='exec'>x</|DSML| invoke>"},{"type":"output_text","text":"second<|DSML| invoke name='docs.get'/>"}
	]}}`)
	event("response.output_item.added", `{"output_index":3,"item":{"id":"plain","call_id":"c3","type":"function_call","name":"wait"}}`)
	event("response.function_call_arguments.delta", `{"item_id":"plain","delta":"{\"ms\":50}"} `)
	event("response.output_item.done", `{"output_index":3,"item":{"id":"plain","type":"function_call"}}`)
	event("response.completed", `{"response":{"id":"turn","model":"deepseek-flash","output":[
		{"id":"a"},{"id":"b"},{"id":"m"},{"id":"plain"},
		{"id":"last","call_id":"c4","type":"function_call","name":"exec","arguments":"{\"input\":\"last\"}"}
	]}}`)
	rec := httptest.NewRecorder()
	if err := streamRewriteDeepSeekResponses(rec, strings.NewReader(input.String()), tr, cfg, 1<<20, nil); err != nil {
		t.Fatal(err)
	}
	var completed map[string]any
	done := map[int]map[string]any{}
	parts := map[int]map[string]any{}
	custom := map[string]string{}
	err := readSSE(rec.Body, 1<<20, func(kind, data string) error {
		ev := protocolJSON(t, data)
		if ev["type"] != kind {
			t.Fatalf("missing event type: %s", data)
		}
		switch kind {
		case "response.content_part.done":
			if ev["item_id"] == "m" {
				i, _ := dsIntVal(ev["content_index"])
				parts[i] = asMap(ev["part"])
			}
		case "response.custom_tool_call_input.delta":
			custom[stringValue(ev["item_id"])] += stringValue(ev["delta"])
		case "response.output_item.done":
			i, _ := dsIntVal(ev["output_index"])
			done[i] = asMap(ev["item"])
		case "response.completed":
			completed = asMap(ev["response"])
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	out := dsExtractOutputMaps(completed["output"])
	if len(out) != 7 || completed["model"] != "lite" || custom["a"] != "hello" || out[0]["input"] != "hello" || out[1]["arguments"] != `{"page":1}` ||
		out[2]["phase"] != "commentary" || out[3]["input"] != "x" || out[4]["namespace"] != "docs" ||
		out[5]["arguments"] != `{"ms":50}` || out[5]["name"] != "wait" || out[6]["id"] != "last" || custom["last"] != "last" {
		t.Fatalf("incomplete or reordered stream: %v deltas=%q", completed, custom)
	}
	content := dsExtractOutputMaps(out[2]["content"])
	if len(content) != 2 || content[0]["text"] != "first" || content[1]["text"] != "second" || len(content[0]["annotations"].([]any)) != 1 ||
		!reflect.DeepEqual(parts[0], content[0]) || !reflect.DeepEqual(parts[1], content[1]) {
		t.Fatalf("lost or inconsistent message parts: %v vs %v", parts, content)
	}
	snap, ok := cfg.SessionStore.GetSession("turn")
	if !ok || len(snap.HistoryItems) != len(out) {
		t.Fatalf("missing history: %v", snap)
	}
	for i, it := range out {
		if !reflect.DeepEqual(it, done[i]) || snap.HistoryItems[i]["id"] != it["id"] {
			t.Fatalf("item %d disagrees with done or replay: %v vs %v vs %v", i, it, done[i], snap.HistoryItems[i])
		}
	}
}

func TestDeepSeekDisableDSML(t *testing.T) {
	const markup = "<|DSML| invoke name='exec'>text</|DSML| invoke>"
	const literal = "code</|DSML| calls>"
	const wrapped = `{"type":"function_call","id":"f","call_id":"c","name":"exec","arguments":"{\"input\":\"code</|DSML| calls>\"}"}`
	for _, tc := range []struct{ path, request, body, stream, unwanted string }{
		{"responses", `"input":[{"type":"additional_tools","tools":[{"type":"namespace","name":"functions","tools":[{"type":"custom","name":"exec"}]}]}]`,
			`{"model":"deepseek-flash","output":[{"type":"message","content":"` + markup + `"},` + wrapped + `]}`,
			`data: {"type":"response.output_text.delta","item_id":"m","output_index":0,"content_index":0,"delta":"` + markup + `"}

data: {"type":"response.output_item.done","output_index":0,"item":{"id":"m","type":"message","content":"` + markup + `"}}

data: {"type":"response.output_item.done","output_index":1,"item":` + wrapped + `}

data: {"type":"response.completed","response":{"model":"deepseek-flash","output":[]}}

`, `"input":"text"`},
		{"chat/completions", `"messages":[],"tools":[{"type":"function","function":{"name":"exec"}}]`,
			`{"model":"deepseek-flash","choices":[{"message":{"content":"` + markup + `"},"finish_reason":"stop"}]}`,
			`data: {"model":"deepseek-flash","choices":[{"index":0,"delta":{"content":"` + markup + `"},"finish_reason":"stop"}]}

data: [DONE]

`, `"tool_calls"`},
		{"messages", `"messages":[],"max_tokens":40,"tools":[{"name":"exec","input_schema":{"type":"object"}}]`,
			`{"model":"deepseek-flash","content":[{"type":"text","text":"` + markup + `"}],"stop_reason":"end_turn"}`,
			`data: {"type":"message_start","message":{"model":"deepseek-flash"}}

data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"` + markup + `"}}

data: {"type":"content_block_stop","index":0}

`, `"tool_use"`},
	} {
		t.Run(tc.path, func(t *testing.T) {
			var logs bytes.Buffer
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				body, ct := tc.body, "application/json"
				if r.Header.Get("Accept") == "text/event-stream" {
					body, ct = tc.stream, "text/event-stream"
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {ct}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			})}
			h, err := New(Config{UpstreamMode: ModeDual, Logger: log.New(&logs, "", 0), DeepSeek: DeepSeekConfig{
				UpstreamURL: "https://upstream.invalid", HTTPClient: client, DisableDSML: true, RestoreResponseModel: true,
			}})
			if err != nil {
				t.Fatal(err)
			}
			for _, stream := range []string{"false", "true"} {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/deepseek/v1/"+tc.path, strings.NewReader(`{"model":"lite","stream":`+stream+`,`+tc.request+`}`)))
				got := rec.Body.String()
				if rec.Code != 200 || !strings.Contains(got, markup) || strings.Contains(got, tc.unwanted) || !strings.Contains(got, `"model":"lite"`) || strings.Contains(logs.String(), "status=LEAKED") ||
					(stream == "true" && !strings.Contains(got, "data: ")) {
					t.Fatalf("stream %s, %d: %s\n%s", stream, rec.Code, got, logs.String())
				}
				if tc.path == "responses" && (!strings.Contains(got, `"type":"custom_tool_call"`) || !strings.Contains(got, literal)) {
					t.Fatalf("lost structured call or modified input: %s", got)
				}
			}
		})
	}
}

func TestDeepSeekChatCustomAndFinalDelta(t *testing.T) {
	h := Handler{}
	req, _, tools, err := h.transformDeepSeekChatRequest(protocolJSON(t, `{
		"model":"lite","messages":[{"role":"assistant","tool_calls":[{"id":"old","type":"custom","custom":{"name":"editor","input":"previous"}}]}],
		"tools":[{"type":"custom","custom":{"name":"editor"}},{"type":"function","function":{"name":"other"}}],
		"tool_choice":{"type":"custom","custom":{"name":"editor"}}
	}`), false)
	if err != nil {
		t.Fatal(err)
	}
	history := asMap(req["messages"].([]any)[0])["tool_calls"].([]any)
	if asMap(asMap(history[0])["function"])["arguments"] != `{"input":"previous"}` || !reflect.DeepEqual(req["tool_choice"], chatFunctionChoice("editor")) {
		t.Fatalf("custom choice or history lost: %v", req)
	}
	body := dsRewriteChatNonStreamResponse([]byte(`{"choices":[{"message":{
		"content":"<|DSML| invoke name='other'/>",
		"tool_calls":[{"id":"c","type":"function","function":{"name":"editor","arguments":"{\"input\":\"ok\"}"}}]}}]}`), "", false, tools, nil)
	msg := asMap(asMap(protocolJSON(t, string(body))["choices"].([]any)[0])["message"])
	calls := msg["tool_calls"].([]any)
	if len(calls) != 1 || asMap(asMap(calls[0])["custom"])["input"] != "ok" || !strings.Contains(stringValue(msg["content"]), "other") {
		t.Fatalf("wrong native custom or forced choice: %s", body)
	}
	const chunks = `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"edi","arguments":"{\"input\":\"a"}}]}}]}

data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"tor","arguments":"b\"}"}}]},"finish_reason":"tool_calls"},{"index":1,"delta":{"content":"hello "},"finish_reason":"stop"}],"usage":{"total_tokens":5}}

data: [DONE]

`
	rec := httptest.NewRecorder()
	if err := streamRewriteDeepSeekChat(rec, strings.NewReader(chunks), "", false, tools, 1<<20, nil); err != nil {
		t.Fatal(err)
	}
	got := rec.Body.String()
	if !strings.Contains(got, `"input":"ab"`) || !strings.Contains(got, `"type":"custom"`) || strings.Contains(got, `"function"`) ||
		!strings.Contains(got, `"content":"hello "`) || strings.Count(got, `"usage"`) != 1 {
		t.Fatalf("lost custom fragments, tail or usage: %s", got)
	}
}

func TestResponsesBridgeAliasesAndReplay(t *testing.T) {
	const raw = `{"model":"lite","tools":[
		{"type":"namespace","name":"docs","tools":[{"type":"function","name":"get"}]},
		{"type":"function","name":"docs__get"},{"type":"local_shell"}
	],"tool_choice":{"type":"allowed_tools","mode":"required","tools":[{"type":"function","name":"docs__get"}]},
	"input":[
		{"type":"local_shell_call","id":"ls","call_id":"cmd","action":{"type":"exec","command":["pwd"]}},
		{"type":"local_shell_call_output","id":"ls","output":"ok"},
		{"type":"function_call","namespace":"docs","name":"get","call_id":"c","arguments":"{}"},
		{"type":"function_call_output","call_id":"c","output":[{"type":"input_text","text":"screen"},{"type":"input_image","image_url":"https://example.org/img"}]}
	]}`
	chat, meta, err := convertRequestWithOptions([]byte(raw), false, true)
	if err != nil {
		t.Fatal(err)
	}
	tools := dsExtractOutputMaps(chat["tools"])
	msgs := dsExtractOutputMaps(chat["messages"])
	allowed := asMap(asMap(chat["tool_choice"])["allowed_tools"])
	if len(tools) != 3 || toolName(tools[0]) == "docs__get" || toolName(tools[1]) != "docs__get" ||
		allowed["mode"] != "required" || !reflect.DeepEqual(allowed["tools"], []any{chatFunctionChoice("docs__get")}) ||
		msgs[1]["tool_call_id"] != "cmd" || len(msgs[3]["content"].([]any)) != 1 ||
		toolName(asMap(msgs[2]["tool_calls"].([]any)[0])) != toolName(tools[0]) {
		t.Fatalf("incorrect Chat request: %v", chat)
	}
	resp, err := convertResponse([]byte(`{"choices":[{"index":0,"message":{"role":"assistant","tool_calls":[{"id":"id","type":"function","function":{"name":"docs__get","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`), meta)
	if err != nil {
		t.Fatal(err)
	}
	out := dsExtractOutputMaps(resp["output"])
	if len(out) != 1 || out[0]["name"] != "docs__get" || out[0]["namespace"] != nil || asMap(resp["tool_choice"])["type"] != "allowed_tools" {
		t.Fatalf("top-level function was reclassified: %v", resp)
	}
	ds := liteRequest(t, DeepSeekConfig{}, raw)
	items := dsExtractOutputMaps(ds.payload["input"])
	if len(items) != 4 || items[1]["call_id"] != "cmd" || items[1]["output"] != "ok" || len(items[3]["output"].([]any)) != 2 {
		t.Fatalf("lost DeepSeek local shell pairing or image: %v", items)
	}
	bad := strings.Replace(raw, `"tools":[{"type":"function","name":"docs__get"}]`, `"tools":[{"type":"function","name":"missing"}]`, 1)
	if _, _, err := convertRequestWithOptions([]byte(bad), false, true); err == nil {
		t.Fatal("accepted unknown allowed tool")
	}
	if _, err := transformDeepSeekResponsesRequest(protocolJSON(t, bad), DeepSeekConfig{}, dsTransformFlags{}, nil); err == nil {
		t.Fatal("DeepSeek accepted unknown allowed tool")
	}
}

func TestConvertStreamNestedNamedError(t *testing.T) {
	rec := httptest.NewRecorder()
	err := convertStream(rec, strings.NewReader("event: error\ndata: "+`{"error":{"code":"capacity","param":"model","message":"capacity exceeded"}}`+"\n\n"), streamTestMeta(t), 1<<20)
	event := findStreamEvent(t, rec.Body.String(), "error")
	failed := findStreamEvent(t, rec.Body.String(), "response.failed")
	if err == nil || event["param"] != "model" || event["code"] != "capacity" || event["message"] != "capacity exceeded" ||
		asMap(asMap(failed["response"])["error"])["code"] != "capacity" {
		t.Fatalf("lost nested error: %s", rec.Body)
	}
}
