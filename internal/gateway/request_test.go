package gateway

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestConvertRequestPreservesCompatibleContext(t *testing.T) {
	body := []byte(`{
  "model": "test-model",
  "instructions": "top-level guidance",
  "input": [
    {"role":"system","content":[{"type":"input_text","text":"system context"}]},
    {"role":"developer","content":"developer context"},
    {"role":"user","content":[
      {"type":"input_text","text":"look"},
      {"type":"input_image","image_url":"https://example.com/a.png","detail":"high"},
      {"type":"input_file","file_id":"file_123","filename":"a.pdf"},
      {"type":"input_file","file_url":"https://example.com/unsupported.pdf"}
    ]},
    {"type":"reasoning","id":"rs_1","summary":[]},
    {"type":"message","role":"assistant","content":[
      {"type":"output_text","text":"I will call it"},
      {"type":"refusal","refusal":"not this part"}
    ]},
    {"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{\"q\":\"x\"}"},
    {"type":"function_call","id":"fc_2","call_id":"call_2","name":"lookup","arguments":"{\"q\":\"y\"}"},
    {"type":"function_call_output","call_id":"call_1","output":[{"type":"input_text","text":"result"}]},
    {"type":"mcp_call","id":"mcp_1"}
  ],
  "max_output_tokens": 321,
  "reasoning": {"effort":"high","summary":"auto"},
  "text": {"format":{"type":"json_schema","name":"answer","schema":{"type":"object"},"strict":true},"verbosity":"low"},
  "tools": [
    {"type":"web_search_preview"},
    {"type":"function","name":"lookup","description":"Lookup","parameters":{"type":"object"},"strict":true}
  ],
  "tool_choice": {"type":"function","name":"lookup"},
  "top_logprobs": 2,
	"store": true,
  "stream": true,
  "previous_response_id": "resp_unsupported",
  "conversation": "conv_unsupported",
  "background": true
}`)

	got, meta, err := convertRequest(body, false)
	if err != nil {
		t.Fatal(err)
	}
	if !meta.stream {
		t.Fatal("stream flag was not preserved")
	}
	if got["max_completion_tokens"] != json.Number("321") {
		t.Fatalf("max token mapping = %#v", got["max_completion_tokens"])
	}
	if got["reasoning_effort"] != "high" {
		t.Fatalf("reasoning effort = %#v", got["reasoning_effort"])
	}
	if got["verbosity"] != "low" {
		t.Fatalf("verbosity = %#v", got["verbosity"])
	}
	if got["logprobs"] != true || got["top_logprobs"] != json.Number("2") {
		t.Fatalf("logprobs mapping = %#v / %#v", got["logprobs"], got["top_logprobs"])
	}
	if got["store"] != false {
		t.Fatalf("Responses storage must be disabled, got %#v", got["store"])
	}
	for _, dropped := range []string{"previous_response_id", "conversation", "background", "reasoning", "text", "input", "instructions"} {
		if _, exists := got[dropped]; exists {
			t.Errorf("unsupported/source field %q leaked upstream", dropped)
		}
	}

	messages := got["messages"].([]any)
	if len(messages) != 6 {
		t.Fatalf("got %d messages: %#v", len(messages), messages)
	}
	if messages[0].(map[string]any)["role"] != "developer" {
		t.Fatalf("instructions were not prepended: %#v", messages[0])
	}
	userParts := messages[3].(map[string]any)["content"].([]any)
	if len(userParts) != 3 {
		t.Fatalf("unsupported file URL should be dropped, parts=%#v", userParts)
	}
	assistant := messages[4].(map[string]any)
	toolCalls := assistant["tool_calls"].([]any)
	if len(toolCalls) != 2 {
		t.Fatalf("parallel calls were not grouped into assistant message: %#v", assistant)
	}
	toolResult := messages[5].(map[string]any)
	if toolResult["role"] != "tool" || toolResult["tool_call_id"] != "call_1" {
		t.Fatalf("function output mapping = %#v", toolResult)
	}

	tools := got["tools"].([]any)
	if len(tools) != 1 || len(meta.appliedTools) != 1 {
		t.Fatalf("only function tools should survive: %#v", tools)
	}
	wantChoice := map[string]any{"type": "function", "function": map[string]any{"name": "lookup"}}
	if !reflect.DeepEqual(got["tool_choice"], wantChoice) {
		t.Fatalf("tool choice = %#v", got["tool_choice"])
	}
	streamOptions := got["stream_options"].(map[string]any)
	if streamOptions["include_usage"] != true {
		t.Fatalf("stream usage was not forced: %#v", streamOptions)
	}
}

func TestConvertRequestDropsUnsupportedOnly(t *testing.T) {
	got, meta, err := convertRequest([]byte(`{
      "model":"test",
      "input":[
        {"type":"reasoning","id":"r"},
        {"type":"item_reference","id":"i"},
        {"role":"user","content":[{"type":"input_image","file_id":"file_image"}]}
      ],
      "tools":[{"type":"file_search","vector_store_ids":["vs"]}],
      "tool_choice":"required"
    }`), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(got["messages"].([]any)) != 0 {
		t.Fatalf("unsupported context leaked: %#v", got["messages"])
	}
	if _, ok := got["tools"]; ok {
		t.Fatalf("unsupported tools leaked: %#v", got["tools"])
	}
	if got["tool_choice"] != "none" || meta.appliedToolChoice != "none" {
		t.Fatalf("required unsupported tools must degrade to none: %#v", got["tool_choice"])
	}
}

func TestConvertRequestValidatesModel(t *testing.T) {
	for _, body := range []string{
		`{"input":"hi"}`,
		`{"model":42,"input":"hi"}`,
		`{"model":"   ","input":"hi"}`,
		`{"model":"` + strings.Repeat("m", maxModelNameBytes+1) + `","input":"hi"}`,
	} {
		if _, _, err := convertRequest([]byte(body), false); err == nil {
			t.Fatalf("invalid model request was accepted: %.80s", body)
		}
	}
}

func TestConvertRequestRejectsTrailingJSON(t *testing.T) {
	if _, _, err := convertRequest([]byte(`{"model":"m","input":"x"} {"second":true}`), false); err == nil {
		t.Fatal("multiple JSON values must be rejected")
	}
}

func TestConvertRequestRejectsMalformedSupportedItems(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		wantPath string
	}{
		{
			name:     "function arguments",
			input:    `[{"type":"function_call","call_id":"call_1","name":"lookup","arguments":7}]`,
			wantPath: "input[0].arguments",
		},
		{
			name:     "message text part",
			input:    `[{"type":"message","role":"user","content":[{"type":"input_text"}]}]`,
			wantPath: "input[0].content[0].text",
		},
		{
			name:     "function output",
			input:    `[{"type":"function_call_output","call_id":"call_1","output":7}]`,
			wantPath: "input[0].output",
		},
		{
			name:     "non-object item",
			input:    `["message"]`,
			wantPath: "input[0]",
		},
		{
			name:     "invalid item type",
			input:    `[{"type":7}]`,
			wantPath: "input[0].type",
		},
		{
			name:     "empty item type",
			input:    `[{"type":""}]`,
			wantPath: "input[0].type",
		},
		{
			name:     "missing item discriminator",
			input:    `[{"payload":7}]`,
			wantPath: "input[0]",
		},
		{
			name:     "non-object content part",
			input:    `[{"type":"message","role":"user","content":["text"]}]`,
			wantPath: "input[0].content[0]",
		},
		{
			name:     "invalid content part type",
			input:    `[{"type":"message","role":"user","content":[{"type":7}]}]`,
			wantPath: "input[0].content[0].type",
		},
		{
			name:     "invalid call id does not fall back",
			input:    `[{"type":"function_call","call_id":7,"id":"fallback","name":"lookup","arguments":"{}"}]`,
			wantPath: "input[0].call_id",
		},
		{
			name:     "empty image file id",
			input:    `[{"type":"message","role":"user","content":[{"type":"input_image","file_id":""}]}]`,
			wantPath: "input[0].content[0].file_id",
		},
		{
			name:     "empty file data",
			input:    `[{"type":"message","role":"user","content":[{"type":"input_file","file_data":""}]}]`,
			wantPath: "input[0].content[0].file_data",
		},
		{
			name:     "empty file URL",
			input:    `[{"type":"message","role":"user","content":[{"type":"input_file","file_url":""}]}]`,
			wantPath: "input[0].content[0].file_url",
		},
		{
			name:     "non-object tool-output part",
			input:    `[{"type":"function_call_output","call_id":"call_1","output":[7]}]`,
			wantPath: "input[0].output[0]",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(`{"model":"m","input":` + tc.input + `}`)
			if _, _, err := convertRequest(body, false); err == nil || !strings.Contains(err.Error(), tc.wantPath) {
				t.Fatalf("error=%v, want path %q", err, tc.wantPath)
			}
		})
	}
}

func TestConvertRequestRejectsMalformedToolsAndChoices(t *testing.T) {
	tests := []struct {
		name     string
		fields   string
		wantPath string
	}{
		{name: "non-array tools", fields: `"tools":{}`, wantPath: "tools"},
		{name: "non-object tool", fields: `"tools":[7]`, wantPath: "tools[0]"},
		{name: "missing tool type", fields: `"tools":[{"name":"lookup"}]`, wantPath: "tools[0].type"},
		{name: "missing function name", fields: `"tools":[{"type":"function"}]`, wantPath: "tools[0].name"},
		{name: "invalid parameters", fields: `"tools":[{"type":"function","name":"lookup","parameters":7}]`, wantPath: "tools[0].parameters"},
		{name: "invalid choice shape", fields: `"tool_choice":7`, wantPath: "tool_choice"},
		{
			name:     "undefined function choice",
			fields:   `"tools":[{"type":"function","name":"lookup"}],"tool_choice":{"type":"function","name":"missing"}`,
			wantPath: "tool_choice",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(`{"model":"m","input":"hi",` + tc.fields + `}`)
			if _, _, err := convertRequest(body, false); err == nil || !strings.Contains(err.Error(), tc.wantPath) {
				t.Fatalf("error=%v, want path %q", err, tc.wantPath)
			}
		})
	}
}

func TestConvertRequestRejectsMalformedTopLevelOptions(t *testing.T) {
	tests := []struct {
		name     string
		fields   string
		wantPath string
	}{
		{name: "string stream", fields: `"stream":"true"`, wantPath: "stream"},
		{name: "null stream", fields: `"stream":null`, wantPath: "stream"},
		{name: "invalid instructions", fields: `"instructions":7`, wantPath: "instructions"},
		{name: "invalid reasoning", fields: `"reasoning":7`, wantPath: "reasoning"},
		{name: "invalid effort", fields: `"reasoning":{"effort":7}`, wantPath: "reasoning.effort"},
		{name: "invalid text", fields: `"text":7`, wantPath: "text"},
		{name: "invalid verbosity", fields: `"text":{"verbosity":7}`, wantPath: "text.verbosity"},
		{name: "invalid format", fields: `"text":{"format":7}`, wantPath: "text.format"},
		{name: "missing format type", fields: `"text":{"format":{}}`, wantPath: "text.format.type"},
		{name: "missing schema name", fields: `"text":{"format":{"type":"json_schema","schema":{}}}`, wantPath: "text.format.name"},
		{name: "missing schema", fields: `"text":{"format":{"type":"json_schema","name":"answer"}}`, wantPath: "text.format.schema"},
		{name: "invalid schema", fields: `"text":{"format":{"type":"json_schema","name":"answer","schema":7}}`, wantPath: "text.format.schema"},
		{
			name:     "invalid schema strictness",
			fields:   `"text":{"format":{"type":"json_schema","name":"answer","schema":{},"strict":"true"}}`,
			wantPath: "text.format.strict",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(`{"model":"m","input":"hi",` + tc.fields + `}`)
			if _, _, err := convertRequest(body, false); err == nil || !strings.Contains(err.Error(), tc.wantPath) {
				t.Fatalf("error=%v, want path %q", err, tc.wantPath)
			}
		})
	}
}

func TestConvertRequestIgnoresUnknownFutureTextFormat(t *testing.T) {
	got, _, err := convertRequest([]byte(`{"model":"m","input":"hi","text":{"format":{"type":"future_format","option":7}}}`), false)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := got["response_format"]; exists {
		t.Fatalf("unknown response format leaked upstream: %#v", got["response_format"])
	}
}

func TestConvertRequestStillDropsUnknownItemsAndParts(t *testing.T) {
	got, _, err := convertRequest([]byte(`{
  "model":"m",
  "input":[
    {"type":"future_item","payload":7},
    {"type":"message","role":"user","content":[
      {"type":"future_part","payload":7},
      {"type":"input_text","text":"keep"}
    ]}
  ]
}`), false)
	if err != nil {
		t.Fatal(err)
	}
	messages := got["messages"].([]any)
	if len(messages) != 1 {
		t.Fatalf("messages=%#v", messages)
	}
	parts := messages[0].(map[string]any)["content"].([]any)
	if len(parts) != 1 || parts[0].(map[string]any)["text"] != "keep" {
		t.Fatalf("parts=%#v", parts)
	}
}

func TestConvertRequestReasoningPassthrough(t *testing.T) {
	body := []byte(`{
  "model": "test-model",
  "input": [
    {"role":"user","content":"hi"},
    {"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"thinking about it"}]},
    {"type":"function_call","call_id":"call_1","name":"lookup","arguments":"{}"},
    {"type":"function_call_output","call_id":"call_1","output":"result"},
    {"type":"reasoning","id":"rs_2","content":[{"type":"reasoning_text","text":"raw thoughts"}]},
    {"type":"message","role":"assistant","content":"done"}
  ]
}`)

	got, _, err := convertRequest(body, true)
	if err != nil {
		t.Fatal(err)
	}
	messages := got["messages"].([]any)
	if len(messages) != 4 {
		t.Fatalf("messages = %#v", messages)
	}
	toolCaller := messages[1].(map[string]any)
	if toolCaller["reasoning_content"] != "thinking about it" {
		t.Fatalf("tool-call reasoning_content = %#v", toolCaller["reasoning_content"])
	}
	final := messages[3].(map[string]any)
	if final["reasoning_content"] != "raw thoughts" {
		t.Fatalf("final reasoning_content = %#v", final["reasoning_content"])
	}

	off, _, err := convertRequest(body, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range off["messages"].([]any) {
		if raw.(map[string]any)["reasoning_content"] != nil {
			t.Fatal("reasoning_content leaked with passthrough disabled")
		}
	}
}

func TestConvertRequestConcatenatesConsecutiveReasoningItems(t *testing.T) {
	body := []byte(`{
  "model":"m",
  "input":[
    {"type":"reasoning","summary":[{"type":"summary_text","text":"first"}]},
    {"type":"reasoning","summary":[{"type":"summary_text","text":"second"}]},
    {"type":"message","role":"assistant","content":"answer"}
  ]
}`)
	got, _, err := convertRequest(body, true)
	if err != nil {
		t.Fatal(err)
	}
	messages := got["messages"].([]any)
	if len(messages) != 1 || messages[0].(map[string]any)["reasoning_content"] != "first\nsecond" {
		t.Fatalf("messages=%#v", messages)
	}
}

func TestConvertRequest_CodexResponsesLiteAdditionalToolsAndDefaultNamespace(t *testing.T) {
	body := []byte(`{
  "model": "gpt-6-luna",
  "parallel_tool_calls": false,
  "tool_choice": "auto",
  "input": [
    {
      "id": "at_1",
      "type": "additional_tools",
      "role": "developer",
      "tools": [
        {
          "type": "namespace",
          "name": "functions",
          "description": "",
          "tools": [
            {"type": "custom", "name": "exec", "description": "Run JS"},
            {"type": "function", "name": "wait", "parameters": {"type": "object", "properties": {}}}
          ]
        },
        {
          "type": "namespace",
          "name": "web",
          "description": "Web tools",
          "tools": [
            {"type": "function", "name": "run", "parameters": {"type": "object", "properties": {}}}
          ]
        },
        {
          "type": "tool_search",
          "execution": "client",
          "description": "BM25 search",
          "parameters": {
            "type": "object",
            "properties": {"query": {"type": "string"}},
            "required": ["query"]
          }
        }
      ]
    },
    {"type": "message", "role": "developer", "content": [{"type": "input_text", "text": "You are Codex."}]},
    {"type": "agent_message", "sender": "reviewer", "content": "Check uname"},
    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "查看当前机器"}]},
    {"type": "custom_tool_call", "call_id": "call_1", "name": "exec", "namespace": "functions", "input": "console.log(1)"},
    {"type": "custom_tool_call_output", "call_id": "call_1", "output": [{"type": "input_text", "text": "1"}]},
    {"type": "tool_search_call", "call_id": "call_ts", "execution": "client", "arguments": {"query": "calendar"}},
    {"type": "tool_search_output", "call_id": "call_ts", "status": "completed", "execution": "client", "tools": [
      {"type": "namespace", "name": "calendar", "tools": [{"type": "function", "name": "list", "parameters": {"type": "object", "properties": {}}}]}
    ]}
  ]
}`)

	// Even when bridgeTools=false, presence of Responses Lite additional_tools auto-enables bridging.
	got, meta, err := convertRequestWithOptions(body, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if meta.toolMeta == nil {
		t.Fatal("expected toolMeta initialized for Responses Lite request")
	}

	chatTools, ok := got["tools"].([]any)
	if !ok || len(chatTools) != 5 {
		t.Fatalf("expected 5 chat tools (exec, wait, web__run, tool_search, calendar__list), got %#v", got["tools"])
	}
	gotNames := make(map[string]bool)
	for _, raw := range chatTools {
		fn := raw.(map[string]any)["function"].(map[string]any)
		gotNames[fn["name"].(string)] = true
	}
	for _, want := range []string{"exec", "wait", "web__run", "tool_search", "calendar__list"} {
		if !gotNames[want] {
			t.Fatalf("missing converted chat tool %q in %#v", want, gotNames)
		}
	}
	if got["tool_choice"] != "auto" {
		t.Fatalf("expected tool_choice auto (not downgraded to none), got %#v", got["tool_choice"])
	}

	msgs := got["messages"].([]any)
	// developer, agent_message->user, user, assistant(exec), tool(call_1), assistant(tool_search), tool(call_ts)
	if len(msgs) != 7 {
		t.Fatalf("expected 7 chat messages, got %d: %#v", len(msgs), msgs)
	}
	execAssistant := msgs[3].(map[string]any)
	execTC := execAssistant["tool_calls"].([]any)[0].(map[string]any)["function"].(map[string]any)
	if execTC["name"] != "exec" {
		t.Fatalf("expected custom_tool_call in default 'functions' namespace to map to bare 'exec', got %#v", execTC)
	}
}
