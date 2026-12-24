package toolbridge

import (
	"encoding/json"
	"strings"
	"testing"
)

const screenshotJS = `const cmds = [
  ["system", "sw_vers; uname -a; uname -m"],
  ["hardware", "system_profiler SPHardwareDataType 2>/dev/null"],
  ["cpu", "sysctl -n machdep.cpu.brand_string 2>/dev/null || true; sysctl -n hw.ncpu 2>/dev/null || true"],
  ["memory", "sysctl -n hw.memsize 2>/dev/null || true"],
  ["disk", "df -h / /System/Volumes/Data 2>/dev/null"],
  ["power", "pmset -g batt 2>/dev/null || true"],
];
const out = await Promise.allSettled(cmds.map(async ([name, cmd]) => {
  const r = await tools.exec_command({cmd, workdir:"/Users/lieyan/Documents/Codex/2026-12-24/new-chat-2"});
  return {name, output:r.output, exit_code:r.exit_code};
}));
for (const x of out) {
  if (x.status === "fulfilled") {
    console.log(` + "`### ${x.value.name}\\n${x.value.output}`" + `);
  } else {
    console.log(` + "`### error\\n${String(x.reason)}`" + `);
  }
}`

func TestExtractDSML_ExactScreenshotExecDoubleFullwidthPipe(t *testing.T) {
	raw := "我会查看当前 Mac 的硬件、系统和磁盘概况，结果会按实际可用的信息列出。\n\n" +
		"<｜｜DSML｜｜ calls>\n" +
		"<｜｜DSML｜｜ invoke name=\"exec\">\n" +
		"<｜｜DSML｜｜ parameter name=\"input\" string=\"true\">" + screenshotJS + "</｜｜DSML｜｜ parameter>\n" +
		"</｜｜DSML｜｜ invoke>\n" +
		"</｜｜DSML｜｜ calls>"

	meta := NewToolMeta()
	meta.WrappedCustomTools["exec"] = true
	allowed := map[string]bool{"exec": true}

	clean, calls := ExtractDSML(raw, allowed, meta)
	wantProse := "我会查看当前 Mac 的硬件、系统和磁盘概况，结果会按实际可用的信息列出。"
	if clean != wantProse {
		t.Fatalf("clean text = %q, want %q", clean, wantProse)
	}
	if len(calls) != 1 {
		t.Fatalf("got %d calls, want 1: %+v", len(calls), calls)
	}
	if calls[0].Name != "exec" {
		t.Fatalf("call name = %q, want exec", calls[0].Name)
	}
	gotInput := ExtractWrappedCustomInput(calls[0].Arguments)
	if gotInput != screenshotJS {
		t.Fatalf("extracted JS mismatch:\ngot:\n%s\nwant:\n%s", gotInput, screenshotJS)
	}
}

func TestExtractDSML_AllDialectsAndTypes(t *testing.T) {
	meta := NewToolMeta()
	meta.NativeCustomTools["apply_patch"] = true
	meta.NamespaceByFlat["git__status"] = NamespaceTarget{Namespace: "git", Name: "status"}
	meta.FlatByNamespaceKey[NSKey("git", "status")] = "git__status"
	allowed := map[string]bool{
		"exec_command": true,
		"git__status":  true,
		"apply_patch":  true,
	}

	cases := []struct {
		name      string
		raw       string
		wantClean string
		wantCount int
		check     func(t *testing.T, calls []DSMLCall)
	}{
		{
			name: "V4.1 single fullwidth pipe with mixed string/non-string attrs",
			raw: "Running check.\n\n" +
				"<｜DSML｜ calls>\n" +
				"<｜DSML｜ invoke name=\"exec_command\">\n" +
				"<｜DSML｜ parameter name=\"cmd\" string=\"true\">ls -la</｜DSML｜ parameter>\n" +
				"<｜DSML｜ parameter string=\"false\" name=\"timeout_ms\">5000</｜DSML｜ parameter>\n" +
				"<｜DSML｜ parameter name=\"flags\" string=\"false\">[\"-a\",\"-l\"]</｜DSML｜ parameter>\n" +
				"</｜DSML｜ invoke>\n" +
				"</｜DSML｜ calls>",
			wantClean: "Running check.",
			wantCount: 1,
			check: func(t *testing.T, calls []DSMLCall) {
				var args map[string]any
				if err := json.Unmarshal([]byte(calls[0].Arguments), &args); err != nil {
					t.Fatalf("invalid json: %v (%s)", err, calls[0].Arguments)
				}
				if args["cmd"] != "ls -la" || args["timeout_ms"] != float64(5000) {
					t.Fatalf("unexpected args: %+v", args)
				}
				if fl, ok := args["flags"].([]any); !ok || len(fl) != 2 {
					t.Fatalf("unexpected flags: %+v", args["flags"])
				}
			},
		},
		{
			name: "V3.2 function_calls + namespace :: resolution + zero-arg",
			raw: "<｜DSML｜function_calls>\n" +
				"<｜DSML｜invoke name=\"git::status\"></｜DSML｜invoke>\n" +
				"</｜DSML｜function_calls>",
			wantClean: "",
			wantCount: 1,
			check: func(t *testing.T, calls []DSMLCall) {
				if calls[0].Name != "git__status" || calls[0].Arguments != "{}" {
					t.Fatalf("unexpected call: %+v", calls[0])
				}
			},
		},
		{
			name: "V4 tool_calls with ASCII spaced double pipes and parallel invokes",
			raw: "< | | DSML | | tool_calls>\n" +
				"< | | DSML | | invoke name=\"git__status\" />\n" +
				"< | | DSML | | invoke name=\"apply_patch\">*** Begin Patch\n+a<b&c\n*** End Patch</ | | DSML | | invoke>\n" +
				"</ | | DSML | | tool_calls>",
			wantClean: "",
			wantCount: 2,
			check: func(t *testing.T, calls []DSMLCall) {
				if calls[0].Name != "git__status" || calls[1].Name != "apply_patch" {
					t.Fatalf("unexpected names: %+v", calls)
				}
				if got := ExtractWrappedCustomInput(calls[1].Arguments); got != "*** Begin Patch\n+a<b&c\n*** End Patch" {
					t.Fatalf("unexpected raw patch: %q", got)
				}
			},
		},
		{
			name: "Bare invoke without opening wrapper + stray closing wrapper",
			raw: "Checking git.\n" +
				"<｜DSML｜ invoke name=\"git__status\"></｜DSML｜ invoke>\n" +
				"</｜DSML｜ calls>",
			wantClean: "Checking git.",
			wantCount: 1,
			check: func(t *testing.T, calls []DSMLCall) {
				if calls[0].Name != "git__status" {
					t.Fatalf("unexpected call: %+v", calls[0])
				}
			},
		},
		{
			name: "Unclosed outer wrapper at EOF",
			raw: "<｜｜DSML｜｜ calls>\n" +
				"<｜｜DSML｜｜ invoke name=\"exec_command\">\n" +
				"<｜｜DSML｜｜ parameter name=\"cmd\" string=\"true\">pwd</｜｜DSML｜｜ parameter>\n" +
				"</｜｜DSML｜｜ invoke>",
			wantClean: "",
			wantCount: 1,
			check: func(t *testing.T, calls []DSMLCall) {
				if calls[0].Name != "exec_command" || !strings.Contains(calls[0].Arguments, `"cmd":"pwd"`) {
					t.Fatalf("unexpected call: %+v", calls[0])
				}
			},
		},
		{
			name: "Parameter body containing literal closing DSML calls text",
			raw: "<｜｜DSML｜｜ calls>\n" +
				"<｜｜DSML｜｜ invoke name=\"exec_command\">\n" +
				"<｜｜DSML｜｜ parameter name=\"cmd\" string=\"true\">echo '</｜｜DSML｜｜ calls>'</｜｜DSML｜｜ parameter>\n" +
				"</｜｜DSML｜｜ invoke>\n" +
				"</｜｜DSML｜｜ calls>",
			wantClean: "",
			wantCount: 1,
			check: func(t *testing.T, calls []DSMLCall) {
				var args map[string]any
				if err := json.Unmarshal([]byte(calls[0].Arguments), &args); err != nil {
					t.Fatal(err)
				}
				if args["cmd"] != "echo '</｜｜DSML｜｜ calls>'" {
					t.Fatalf("nested closing tag truncated parameter: %q", args["cmd"])
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clean, calls := ExtractDSML(tc.raw, allowed, meta)
			if clean != tc.wantClean {
				t.Fatalf("clean = %q, want %q", clean, tc.wantClean)
			}
			if len(calls) != tc.wantCount {
				t.Fatalf("got %d calls, want %d: %+v", len(calls), tc.wantCount, calls)
			}
			if tc.check != nil {
				tc.check(t, calls)
			}
		})
	}
}

func TestDSMLStreamFilter_ChunkSplitInvariance(t *testing.T) {
	raw := "我会查看当前 Mac 的硬件概况。\n\n" +
		"<｜｜DSML｜｜ calls>\n" +
		"<｜｜DSML｜｜ invoke name=\"exec\">\n" +
		"<｜｜DSML｜｜ parameter name=\"input\" string=\"true\">" + screenshotJS + "</｜｜DSML｜｜ parameter>\n" +
		"</｜｜DSML｜｜ invoke>\n" +
		"</｜｜DSML｜｜ calls>"

	meta := NewToolMeta()
	meta.WrappedCustomTools["exec"] = true
	allowed := map[string]bool{"exec": true}

	for _, step := range []int{1, 2, 3, 5, 11, len(raw)} {
		f := NewDSMLStreamFilter(allowed, meta)
		var out strings.Builder
		for i := 0; i < len(raw); i += step {
			end := i + step
			if end > len(raw) {
				end = len(raw)
			}
			out.WriteString(f.Feed(raw[i:end]))
		}
		tail, calls := f.Finish()
		out.WriteString(tail)

		if out.String() != "我会查看当前 Mac 的硬件概况。" {
			t.Fatalf("step=%d clean = %q", step, out.String())
		}
		if len(calls) != 1 || calls[0].Name != "exec" || ExtractWrappedCustomInput(calls[0].Arguments) != screenshotJS {
			t.Fatalf("step=%d calls mismatch: %+v", step, calls)
		}
	}
}

func TestExtractDSML_FalsePositiveAndHTMLSafety(t *testing.T) {
	allowed := map[string]bool{"exec": true}
	meta := NewToolMeta()
	meta.WrappedCustomTools["exec"] = true

	// 1. Undeclared tool name in DSML-like documentation example stays untouched.
	doc := "Example:\n<｜DSML｜ calls><｜DSML｜ invoke name=\"get_weather\"><｜DSML｜ parameter name=\"city\" string=\"true\">Paris</｜DSML｜ parameter></｜DSML｜ invoke></｜DSML｜ calls>"
	clean, calls := ExtractDSML(doc, allowed, meta)
	if len(calls) != 0 || clean != doc {
		t.Fatalf("undeclared tool should not be stripped: calls=%+v clean=%q", calls, clean)
	}

	// 2. Empty allowed tool set never strips anything.
	validBlock := "<｜｜DSML｜｜ calls><｜｜DSML｜｜ invoke name=\"exec\"><｜｜DSML｜｜ parameter name=\"input\" string=\"true\">1+1</｜｜DSML｜｜ parameter></｜｜DSML｜｜ invoke></｜｜DSML｜｜ calls>"
	clean2, calls2 := ExtractDSML(validBlock, nil, meta)
	if len(calls2) != 0 || clean2 != validBlock {
		t.Fatalf("nil allowed should not strip: calls=%+v clean=%q", calls2, clean2)
	}

	// 3. Normal HTML, comparisons, redirects, and partial trailing `<｜` survive verbatim across 1-byte chunks.
	prose := "Check <div>a < b && c > d</div> and `cmd 2>/dev/null || true` and <|not_dsml|> and trailing <｜"
	f := NewDSMLStreamFilter(allowed, meta)
	var out strings.Builder
	for i := 0; i < len(prose); i++ {
		out.WriteString(f.Feed(prose[i : i+1]))
	}
	tail, calls3 := f.Finish()
	out.WriteString(tail)
	if len(calls3) != 0 || out.String() != prose {
		t.Fatalf("prose altered: got %q, want %q (calls=%+v)", out.String(), prose, calls3)
	}
}

func TestWrappedCustomDescriptionAndFallbackExtraction(t *testing.T) {
	desc := WrappedCustomDescription("exec", map[string]any{
		"type":        "custom",
		"name":        "exec",
		"description": "Execute JavaScript in Codex code mode.",
	})
	if !strings.Contains(desc, "`input`") {
		t.Fatalf("expected input argument guidance in description, got: %q", desc)
	}

	if got := ExtractWrappedCustomInput(`{"input":"console.log(1)"}`); got != "console.log(1)" {
		t.Fatalf("got %q", got)
	}
	if got := ExtractWrappedCustomInput(`{"code":"console.log(2)"}`); got != "console.log(2)" {
		t.Fatalf("single-key fallback failed: got %q", got)
	}
	if got := ExtractWrappedCustomInput(`{"arguments":{"input":"console.log(3)"}}`); got != "console.log(3)" {
		t.Fatalf("nested arguments fallback failed: got %q", got)
	}
	if got := ExtractWrappedCustomInput(`{"input":"console.log(4)\nline2`); got != "console.log(4)\nline2" {
		t.Fatalf("truncated JSON fallback failed: got %q", got)
	}
	if got := ExtractWrappedCustomInput(`{"input":"console.log(5)"}</｜｜DSML｜｜ parameter></｜｜DSML｜｜ invoke>`); got != "console.log(5)" {
		t.Fatalf("DSML tail cleanup failed: got %q", got)
	}
	if got := RepairFunctionCallArguments(`{"cmd":"ls -la"}</｜｜DSML｜｜ parameter></｜｜DSML｜｜ invoke></｜｜DSML｜｜ calls>`); got != `{"cmd":"ls -la"}` {
		t.Fatalf("RepairFunctionCallArguments failed: got %q", got)
	}
	if got := SanitizeLeakedDSMLTail("*** Begin Patch\n*** End Patch</｜DSML｜ invoke></｜DSML｜ calls>"); got != "*** Begin Patch\n*** End Patch" {
		t.Fatalf("SanitizeLeakedDSMLTail failed: got %q", got)
	}
}

func TestExtractDSML_UnicodePipesNamespaceBareNameAndDiagnose(t *testing.T) {
	meta := NewToolMeta()
	meta.NamespaceByFlat["codex__exec"] = NamespaceTarget{Namespace: "codex", Name: "exec", IsCustom: true}
	meta.FlatByNamespaceKey[NSKey("codex", "exec")] = "codex__exec"
	meta.WrappedCustomTools["codex__exec"] = true
	allowed := map[string]bool{"codex__exec": true}

	// Box-drawing vertical bars (U+2502) + singular wrapper + bare sub-tool name "exec".
	raw := "Checking.\n\n<││DSML││ call>\n<││DSML││ invoke name=\"exec\">\n<││DSML││ parameter name=\"input\" string=\"true\">1+1</││DSML││ parameter>\n</││DSML││ invoke>\n</││DSML││ call>"
	clean, calls := ExtractDSML(raw, allowed, meta)
	if clean != "Checking." || len(calls) != 1 || calls[0].Name != "codex__exec" {
		t.Fatalf("unicode pipe + bare namespace match failed: clean=%q calls=%+v", clean, calls)
	}

	// DiagnoseDSML explains empty_allowed_tools and unallowed_tool without leaking param body.
	rawLeak := "Checking.\n<｜｜DSML｜｜ calls><｜｜DSML｜｜ invoke name=\"exec\"><｜｜DSML｜｜ parameter name=\"input\" string=\"true\">SECRET_PAYLOAD</｜｜DSML｜｜ parameter></｜｜DSML｜｜ invoke></｜｜DSML｜｜ calls>"
	d1 := DiagnoseDSML(rawLeak, nil, nil)
	if d1.Reason != "empty_allowed_tools" || len(d1.InvokeNames) != 1 || d1.InvokeNames[0] != "exec" || strings.Contains(d1.TagSample, "SECRET_PAYLOAD") {
		t.Fatalf("unexpected diagnostic for empty allowed: %+v", d1)
	}
	d2 := DiagnoseDSML(rawLeak, map[string]bool{"other": true}, nil)
	if d2.Reason != "unallowed_tool" || d2.UnallowedName != "exec" {
		t.Fatalf("unexpected diagnostic for unallowed tool: %+v", d2)
	}
}

func TestMergeResponsesToolLists_ResponsesLiteIncrementalAndDefaultFunctionsNamespace(t *testing.T) {
	input := []any{
		map[string]any{
			"id":   "at_1",
			"type": "additional_tools",
			"role": "developer",
			"tools": []any{
				map[string]any{
					"type":        "namespace",
					"name":        "functions",
					"description": "",
					"tools": []any{
						map[string]any{"type": "custom", "name": "exec", "description": "v1"},
						map[string]any{"type": "function", "name": "wait", "parameters": map[string]any{"type": "object"}},
					},
				},
				map[string]any{
					"type":        "namespace",
					"name":        "mcp__docs",
					"description": "Docs v1",
					"tools": []any{
						map[string]any{"type": "function", "name": "search"},
					},
				},
				map[string]any{
					"type":      "tool_search",
					"execution": "client",
					"parameters": map[string]any{
						"type":       "object",
						"properties": map[string]any{"query": map[string]any{"type": "string"}},
					},
				},
			},
		},
		map[string]any{"type": "message", "role": "user", "content": "hi"},
		map[string]any{
			"id":   "at_2",
			"type": "additional_tools",
			"role": "developer",
			"tools": []any{
				map[string]any{
					"type": "namespace",
					"name": "functions",
					"tools": []any{
						map[string]any{"type": "custom", "name": "exec", "description": "v2"},
						map[string]any{"type": "function", "name": "view_image"},
					},
				},
				map[string]any{
					"type":        "namespace",
					"name":        "mcp__docs",
					"description": "Docs v2",
					"tools": []any{
						map[string]any{"type": "function", "name": "get_page"},
					},
				},
			},
		},
	}

	lists, itemCount := ExtractAdditionalToolLists(input)
	if itemCount != 2 || len(lists) != 2 {
		t.Fatalf("ExtractAdditionalToolLists got itemCount=%d len=%d", itemCount, len(lists))
	}
	merged := MergeResponsesToolLists(lists...)
	// Expected: exec (v2), wait, mcp__docs (search + get_page), tool_search, view_image
	if len(merged) != 5 {
		t.Fatalf("expected 5 merged tools, got %d: %+v", len(merged), merged)
	}
	execTool := merged[0].(map[string]any)
	if execTool["name"] != "exec" || execTool["description"] != "v2" {
		t.Fatalf("expected exec updated in-place to v2, got %+v", execTool)
	}
	docsNS := merged[2].(map[string]any)
	if docsNS["type"] != "namespace" || docsNS["name"] != "mcp__docs" || docsNS["description"] != "Docs v2" {
		t.Fatalf("unexpected docs namespace: %+v", docsNS)
	}
	docsSubs := docsNS["tools"].([]any)
	if len(docsSubs) != 1 || docsSubs[0].(map[string]any)["name"] != "get_page" {
		t.Fatalf("expected incremental additional_tools namespace declaration to replace mcp__docs tools with [get_page], got %+v", docsSubs)
	}
	// Discovered tool_search_output merges additively into existing non-default namespaces.
	withDiscovered := MergeDiscoveredToolLists(merged, []any{
		map[string]any{
			"type": "namespace",
			"name": "mcp__docs",
			"tools": []any{
				map[string]any{"type": "function", "name": "search"},
			},
		},
	})
	discSubs := withDiscovered[2].(map[string]any)["tools"].([]any)
	if len(discSubs) != 2 {
		t.Fatalf("expected MergeDiscoveredToolLists to additively merge into mcp__docs, got %+v", discSubs)
	}

	// Verify default "functions" namespace prefixes resolve to bare top-level tool names.
	allowed := map[string]bool{"exec": true, "wait": true}
	for _, rawName := range []string{"exec", "functions::exec", "functions.exec", "functions/exec", "functions__exec"} {
		got, ok := ResolveAllowedToolName(rawName, allowed, NewToolMeta())
		if !ok || got != "exec" {
			t.Fatalf("ResolveAllowedToolName(%q) = (%q, %t), want (\"exec\", true)", rawName, got, ok)
		}
	}
}
