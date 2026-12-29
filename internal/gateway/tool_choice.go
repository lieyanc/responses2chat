package gateway

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/lieyan/responses2chat/internal/toolbridge"
)

// Reserve client names before allocating any bridge aliases. A top-level
// "docs__get" must retain its identity even if docs.get is declared first.
func reservedFunctionNames(tools []any) map[string]bool {
	names := make(map[string]bool)
	for _, raw := range tools {
		t, _ := object(raw)
		kind := stringValue(t["type"])
		if kind != "function" && kind != "custom" {
			continue
		}
		if name := toolName(t); name != "" {
			names[name] = true
		}
	}
	return names
}

func toolName(t map[string]any) string {
	if name := stringValue(t["name"]); name != "" {
		return name
	}
	nested, _ := object(t[stringValue(t["type"])])
	return stringValue(nested["name"])
}

func bridgeAlias(preferred string, taken map[string]bool) string {
	if preferred == "tool_search" && taken[preferred] {
		preferred = toolbridge.ToolSearchFuncName
	}
	return toolbridge.MakeFlatNamespaceName("", preferred, taken)
}

// A selector refers to the client-visible identity, never to an internal
// function alias. A built-in and a function of the same name are distinct.
type toolSelector struct {
	kind, namespace, name string
}

func clientSelector(t map[string]any) toolSelector {
	s := toolSelector{kind: stringValue(t["type"])}
	switch s.kind {
	case "custom", "function":
		s.name = toolName(t)
		s.namespace = toolbridge.NormalizeToolNamespace(stringValue(t["namespace"]))
	case "web_search_preview", "web_search_preview_2025_03_11", "deepseek_web_search":
		s.kind = "web_search"
	}
	return s
}

func upstreamSelector(t map[string]any, meta *toolbridge.ToolMeta) toolSelector {
	s := clientSelector(t)
	if s.kind != "function" || meta == nil {
		return s
	}
	kind, name, ns := meta.ClassifyFunctionCall(s.name)
	switch kind {
	case toolbridge.CallKindWrappedCustom:
		return toolSelector{"custom", ns, name}
	case toolbridge.CallKindNamespaceFunc:
		return toolSelector{"function", ns, name}
	case toolbridge.CallKindBuiltinApplyPatch, toolbridge.CallKindLocalShell, toolbridge.CallKindShell, toolbridge.CallKindToolSearch:
		return toolSelector{kind: name}
	}
	return s
}

// resolveAllowedTools maps Responses selectors back to the actual transmitted
// definitions. Never silently turn an empty or unknown subset into "auto".
func resolveAllowedTools(choice map[string]any, tools []any, meta *toolbridge.ToolMeta) (string, []map[string]any, error) {
	mode := stringValue(choice["mode"])
	if mode != "required" && mode != "auto" {
		return "", nil, errors.New("tool_choice.mode must be auto or required")
	}
	refs, _ := choice["tools"].([]any)
	if len(refs) == 0 {
		return "", nil, errors.New("tool_choice.tools must be a non-empty array")
	}
	declared := make(map[toolSelector]map[string]any, len(tools))
	for _, raw := range tools {
		t, _ := object(raw)
		declared[upstreamSelector(t, meta)] = t
	}
	selected := make([]map[string]any, 0, len(refs))
	seen := make(map[toolSelector]bool)
	for i, raw := range refs {
		ref, _ := object(raw)
		key := clientSelector(ref)
		t := declared[key]
		if key.kind == "" || t == nil {
			return "", nil, fmt.Errorf("tool_choice.tools[%d] refers to an undefined or unsupported tool", i)
		}
		if !seen[key] {
			selected = append(selected, t)
			seen[key] = true
		}
	}
	return mode, selected, nil
}

// local_shell_call_output identifies a local shell item by id. Some clients
// instead echo the call_id directly, including in the id field.
type localShellCalls map[string]string

func (calls localShellCalls) remember(item map[string]any) {
	id, callID := stringValue(item["id"]), stringValue(item["call_id"])
	if id != "" && callID != "" {
		calls[id] = callID
	}
}

func (calls localShellCalls) outputID(item map[string]any) string {
	if callID := stringValue(item["call_id"]); callID != "" {
		return callID
	}
	if item["type"] == "local_shell_call_output" {
		id := stringValue(item["id"])
		if callID := calls[id]; callID != "" {
			return callID
		}
		return id
	}
	return ""
}

// activeDiscoveries keeps incremental search results until their declaration
// is superseded. A namespace declaration replaces the entire namespace, but
// successive search results may each carry just one of its members.
// The caller owns the items slice. Never edit maps shared with a prior turn.
func activeDiscoveries(items []map[string]any) [][]any {
	if !slices.ContainsFunc(items, func(item map[string]any) bool { return item["type"] == "tool_search_output" }) {
		return nil
	}
	var results [][]any
	replaced := make(map[string]bool)
	key := func(t map[string]any) string {
		switch t["type"] {
		case "function", "custom":
			return "tool:" + toolName(t)
		case "namespace":
			return "ns:" + toolbridge.NormalizeToolNamespace(stringValue(t["name"]))
		default:
			return "type:" + clientSelector(t).kind
		}
	}
	mark := func(tools []any) {
		for _, entry := range dsUnwrapDefaultNamespaces(tools) {
			t, _ := object(entry)
			replaced[key(t)] = true
		}
	}
	for i := len(items) - 1; i >= 0; i-- {
		item := items[i]
		tools, _ := item["tools"].([]any)
		switch item["type"] {
		case "additional_tools":
			mark(tools)
		case "tool_search_output":
			available := dsUnwrapDefaultNamespaces(tools)
			available = slices.DeleteFunc(available, func(v any) bool {
				t, _ := object(v)
				return replaced[key(t)]
			})
			items[i] = maps.Clone(item)
			items[i]["tools"] = available
			if len(available) > 0 {
				results = append(results, available)
			}
		}
	}
	slices.Reverse(results)
	return results
}

// A native tool_search_output carries the definitions on the wire. Resolve
// them through the same alias table as request.tools, regardless of which
// declaration came first.
func definitionSelectors(tools []any) []toolSelector {
	var keys []toolSelector
	for _, raw := range tools {
		t, _ := object(raw)
		if t["type"] != "namespace" {
			keys = append(keys, clientSelector(t))
			continue
		}
		ns := toolbridge.NormalizeToolNamespace(stringValue(t["name"]))
		inner, _ := t["tools"].([]any)
		for _, entry := range inner {
			sub, _ := object(entry)
			kind := stringValue(sub["type"])
			if kind == "" {
				kind = "function"
			}
			keys = append(keys, toolSelector{kind, ns, toolName(sub)})
		}
	}
	return keys
}
