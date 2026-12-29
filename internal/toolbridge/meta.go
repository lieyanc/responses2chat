package toolbridge

import (
	"encoding/json"
	"fmt"
	"strings"
)

const (
	// DefaultFunctionNamespace is the reserved namespace name under which
	// OpenAI/Codex Responses Lite groups bare top-level function and custom tools.
	DefaultFunctionNamespace = "functions"

	BuiltinApplyPatchFuncName = "__r2c_builtin_apply_patch"
	LocalShellFuncName        = "__r2c_local_shell"
	ShellFuncName             = "__r2c_shell"
	ToolSearchFuncName        = "__r2c_tool_search"
)

// NormalizeToolNamespace normalizes an OpenAI/Codex tool namespace.
// Bare top-level tools wrapped in the reserved "functions" namespace behave
// identically to tools with no namespace.
func NormalizeToolNamespace(ns string) string {
	trimmed := strings.TrimSpace(ns)
	if trimmed == "" || trimmed == DefaultFunctionNamespace {
		return ""
	}
	return trimmed
}

// NamespaceTarget records the original OpenAI namespace & tool name for a
// flattened function tool.
type NamespaceTarget struct {
	Namespace string
	Name      string
	IsCustom  bool
}

// ToolMeta tracks tool-bridge mappings needed to reverse-translate model
// outputs and replay multi-turn tool calls cleanly.
type ToolMeta struct {
	DisableDSML        bool                       // preserve literal DSML in structured custom inputs
	WrappedCustomTools map[string]bool            // custom tool names bridged via function wrapper
	NativeCustomTools  map[string]bool            // custom tool names forwarded natively (e.g. apply_patch)
	RenamedFuncs       map[string]string          // sanitized upstream name -> original client tool name
	SanitizedByOrig    map[string]string          // original client tool name -> sanitized upstream name
	NamespaceByFlat    map[string]NamespaceTarget // flattened name -> original namespace + name
	FlatByNamespaceKey map[string]string          // "ns\x00name" -> flattened name
	BuiltinApplyPatch  string                     // bridged function name if {"type":"apply_patch"} was present
	LocalShellFunc     string                     // bridged function name if {"type":"local_shell"} was present
	ShellFunc          string                     // bridged function name if {"type":"shell"} was present
	ToolSearchFunc     string                     // bridged function name if client {"type":"tool_search"} was bridged to function
	NativeToolSearch   bool                       // true if native client {"type":"tool_search"} is active
}

func NewToolMeta() *ToolMeta {
	return &ToolMeta{
		WrappedCustomTools: make(map[string]bool),
		NativeCustomTools:  make(map[string]bool),
		RenamedFuncs:       make(map[string]string),
		SanitizedByOrig:    make(map[string]string),
		NamespaceByFlat:    make(map[string]NamespaceTarget),
		FlatByNamespaceKey: make(map[string]string),
	}
}

func (m *ToolMeta) Clone() *ToolMeta {
	if m == nil {
		return NewToolMeta()
	}
	cp := NewToolMeta()
	cp.DisableDSML = m.DisableDSML
	for k, v := range m.WrappedCustomTools {
		cp.WrappedCustomTools[k] = v
	}
	for k, v := range m.NativeCustomTools {
		cp.NativeCustomTools[k] = v
	}
	for k, v := range m.RenamedFuncs {
		cp.RenamedFuncs[k] = v
	}
	for k, v := range m.SanitizedByOrig {
		cp.SanitizedByOrig[k] = v
	}
	for k, v := range m.NamespaceByFlat {
		cp.NamespaceByFlat[k] = v
	}
	for k, v := range m.FlatByNamespaceKey {
		cp.FlatByNamespaceKey[k] = v
	}
	cp.BuiltinApplyPatch = m.BuiltinApplyPatch
	cp.LocalShellFunc = m.LocalShellFunc
	cp.ShellFunc = m.ShellFunc
	cp.ToolSearchFunc = m.ToolSearchFunc
	cp.NativeToolSearch = m.NativeToolSearch
	return cp
}

// HasBridges reports whether any non-standard tool mapping is active.
func (m *ToolMeta) HasBridges() bool {
	if m == nil {
		return false
	}
	return len(m.WrappedCustomTools) > 0 ||
		len(m.NativeCustomTools) > 0 ||
		len(m.RenamedFuncs) > 0 ||
		len(m.NamespaceByFlat) > 0 ||
		m.BuiltinApplyPatch != "" ||
		m.LocalShellFunc != "" ||
		m.ShellFunc != "" ||
		m.ToolSearchFunc != "" ||
		m.NativeToolSearch
}

// CallKind classifies how a bridged upstream function_call should be rewritten
// back into an OpenAI Responses output item.
type CallKind int

const (
	CallKindNative CallKind = iota
	CallKindWrappedCustom
	CallKindNamespaceFunc
	CallKindBuiltinApplyPatch
	CallKindLocalShell
	CallKindShell
	CallKindToolSearch
)

// ClassifyFunctionCall inspects an upstream function call name against ToolMeta.
func (m *ToolMeta) ClassifyFunctionCall(name string) (kind CallKind, origName, namespace string) {
	if m == nil || name == "" {
		return CallKindNative, name, ""
	}
	if (m.ToolSearchFunc != "" && name == m.ToolSearchFunc) || (m.NativeToolSearch && name == "tool_search") {
		return CallKindToolSearch, "tool_search", ""
	}
	if m.BuiltinApplyPatch != "" && name == m.BuiltinApplyPatch {
		return CallKindBuiltinApplyPatch, "apply_patch", ""
	}
	if m.LocalShellFunc != "" && name == m.LocalShellFunc {
		return CallKindLocalShell, "local_shell", ""
	}
	if m.ShellFunc != "" && name == m.ShellFunc {
		return CallKindShell, "shell", ""
	}
	if nsTarget, ok := m.NamespaceByFlat[name]; ok {
		if nsTarget.IsCustom || m.WrappedCustomTools[name] {
			return CallKindWrappedCustom, nsTarget.Name, nsTarget.Namespace
		}
		return CallKindNamespaceFunc, nsTarget.Name, nsTarget.Namespace
	}
	if m.WrappedCustomTools[name] || m.NativeCustomTools[name] {
		orig := name
		if mapped, ok := m.RenamedFuncs[name]; ok && mapped != "" {
			orig = mapped
		}
		return CallKindWrappedCustom, orig, ""
	}
	if orig, ok := m.RenamedFuncs[name]; ok && orig != "" && orig != name {
		return CallKindNamespaceFunc, orig, ""
	}
	return CallKindNative, name, ""
}

// CustomInput preserves the native function bridge even when markup recovery
// is disabled.
func (m *ToolMeta) CustomInput(arguments string) string {
	if m != nil && m.DisableDSML {
		return UnwrapCustomInput(arguments)
	}
	return ExtractWrappedCustomInput(arguments)
}

// RewriteFunctionCallItem rewrites an upstream function_call output item into
// the client-expected Responses item shape according to ToolMeta.
func (m *ToolMeta) RewriteFunctionCallItem(id, callID, name, arguments, status string) map[string]any {
	if status == "" {
		status = "completed"
	}
	kind, origName, ns := m.ClassifyFunctionCall(name)
	switch kind {
	case CallKindToolSearch:
		return BuildToolSearchCallItem(id, callID, arguments, status)
	case CallKindBuiltinApplyPatch:
		var op map[string]any
		_ = json.Unmarshal([]byte(arguments), &op)
		if op == nil {
			op = map[string]any{}
		}
		return map[string]any{
			"id":        id,
			"type":      "apply_patch_call",
			"call_id":   callID,
			"status":    status,
			"operation": op,
		}
	case CallKindLocalShell:
		var action map[string]any
		_ = json.Unmarshal([]byte(arguments), &action)
		if action == nil {
			action = map[string]any{}
		}
		action["type"] = "exec"
		return map[string]any{
			"id":      id,
			"type":    "local_shell_call",
			"call_id": callID,
			"status":  status,
			"action":  action,
		}
	case CallKindShell:
		var action map[string]any
		_ = json.Unmarshal([]byte(arguments), &action)
		if action == nil {
			action = map[string]any{}
		}
		return map[string]any{
			"id":      id,
			"type":    "shell_call",
			"call_id": callID,
			"status":  status,
			"action":  action,
		}
	case CallKindWrappedCustom:
		out := map[string]any{
			"id":      id,
			"type":    "custom_tool_call",
			"call_id": callID,
			"name":    origName,
			"input":   m.CustomInput(arguments),
			"status":  status,
		}
		if ns != "" {
			out["namespace"] = ns
		}
		return out
	case CallKindNamespaceFunc:
		out := map[string]any{
			"id":        id,
			"type":      "function_call",
			"call_id":   callID,
			"name":      origName,
			"arguments": arguments,
			"status":    status,
		}
		if ns != "" {
			out["namespace"] = ns
		}
		return out
	default:
		return map[string]any{
			"id":        id,
			"type":      "function_call",
			"call_id":   callID,
			"name":      name,
			"arguments": arguments,
			"status":    status,
		}
	}
}

// NSKey builds a canonical map key for a (namespace, name) pair.
func NSKey(ns, name string) string {
	return ns + "\x00" + name
}

// MakeFlatNamespaceName generates a unique, identifier-safe <=64-char name for
// a tool nested inside a namespace.
func MakeFlatNamespaceName(ns, name string, used map[string]bool) string {
	base := name
	if ns != "" {
		base = ns + "__" + name
	}
	base = SanitizeIdentifier(base)
	if len(base) > 64 {
		base = base[:64]
	}
	candidate := base
	for i := 2; used[candidate]; i++ {
		suffix := fmt.Sprintf("_%d", i)
		maxBase := 64 - len(suffix)
		if len(base) > maxBase {
			candidate = base[:maxBase] + suffix
		} else {
			candidate = base + suffix
		}
	}
	return candidate
}

// IsValidFunctionName reports whether s already conforms to DeepSeek/OpenAI
// strict function name constraints (^[A-Za-z0-9_-]{1,128}$).
func IsValidFunctionName(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// MakeSafeFunctionName sanitizes name to match ^[A-Za-z0-9_-]{1,128}$ and
// avoids collisions with names already in used.
func MakeSafeFunctionName(name string, used map[string]bool) string {
	base := SanitizeIdentifier(name)
	if len(base) > 128 {
		base = base[:128]
	}
	candidate := base
	for i := 2; used[candidate]; i++ {
		suffix := fmt.Sprintf("_%d", i)
		maxBase := 128 - len(suffix)
		if len(base) > maxBase {
			candidate = base[:maxBase] + suffix
		} else {
			candidate = base + suffix
		}
	}
	return candidate
}

// SanitizeIdentifier replaces characters outside [A-Za-z0-9_-] with underscores.
func SanitizeIdentifier(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "tool"
	}
	return b.String()
}

// WrappedCustomDescription combines a custom tool's description with any
// declared format/grammar specification so bridged models retain full guidance.
func WrappedCustomDescription(name string, tool map[string]any) string {
	desc, _ := tool["description"].(string)
	if formatObj, ok := tool["format"].(map[string]any); ok && len(formatObj) > 0 {
		var sb strings.Builder
		if desc != "" {
			sb.WriteString(desc)
			sb.WriteString("\n\n")
		}
		sb.WriteString("Pass the raw tool payload verbatim in the `input` string argument.")
		if syntax, _ := formatObj["syntax"].(string); syntax != "" {
			sb.WriteString(" Format syntax: ")
			sb.WriteString(syntax)
			sb.WriteString(".")
		}
		if def, _ := formatObj["definition"].(string); def != "" {
			sb.WriteString("\nGrammar/Format specification:\n")
			sb.WriteString(def)
		}
		return sb.String()
	}
	if desc == "" {
		return fmt.Sprintf("Custom freeform tool %q. Pass the raw payload verbatim in the `input` string argument.", name)
	}
	if !strings.Contains(desc, "`input`") {
		return desc + "\n\nPass the raw tool payload verbatim in the `input` string argument."
	}
	return desc
}

// WrappedCustomParameters returns the JSON Schema for a bridged custom tool.
func WrappedCustomParameters() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"input": map[string]any{
				"type":        "string",
				"description": "Raw freeform text payload for this custom tool.",
			},
		},
		"required":             []any{"input"},
		"additionalProperties": false,
	}
}

// BuiltinApplyPatchDefinition returns description + parameters for built-in {"type":"apply_patch"}.
func BuiltinApplyPatchDefinition() (string, map[string]any) {
	return "Apply a file create, update, or delete operation using V4A diff format.", map[string]any{
		"type": "object",
		"properties": map[string]any{
			"type": map[string]any{
				"type":        "string",
				"enum":        []any{"create_file", "update_file", "delete_file"},
				"description": "Patch operation type.",
			},
			"path": map[string]any{
				"type":        "string",
				"description": "Relative or absolute path of the target file.",
			},
			"diff": map[string]any{
				"type":        "string",
				"description": "Unified/V4A diff content (required for create_file and update_file).",
			},
		},
		"required":             []any{"type", "path"},
		"additionalProperties": false,
	}
}

// LocalShellDefinition returns description + parameters for built-in {"type":"local_shell"}.
func LocalShellDefinition() (string, map[string]any) {
	return "Execute a shell command in the local environment.", map[string]any{
		"type": "object",
		"properties": map[string]any{
			"command": map[string]any{
				"type":        "array",
				"items":       map[string]any{"type": "string"},
				"description": "Command and arguments array to execute.",
			},
			"timeout_ms": map[string]any{
				"type":        "integer",
				"description": "Optional timeout in milliseconds.",
			},
			"working_directory": map[string]any{
				"type":        "string",
				"description": "Optional working directory.",
			},
			"env": map[string]any{
				"type":                 "object",
				"additionalProperties": map[string]any{"type": "string"},
				"description":          "Optional environment variables.",
			},
			"user": map[string]any{
				"type":        "string",
				"description": "Optional user to run as.",
			},
		},
		"required":             []any{"command"},
		"additionalProperties": false,
	}
}

// ShellDefinition returns description + parameters for built-in {"type":"shell"}.
func ShellDefinition() (string, map[string]any) {
	return "Execute one or more shell commands in the workspace environment.", map[string]any{
		"type": "object",
		"properties": map[string]any{
			"commands": map[string]any{
				"type":        "array",
				"items":       map[string]any{"type": "string"},
				"description": "Shell command strings to execute.",
			},
			"timeout_ms": map[string]any{
				"type":        "integer",
				"description": "Optional timeout in milliseconds.",
			},
			"max_output_length": map[string]any{
				"type":        "integer",
				"description": "Optional max output characters.",
			},
		},
		"required":             []any{"commands"},
		"additionalProperties": false,
	}
}

// ToolSearchDefinition returns description + JSON Schema parameters for a
// bridged client-executed {"type":"tool_search"} tool.
func ToolSearchDefinition(tool map[string]any) (string, map[string]any) {
	desc := ""
	if tool != nil {
		desc, _ = tool["description"].(string)
	}
	if strings.TrimSpace(desc) == "" {
		desc = "Search over deferred tool metadata and load matching tools."
	}
	if tool != nil {
		if params, ok := tool["parameters"].(map[string]any); ok && len(params) > 0 {
			cp := cloneMapShallowRecursive(params)
			if cp["type"] == "object" && cp["properties"] == nil {
				cp["properties"] = map[string]any{}
			}
			return desc, cp
		}
	}
	return desc, map[string]any{
		"type": "object",
		"properties": map[string]any{
			"query": map[string]any{
				"type":        "string",
				"description": "Search query for deferred tools.",
			},
			"limit": map[string]any{
				"type":        "integer",
				"description": "Maximum number of tools to return.",
			},
		},
		"required":             []any{"query"},
		"additionalProperties": false,
	}
}

// BuildToolSearchCallItem constructs a Responses API tool_search_call item with
// parsed JSON arguments (matching Codex's ToolSearchCall wire schema).
func BuildToolSearchCallItem(id, callID, arguments, status string) map[string]any {
	if status == "" {
		status = "completed"
	}
	var argsVal any
	if trimmed := strings.TrimSpace(arguments); trimmed != "" {
		_ = json.Unmarshal([]byte(trimmed), &argsVal)
	}
	if argsVal == nil {
		argsVal = map[string]any{}
	}
	return map[string]any{
		"id":        id,
		"type":      "tool_search_call",
		"call_id":   callID,
		"execution": "client",
		"arguments": argsVal,
		"status":    status,
	}
}

// ExtractAdditionalToolLists scans a Responses API `input` value for Codex
// Responses Lite `{"type":"additional_tools","tools":[...]}` items in
// chronological order, returning each item's tools slice and the number of
// `additional_tools` items encountered.
func ExtractAdditionalToolLists(rawInput any) (lists [][]any, itemCount int) {
	items, ok := rawInput.([]any)
	if !ok || len(items) == 0 {
		return nil, 0
	}
	for _, raw := range items {
		m, ok := raw.(map[string]any)
		if !ok || m == nil {
			continue
		}
		t, _ := m["type"].(string)
		if t != "additional_tools" {
			continue
		}
		itemCount++
		if tools, ok := m["tools"].([]any); ok && len(tools) > 0 {
			lists = append(lists, tools)
		}
	}
	return lists, itemCount
}

// ExtractDiscoveredToolSearchLists collects `tools` arrays from
// `{"type":"tool_search_output","tools":[...]}` items in `input` so discovered
// tools remain callable on follow-up turns when native `tool_search` is bridged
// to a function tool.
func ExtractDiscoveredToolSearchLists(rawInput any) [][]any {
	items, ok := rawInput.([]any)
	if !ok || len(items) == 0 {
		return nil
	}
	var lists [][]any
	for _, raw := range items {
		m, ok := raw.(map[string]any)
		if !ok || m == nil {
			continue
		}
		t, _ := m["type"].(string)
		if t != "tool_search_output" {
			continue
		}
		if tools, ok := m["tools"].([]any); ok && len(tools) > 0 {
			lists = append(lists, tools)
		}
	}
	return lists
}

// MergeResponsesToolLists merges one or more Responses API tool slices in
// chronological order (e.g. session snapshot tools, incremental Responses Lite
// `additional_tools` items, discovered `tool_search_output` tools, and top-level
// `tools`).
//
// Any reserved default `"functions"` (or empty-named) namespace is unwrapped so
// its inner function and custom tools become top-level tools. When a later list
// redeclares an existing tool, singleton, or non-default namespace, the newer
// declaration replaces the earlier one in-place (matching Codex Responses Lite
// incremental `additional_tools` semantics).
func MergeResponsesToolLists(lists ...[]any) []any {
	return mergeResponsesTools(false, lists...)
}

// MergeDiscoveredToolLists merges discovered `tool_search_output.tools` slices
// into an active tool list, additively merging sub-tools when a non-default
// namespace already exists because `tool_search_output` carries only matched
// sub-tools rather than a full namespace redeclaration.
func MergeDiscoveredToolLists(base []any, discovered ...[]any) []any {
	all := make([][]any, 0, 1+len(discovered))
	if len(base) > 0 {
		all = append(all, base)
	}
	all = append(all, discovered...)
	return mergeResponsesTools(true, all...)
}

func mergeResponsesTools(additiveNamespaces bool, lists ...[]any) []any {
	var merged []any
	indexByKey := make(map[string]int)

	var ingest func(entry any)
	ingest = func(entry any) {
		tool, ok := entry.(map[string]any)
		if !ok || tool == nil {
			// Preserve non-object entries verbatim so downstream schema validators
			// report the expected error.
			merged = append(merged, entry)
			return
		}
		tType, _ := tool["type"].(string)
		switch tType {
		case "namespace":
			rawNS, _ := tool["name"].(string)
			nsName := NormalizeToolNamespace(rawNS)
			innerTools, _ := tool["tools"].([]any)
			if nsName == "" {
				for _, sub := range innerTools {
					subMap, ok := sub.(map[string]any)
					if !ok || subMap == nil {
						continue
					}
					cp := cloneMapShallowRecursive(subMap)
					if st, _ := cp["type"].(string); st == "" {
						cp["type"] = "function"
					}
					ingest(cp)
				}
				return
			}

			key := "ns:" + nsName
			if idx, exists := indexByKey[key]; exists {
				if additiveNamespaces {
					existingNS, _ := merged[idx].(map[string]any)
					if desc, _ := tool["description"].(string); desc != "" {
						existingNS["description"] = desc
					}
					existingSubs, _ := existingNS["tools"].([]any)
					existingNS["tools"] = mergeNamespaceSubTools(existingSubs, innerTools)
				} else {
					cp := cloneMapShallowRecursive(tool)
					cp["name"] = nsName
					cp["tools"] = mergeNamespaceSubTools(nil, innerTools)
					merged[idx] = cp
				}
				return
			}
			cp := cloneMapShallowRecursive(tool)
			cp["name"] = nsName
			cp["tools"] = mergeNamespaceSubTools(nil, innerTools)
			indexByKey[key] = len(merged)
			merged = append(merged, cp)

		case "function", "custom":
			name := extractResponsesToolName(tool, tType)
			cp := cloneMapShallowRecursive(tool)
			if name == "" {
				merged = append(merged, cp)
				return
			}
			key := "tool:" + name
			if idx, exists := indexByKey[key]; exists {
				merged[idx] = cp
				return
			}
			indexByKey[key] = len(merged)
			merged = append(merged, cp)

		case "tool_search":
			cp := cloneMapShallowRecursive(tool)
			const key = "singleton:tool_search"
			if idx, exists := indexByKey[key]; exists {
				merged[idx] = cp
				return
			}
			indexByKey[key] = len(merged)
			merged = append(merged, cp)

		case "web_search", "deepseek_web_search":
			cp := cloneMapShallowRecursive(tool)
			const key = "singleton:web_search"
			if idx, exists := indexByKey[key]; exists {
				merged[idx] = cp
				return
			}
			indexByKey[key] = len(merged)
			merged = append(merged, cp)

		case "deepseek_read_url":
			cp := cloneMapShallowRecursive(tool)
			const key = "singleton:deepseek_read_url"
			if idx, exists := indexByKey[key]; exists {
				merged[idx] = cp
				return
			}
			indexByKey[key] = len(merged)
			merged = append(merged, cp)

		case "apply_patch", "local_shell", "shell":
			cp := cloneMapShallowRecursive(tool)
			key := "builtin:" + tType
			if idx, exists := indexByKey[key]; exists {
				merged[idx] = cp
				return
			}
			indexByKey[key] = len(merged)
			merged = append(merged, cp)

		default:
			cp := cloneMapShallowRecursive(tool)
			if strings.HasPrefix(tType, "web_search_preview") {
				const key = "singleton:web_search"
				if idx, exists := indexByKey[key]; exists {
					merged[idx] = cp
					return
				}
				indexByKey[key] = len(merged)
			}
			merged = append(merged, cp)
		}
	}

	for _, list := range lists {
		for _, entry := range list {
			ingest(entry)
		}
	}
	return merged
}

func mergeNamespaceSubTools(existing []any, incoming []any) []any {
	out := make([]any, 0, len(existing)+len(incoming))
	idxByName := make(map[string]int, len(existing)+len(incoming))

	appendOrReplace := func(raw any) {
		m, ok := raw.(map[string]any)
		if !ok || m == nil {
			return
		}
		cp := cloneMapShallowRecursive(m)
		subType, _ := cp["type"].(string)
		if subType == "" {
			subType = "function"
			cp["type"] = "function"
		}
		name := extractResponsesToolName(cp, subType)
		if name == "" {
			out = append(out, cp)
			return
		}
		if idx, found := idxByName[name]; found {
			out[idx] = cp
			return
		}
		idxByName[name] = len(out)
		out = append(out, cp)
	}

	for _, el := range existing {
		appendOrReplace(el)
	}
	for _, el := range incoming {
		appendOrReplace(el)
	}
	return out
}

func extractResponsesToolName(tool map[string]any, nestedKey string) string {
	if name, _ := tool["name"].(string); name != "" {
		return name
	}
	if nestedKey != "" {
		if nested, ok := tool[nestedKey].(map[string]any); ok {
			if name, _ := nested["name"].(string); name != "" {
				return name
			}
		}
	}
	return ""
}

func cloneMapShallowRecursive(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	cp := make(map[string]any, len(m))
	for k, v := range m {
		cp[k] = cloneAnyRecursive(v)
	}
	return cp
}

func cloneSliceRecursive(s []any) []any {
	if s == nil {
		return nil
	}
	cp := make([]any, len(s))
	for i, v := range s {
		cp[i] = cloneAnyRecursive(v)
	}
	return cp
}

func cloneAnyRecursive(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return cloneMapShallowRecursive(x)
	case []any:
		return cloneSliceRecursive(x)
	default:
		return v
	}
}
