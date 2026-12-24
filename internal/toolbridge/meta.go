package toolbridge

import (
	"encoding/json"
	"fmt"
	"strings"
)

const (
	BuiltinApplyPatchFuncName = "__r2c_builtin_apply_patch"
	LocalShellFuncName        = "__r2c_local_shell"
	ShellFuncName             = "__r2c_shell"
)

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
	WrappedCustomTools map[string]bool            // custom tool names bridged via function wrapper
	NamespaceByFlat    map[string]NamespaceTarget // flattened name -> original namespace + name
	FlatByNamespaceKey map[string]string          // "ns\x00name" -> flattened name
	BuiltinApplyPatch  string                     // bridged function name if {"type":"apply_patch"} was present
	LocalShellFunc     string                     // bridged function name if {"type":"local_shell"} was present
	ShellFunc          string                     // bridged function name if {"type":"shell"} was present
}

func NewToolMeta() *ToolMeta {
	return &ToolMeta{
		WrappedCustomTools: make(map[string]bool),
		NamespaceByFlat:    make(map[string]NamespaceTarget),
		FlatByNamespaceKey: make(map[string]string),
	}
}

func (m *ToolMeta) Clone() *ToolMeta {
	if m == nil {
		return NewToolMeta()
	}
	cp := NewToolMeta()
	for k, v := range m.WrappedCustomTools {
		cp.WrappedCustomTools[k] = v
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
	return cp
}

// HasBridges reports whether any non-standard tool mapping is active.
func (m *ToolMeta) HasBridges() bool {
	if m == nil {
		return false
	}
	return len(m.WrappedCustomTools) > 0 ||
		len(m.NamespaceByFlat) > 0 ||
		m.BuiltinApplyPatch != "" ||
		m.LocalShellFunc != "" ||
		m.ShellFunc != ""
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
)

// ClassifyFunctionCall inspects an upstream function call name against ToolMeta.
func (m *ToolMeta) ClassifyFunctionCall(name string) (kind CallKind, origName, namespace string) {
	if m == nil || name == "" {
		return CallKindNative, name, ""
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
	if m.WrappedCustomTools[name] {
		return CallKindWrappedCustom, name, ""
	}
	return CallKindNative, name, ""
}

// RewriteFunctionCallItem rewrites an upstream function_call output item into
// the client-expected Responses item shape according to ToolMeta.
func (m *ToolMeta) RewriteFunctionCallItem(id, callID, name, arguments, status string) map[string]any {
	if status == "" {
		status = "completed"
	}
	kind, origName, ns := m.ClassifyFunctionCall(name)
	switch kind {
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
			"input":   ExtractWrappedCustomInput(arguments),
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
