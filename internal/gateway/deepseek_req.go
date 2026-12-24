package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"

	"github.com/lieyan/responses2chat/internal/toolbridge"
)

// DeepSeekConfig controls deepseek_responses mode behavior inside gateway.Handler.
type DeepSeekConfig struct {
	UpstreamURL              string       // DeepSeek origin root URL (e.g. https://api.deepseek.com)
	PathPrefix               string       // Route prefix in dual mode (default "/deepseek")
	HTTPClient               *http.Client // Optional dedicated client (e.g. direct or separate proxy)
	TargetModel              string
	ModelMap                 map[string]string
	RestoreResponseModel     bool
	MapWebSearch             bool
	EnableReadURL            bool
	ConflictStrategy         string // "auto", "always_wrap", "never_wrap"
	MirrorReasoningToSummary bool
	DefaultReasoningEffort   string
	SessionStore             *toolbridge.SessionStore
}

func (c DeepSeekConfig) resolveTargetModel(requested string) string {
	req := strings.TrimSpace(requested)
	if mapped, ok := c.ModelMap[req]; ok && mapped != "" {
		return mapped
	}
	if strings.HasPrefix(req, "deepseek-") {
		return req
	}
	if c.TargetModel != "" {
		return c.TargetModel
	}
	return "deepseek-flash"
}

type dsTransformFlags struct {
	wrapApplyPatch    bool
	disableToolSearch bool
	stripStrict       bool
	stripCustomDesc   bool
}

type dsTransformedRequest struct {
	payload            map[string]any
	originalModel      string
	originalPrevRespID string
	instructions       string
	normalizedInputs   []map[string]any
	toolMeta           *toolbridge.ToolMeta
	stream             bool
	hasWebSearch       bool
	hasNativeCustom    bool
	hasToolSearch      bool
	hasStrictTools     bool
}

var dsUnsupportedTopLevelFields = []string{
	"store",
	"background",
	"metadata",
	"include",
	"prompt",
	"truncation",
	"service_tier",
	"safety_identifier",
	"prompt_cache_key",
	"prompt_cache_retention",
	"user",
	"verbosity",
	"context_management",
	"previous_response_id",
	"conversation",
}

func transformDeepSeekResponsesRequest(
	rawReq map[string]any,
	cfg DeepSeekConfig,
	flags dsTransformFlags,
	logger *log.Logger,
) (*dsTransformedRequest, error) {
	req := dsCloneMap(rawReq)
	if req == nil {
		return nil, errors.New("request body must be a JSON object")
	}

	origModel, ok := req["model"].(string)
	if !ok || strings.TrimSpace(origModel) == "" {
		return nil, errors.New("model must be a non-empty string")
	}
	if len(origModel) > maxModelNameBytes {
		return nil, fmt.Errorf("model must not exceed %d bytes", maxModelNameBytes)
	}

	origPrevID, _ := req["previous_response_id"].(string)
	stream := false
	if rawStream, exists := req["stream"]; exists {
		s, ok := rawStream.(bool)
		if !ok {
			return nil, errors.New("stream must be a boolean")
		}
		stream = s
	}

	var prevSnap *toolbridge.SessionSnapshot
	if origPrevID != "" && cfg.SessionStore != nil {
		if snap, found := cfg.SessionStore.GetSession(origPrevID); found {
			prevSnap = snap
		} else if logger != nil {
			logger.Printf("deepseek_responses: previous_response_id %s not found in session cache", logField(origPrevID))
		}
	}

	meta := toolbridge.NewToolMeta()
	if prevSnap != nil && prevSnap.ToolMeta != nil {
		meta = prevSnap.ToolMeta.Clone()
	}

	req["model"] = cfg.resolveTargetModel(origModel)

	instructions, _ := req["instructions"].(string)
	if instructions == "" && prevSnap != nil && prevSnap.Instructions != "" {
		instructions = prevSnap.Instructions
		req["instructions"] = instructions
	}

	dsNormalizeReasoningParam(req, cfg.DefaultReasoningEffort)
	dsNormalizeTextParam(req)

	hasWebSearch, hasNativeCustom, hasToolSearch, hasStrict := dsTransformTools(req, meta, cfg, flags, logger)
	dsTransformToolChoice(req, meta)

	normInputs := dsTransformInput(req, prevSnap, cfg.SessionStore, meta, flags, hasNativeCustom)
	if len(normInputs) > 0 {
		req["input"] = dsAnySliceFromMaps(normInputs)
	} else if instructions == "" {
		req["input"] = ""
	} else {
		delete(req, "input")
	}

	for _, f := range dsUnsupportedTopLevelFields {
		delete(req, f)
	}

	return &dsTransformedRequest{
		payload:            req,
		originalModel:      origModel,
		originalPrevRespID: origPrevID,
		instructions:       instructions,
		normalizedInputs:   normInputs,
		toolMeta:           meta,
		stream:             stream,
		hasWebSearch:       hasWebSearch,
		hasNativeCustom:    hasNativeCustom,
		hasToolSearch:      hasToolSearch,
		hasStrictTools:     hasStrict,
	}, nil
}

func dsNormalizeReasoningParam(req map[string]any, defaultEffort string) {
	raw, exists := req["reasoning"]
	if !exists || raw == nil {
		if defaultEffort != "" {
			req["reasoning"] = map[string]any{"effort": dsMapEffort(defaultEffort)}
		}
		return
	}
	rm, ok := raw.(map[string]any)
	if !ok {
		delete(req, "reasoning")
		return
	}
	effort, _ := rm["effort"].(string)
	if effort == "" {
		effort = defaultEffort
	}
	if effort == "" {
		delete(req, "reasoning")
		return
	}
	req["reasoning"] = map[string]any{"effort": dsMapEffort(effort)}
}

func dsMapEffort(effort string) string {
	switch strings.ToLower(strings.TrimSpace(effort)) {
	case "none", "off", "disabled":
		return "none"
	case "minimal", "low":
		return "low"
	case "medium", "high":
		return "high"
	case "xhigh", "max":
		return "max"
	default:
		return "high"
	}
}

func dsNormalizeTextParam(req map[string]any) {
	raw, ok := req["text"].(map[string]any)
	if !ok || raw == nil {
		return
	}
	delete(raw, "verbosity")
	if len(raw) == 0 {
		delete(req, "text")
	}
}

func dsTransformTools(
	req map[string]any,
	meta *toolbridge.ToolMeta,
	cfg DeepSeekConfig,
	flags dsTransformFlags,
	logger *log.Logger,
) (hasWebSearch, hasNativeCustom, hasToolSearch, hasStrict bool) {
	rawTools, ok := req["tools"].([]any)
	if !ok || len(rawTools) == 0 {
		return false, false, false, false
	}

	out := make([]any, 0, len(rawTools)+2)
	addedWebSearch := false
	addedReadURL := false
	addedToolSearch := false
	seenFuncNames := make(map[string]bool)

	addFunction := func(fn map[string]any) {
		name, _ := fn["name"].(string)
		if name == "" || seenFuncNames[name] {
			return
		}
		seenFuncNames[name] = true
		out = append(out, fn)
	}

	for _, entry := range rawTools {
		tool, ok := entry.(map[string]any)
		if !ok || tool == nil {
			continue
		}
		tType, _ := tool["type"].(string)
		switch tType {
		case "function":
			fn, strict := dsNormalizeFunctionTool(tool, flags)
			if strict {
				hasStrict = true
			}
			addFunction(fn)

		case "custom":
			name, _ := tool["name"].(string)
			if name == "" {
				continue
			}
			if name == "apply_patch" && !flags.wrapApplyPatch {
				delete(meta.WrappedCustomTools, "apply_patch")
				ct := map[string]any{
					"type": "custom",
					"name": "apply_patch",
				}
				if !flags.stripCustomDesc {
					if desc, _ := tool["description"].(string); desc != "" {
						ct["description"] = desc
					}
				}
				out = append(out, ct)
				hasNativeCustom = true
			} else {
				meta.WrappedCustomTools[name] = true
				addFunction(dsBuildWrappedCustomFunc(name, tool, flags))
			}

		case "apply_patch":
			meta.BuiltinApplyPatch = toolbridge.BuiltinApplyPatchFuncName
			desc, params := toolbridge.BuiltinApplyPatchDefinition()
			addFunction(map[string]any{
				"type":        "function",
				"name":        toolbridge.BuiltinApplyPatchFuncName,
				"description": desc,
				"parameters":  params,
			})

		case "local_shell":
			meta.LocalShellFunc = toolbridge.LocalShellFuncName
			desc, params := toolbridge.LocalShellDefinition()
			addFunction(map[string]any{
				"type":        "function",
				"name":        toolbridge.LocalShellFuncName,
				"description": desc,
				"parameters":  params,
			})

		case "shell":
			meta.ShellFunc = toolbridge.ShellFuncName
			desc, params := toolbridge.ShellDefinition()
			addFunction(map[string]any{
				"type":        "function",
				"name":        toolbridge.ShellFuncName,
				"description": desc,
				"parameters":  params,
			})

		case "namespace":
			nsName, _ := tool["name"].(string)
			nsDesc, _ := tool["description"].(string)
			innerTools, _ := tool["tools"].([]any)
			for _, sub := range innerTools {
				subTool, ok := sub.(map[string]any)
				if !ok || subTool == nil {
					continue
				}
				subType, _ := subTool["type"].(string)
				subName, _ := subTool["name"].(string)
				if subName == "" {
					continue
				}
				flatName := toolbridge.MakeFlatNamespaceName(nsName, subName, seenFuncNames)
				isCustom := subType == "custom"
				meta.NamespaceByFlat[flatName] = toolbridge.NamespaceTarget{
					Namespace: nsName,
					Name:      subName,
					IsCustom:  isCustom,
				}
				meta.FlatByNamespaceKey[toolbridge.NSKey(nsName, subName)] = flatName

				subClone := dsCloneMap(subTool)
				subDesc, _ := subClone["description"].(string)
				if nsName != "" {
					prefix := fmt.Sprintf("[Namespace: %s]", nsName)
					if nsDesc != "" {
						prefix += " " + nsDesc
					}
					if subDesc != "" {
						subClone["description"] = prefix + "\n" + subDesc
					} else {
						subClone["description"] = prefix
					}
				}
				if isCustom {
					meta.WrappedCustomTools[flatName] = true
					addFunction(dsBuildWrappedCustomFunc(flatName, subClone, flags))
				} else {
					subClone["type"] = "function"
					subClone["name"] = flatName
					fn, strict := dsNormalizeFunctionTool(subClone, flags)
					if strict {
						hasStrict = true
					}
					addFunction(fn)
				}
			}

		case "web_search", "web_search_preview", "web_search_preview_2025_03_11", "deepseek_web_search":
			hasWebSearch = true
			if !addedWebSearch {
				addedWebSearch = true
				if cfg.MapWebSearch || tType == "deepseek_web_search" {
					out = append(out, map[string]any{"type": "deepseek_web_search"})
					if cfg.EnableReadURL && !addedReadURL {
						addedReadURL = true
						out = append(out, map[string]any{"type": "deepseek_read_url"})
					}
				} else {
					out = append(out, map[string]any{"type": "web_search"})
				}
			}

		case "deepseek_read_url":
			if !addedReadURL {
				addedReadURL = true
				out = append(out, map[string]any{"type": "deepseek_read_url"})
			}

		case "tool_search":
			if flags.disableToolSearch {
				continue
			}
			if !addedToolSearch {
				addedToolSearch = true
				hasToolSearch = true
				ts := dsCloneMap(tool)
				ts["execution"] = "client"
				out = append(out, ts)
			}

		default:
			if logger != nil {
				logger.Printf("deepseek_responses: dropping unsupported tool type %s", logField(tType))
			}
		}
	}

	if len(out) == 0 {
		delete(req, "tools")
	} else {
		req["tools"] = out
	}
	return hasWebSearch, hasNativeCustom, hasToolSearch, hasStrict
}

func dsNormalizeFunctionTool(tool map[string]any, flags dsTransformFlags) (map[string]any, bool) {
	fn := map[string]any{"type": "function"}
	if name, _ := tool["name"].(string); name != "" {
		fn["name"] = name
	}
	if desc, _ := tool["description"].(string); desc != "" {
		fn["description"] = desc
	}
	if params, ok := tool["parameters"].(map[string]any); ok && len(params) > 0 {
		fn["parameters"] = dsCloneMap(params)
	} else {
		fn["parameters"] = map[string]any{"type": "object", "properties": map[string]any{}}
	}
	hasStrict := false
	if !flags.stripStrict {
		if strict, ok := tool["strict"].(bool); ok {
			fn["strict"] = strict
			if strict {
				hasStrict = true
			}
		}
	}
	if !flags.disableToolSearch {
		if dl, ok := tool["defer_loading"].(bool); ok && dl {
			fn["defer_loading"] = true
		}
	}
	return fn, hasStrict
}

func dsBuildWrappedCustomFunc(name string, tool map[string]any, flags dsTransformFlags) map[string]any {
	fn := map[string]any{
		"type":        "function",
		"name":        name,
		"description": toolbridge.WrappedCustomDescription(name, tool),
		"parameters":  toolbridge.WrappedCustomParameters(),
	}
	if !flags.disableToolSearch {
		if dl, ok := tool["defer_loading"].(bool); ok && dl {
			fn["defer_loading"] = true
		}
	}
	return fn
}

func dsTransformToolChoice(req map[string]any, meta *toolbridge.ToolMeta) {
	raw, exists := req["tool_choice"]
	if !exists || raw == nil {
		return
	}
	if s, ok := raw.(string); ok {
		switch s {
		case "auto", "none", "required":
			return
		default:
			req["tool_choice"] = "auto"
			return
		}
	}
	tc, ok := raw.(map[string]any)
	if !ok {
		req["tool_choice"] = "auto"
		return
	}
	tType, _ := tc["type"].(string)
	switch tType {
	case "function":
		name, _ := tc["name"].(string)
		ns, _ := tc["namespace"].(string)
		if ns != "" && name != "" {
			if flat, ok := meta.FlatByNamespaceKey[toolbridge.NSKey(ns, name)]; ok {
				tc["name"] = flat
			} else {
				tc["name"] = toolbridge.SanitizeIdentifier(ns + "__" + name)
			}
			delete(tc, "namespace")
		}
	case "custom":
		name, _ := tc["name"].(string)
		if meta.WrappedCustomTools[name] {
			req["tool_choice"] = map[string]any{"type": "function", "name": name}
		}
	case "apply_patch":
		if meta.BuiltinApplyPatch != "" {
			req["tool_choice"] = map[string]any{"type": "function", "name": meta.BuiltinApplyPatch}
		}
	case "local_shell":
		if meta.LocalShellFunc != "" {
			req["tool_choice"] = map[string]any{"type": "function", "name": meta.LocalShellFunc}
		}
	case "shell":
		if meta.ShellFunc != "" {
			req["tool_choice"] = map[string]any{"type": "function", "name": meta.ShellFunc}
		}
	case "web_search", "web_search_preview", "web_search_preview_2025_03_11", "deepseek_web_search", "deepseek_read_url":
		req["tool_choice"] = "auto"
	case "allowed_tools":
		mode, _ := tc["mode"].(string)
		if mode != "required" && mode != "none" {
			mode = "auto"
		}
		req["tool_choice"] = mode
	default:
		req["tool_choice"] = "auto"
	}
}

func dsTransformInput(
	req map[string]any,
	prevSnap *toolbridge.SessionSnapshot,
	sessStore *toolbridge.SessionStore,
	meta *toolbridge.ToolMeta,
	flags dsTransformFlags,
	hasNativeApplyPatch bool,
) []map[string]any {
	incoming := dsExtractInputItems(req["input"])

	var combined []map[string]any
	if prevSnap != nil && len(prevSnap.HistoryItems) > 0 {
		combined = append(combined, prevSnap.HistoryItems...)
		existingKeys := make(map[string]bool, len(combined))
		for _, it := range combined {
			if k := dsItemDedupKey(it); k != "" {
				existingKeys[k] = true
			}
		}
		for _, it := range incoming {
			if k := dsItemDedupKey(it); k != "" && existingKeys[k] {
				continue
			}
			combined = append(combined, it)
		}
	} else {
		combined = incoming
	}

	out := make([]map[string]any, 0, len(combined))
	seenCallIDs := make(map[string]string)

	for _, rawItem := range combined {
		item := dsCloneMap(rawItem)
		if item == nil {
			continue
		}
		iType, _ := item["type"].(string)
		if iType == "" {
			if _, hasRole := item["role"]; hasRole {
				iType = "message"
				item["type"] = "message"
			}
		}

		switch iType {
		case "message":
			if normMsg := dsNormalizeMessageItem(item); normMsg != nil {
				out = append(out, normMsg)
			}

		case "reasoning":
			if normReason := dsNormalizeReasoningItem(item, sessStore); normReason != nil {
				out = append(out, normReason)
			}

		case "function_call":
			name, _ := item["name"].(string)
			ns, _ := item["namespace"].(string)
			if ns != "" && name != "" {
				if flat, ok := meta.FlatByNamespaceKey[toolbridge.NSKey(ns, name)]; ok {
					item["name"] = flat
				} else {
					item["name"] = toolbridge.SanitizeIdentifier(ns + "__" + name)
				}
				delete(item, "namespace")
				name, _ = item["name"].(string)
			}
			if _, ok := item["arguments"].(string); !ok {
				if item["arguments"] == nil {
					item["arguments"] = "{}"
				} else if b, err := marshalJSONNoEscape(item["arguments"]); err == nil {
					item["arguments"] = string(b)
				}
			}
			if name == "apply_patch" && hasNativeApplyPatch && !flags.wrapApplyPatch && !meta.WrappedCustomTools["apply_patch"] {
				argsStr, _ := item["arguments"].(string)
				ct := map[string]any{
					"type":    "custom_tool_call",
					"call_id": item["call_id"],
					"name":    "apply_patch",
					"input":   toolbridge.ExtractWrappedCustomInput(argsStr),
				}
				if id, _ := item["id"].(string); id != "" {
					ct["id"] = id
				}
				if callID, _ := item["call_id"].(string); callID != "" {
					seenCallIDs[callID] = "custom_tool_call"
				}
				out = append(out, ct)
				continue
			}
			if callID, _ := item["call_id"].(string); callID != "" {
				seenCallIDs[callID] = "function_call"
			}
			out = append(out, item)

		case "function_call_output":
			callID, _ := item["call_id"].(string)
			if callID == "" || seenCallIDs[callID] == "" {
				out = append(out, dsOrphanOutputAsMessage(callID, item["output"]))
				continue
			}
			if seenCallIDs[callID] == "custom_tool_call" {
				item["type"] = "custom_tool_call_output"
			}
			out = append(out, item)

		case "custom_tool_call":
			name, _ := item["name"].(string)
			ns, _ := item["namespace"].(string)
			callID, _ := item["call_id"].(string)
			rawIn := dsStringifyAny(item["input"])

			flatName := name
			if ns != "" && name != "" {
				if f, ok := meta.FlatByNamespaceKey[toolbridge.NSKey(ns, name)]; ok {
					flatName = f
				} else {
					flatName = toolbridge.SanitizeIdentifier(ns + "__" + name)
				}
			}

			shouldWrap := name != "apply_patch" || ns != "" || meta.WrappedCustomTools[flatName] || flags.wrapApplyPatch
			if shouldWrap {
				meta.WrappedCustomTools[flatName] = true
				argsBytes, _ := marshalJSONNoEscape(map[string]string{"input": rawIn})
				fc := map[string]any{
					"type":      "function_call",
					"call_id":   callID,
					"name":      flatName,
					"arguments": string(argsBytes),
				}
				if id, _ := item["id"].(string); id != "" {
					fc["id"] = id
				}
				if callID != "" {
					seenCallIDs[callID] = "function_call"
				}
				out = append(out, fc)
			} else {
				ct := map[string]any{
					"type":    "custom_tool_call",
					"call_id": callID,
					"name":    "apply_patch",
					"input":   rawIn,
				}
				if id, _ := item["id"].(string); id != "" {
					ct["id"] = id
				}
				if callID != "" {
					seenCallIDs[callID] = "custom_tool_call"
				}
				out = append(out, ct)
			}

		case "custom_tool_call_output":
			callID, _ := item["call_id"].(string)
			callType := seenCallIDs[callID]
			if callID == "" || callType == "" {
				out = append(out, dsOrphanOutputAsMessage(callID, item["output"]))
				continue
			}
			if callType == "function_call" {
				item["type"] = "function_call_output"
			}
			out = append(out, item)

		case "apply_patch_call":
			callID, _ := item["call_id"].(string)
			argsBytes, _ := marshalJSONNoEscape(item["operation"])
			if len(argsBytes) == 0 || string(argsBytes) == "null" {
				argsBytes = []byte("{}")
			}
			fc := map[string]any{
				"type":      "function_call",
				"call_id":   callID,
				"name":      toolbridge.BuiltinApplyPatchFuncName,
				"arguments": string(argsBytes),
			}
			if id, _ := item["id"].(string); id != "" {
				fc["id"] = id
			}
			if callID != "" {
				seenCallIDs[callID] = "function_call"
			}
			out = append(out, fc)

		case "apply_patch_call_output":
			callID, _ := item["call_id"].(string)
			if callID == "" || seenCallIDs[callID] == "" {
				out = append(out, dsOrphanOutputAsMessage(callID, item["output"]))
				continue
			}
			outputStr := dsStringifyAny(item["output"])
			if status, _ := item["status"].(string); status != "" && outputStr == "" {
				outputStr = fmt.Sprintf("apply_patch status: %s", status)
			}
			out = append(out, map[string]any{
				"type":    "function_call_output",
				"call_id": callID,
				"output":  outputStr,
			})

		case "local_shell_call":
			callID, _ := item["call_id"].(string)
			action, _ := item["action"].(map[string]any)
			actionCopy := dsCloneMap(action)
			delete(actionCopy, "type")
			argsBytes, _ := marshalJSONNoEscape(actionCopy)
			if len(argsBytes) == 0 || string(argsBytes) == "null" {
				argsBytes = []byte("{}")
			}
			fc := map[string]any{
				"type":      "function_call",
				"call_id":   callID,
				"name":      toolbridge.LocalShellFuncName,
				"arguments": string(argsBytes),
			}
			if id, _ := item["id"].(string); id != "" {
				fc["id"] = id
			}
			if callID != "" {
				seenCallIDs[callID] = "function_call"
			}
			out = append(out, fc)

		case "local_shell_call_output":
			callID, _ := item["call_id"].(string)
			if callID == "" || seenCallIDs[callID] == "" {
				out = append(out, dsOrphanOutputAsMessage(callID, item["output"]))
				continue
			}
			out = append(out, map[string]any{
				"type":    "function_call_output",
				"call_id": callID,
				"output":  dsStringifyAny(item["output"]),
			})

		case "shell_call":
			callID, _ := item["call_id"].(string)
			argsBytes, _ := marshalJSONNoEscape(item["action"])
			if len(argsBytes) == 0 || string(argsBytes) == "null" {
				argsBytes = []byte("{}")
			}
			fc := map[string]any{
				"type":      "function_call",
				"call_id":   callID,
				"name":      toolbridge.ShellFuncName,
				"arguments": string(argsBytes),
			}
			if id, _ := item["id"].(string); id != "" {
				fc["id"] = id
			}
			if callID != "" {
				seenCallIDs[callID] = "function_call"
			}
			out = append(out, fc)

		case "shell_call_output":
			callID, _ := item["call_id"].(string)
			if callID == "" || seenCallIDs[callID] == "" {
				out = append(out, dsOrphanOutputAsMessage(callID, item["output"]))
				continue
			}
			out = append(out, map[string]any{
				"type":    "function_call_output",
				"call_id": callID,
				"output":  dsStringifyAny(item["output"]),
			})

		case "web_search_call":
			out = append(out, item)

		case "tool_search_call", "tool_search_output":
			if !flags.disableToolSearch {
				out = append(out, item)
			}

		case "item_reference":
			if id, _ := item["id"].(string); id != "" && sessStore != nil {
				if cached, ok := sessStore.GetReasoning(id); ok {
					out = append(out, cached)
				}
			}
		}
	}

	return out
}

func dsNormalizeMessageItem(item map[string]any) map[string]any {
	role, _ := item["role"].(string)
	if role == "" {
		role = "user"
	}
	msg := map[string]any{"type": "message", "role": role}
	switch content := item["content"].(type) {
	case string:
		msg["content"] = content
	case []any:
		parts := make([]any, 0, len(content))
		hadImageInAssistant := false
		for _, p := range content {
			pm, ok := p.(map[string]any)
			if !ok || pm == nil {
				continue
			}
			pt, _ := pm["type"].(string)
			if role == "assistant" && (pt == "input_image" || pt == "image_url" || pt == "image") {
				hadImageInAssistant = true
				continue
			}
			parts = append(parts, dsCloneMap(pm))
		}
		if len(parts) == 0 {
			if hadImageInAssistant {
				msg["content"] = "[image omitted]"
			} else {
				msg["content"] = ""
			}
		} else {
			msg["content"] = parts
		}
	case nil:
		msg["content"] = ""
	default:
		msg["content"] = dsStringifyAny(content)
	}
	return msg
}

func dsNormalizeReasoningItem(item map[string]any, sessStore *toolbridge.SessionStore) map[string]any {
	id, _ := item["id"].(string)
	if rawContent, ok := item["content"].([]any); ok && len(rawContent) > 0 {
		parts := make([]any, 0, len(rawContent))
		for _, p := range rawContent {
			pm, ok := p.(map[string]any)
			if !ok {
				continue
			}
			pt, _ := pm["type"].(string)
			text, _ := pm["text"].(string)
			if text == "" {
				continue
			}
			if pt == "" || pt == "reasoning_text" || pt == "text" {
				parts = append(parts, map[string]any{"type": "reasoning_text", "text": text})
			}
		}
		if len(parts) > 0 {
			res := map[string]any{"type": "reasoning", "content": parts}
			if id != "" {
				res["id"] = id
			}
			return res
		}
	}
	if id != "" && sessStore != nil {
		if cached, ok := sessStore.GetReasoning(id); ok {
			return cached
		}
	}
	return nil
}

func dsExtractInputItems(raw any) []map[string]any {
	switch v := raw.(type) {
	case nil:
		return nil
	case string:
		if v == "" {
			return nil
		}
		return []map[string]any{{"type": "message", "role": "user", "content": v}}
	case []any:
		out := make([]map[string]any, 0, len(v))
		for _, el := range v {
			switch it := el.(type) {
			case map[string]any:
				out = append(out, it)
			case string:
				out = append(out, map[string]any{"type": "message", "role": "user", "content": it})
			}
		}
		return out
	case map[string]any:
		return []map[string]any{v}
	default:
		return nil
	}
}

func dsOrphanOutputAsMessage(callID string, output any) map[string]any {
	label := "previous tool"
	if callID != "" {
		label = "call_id=" + callID
	}
	return map[string]any{
		"type":    "message",
		"role":    "user",
		"content": fmt.Sprintf("[Tool result for %s]\n%s", label, dsStringifyAny(output)),
	}
}

func dsItemDedupKey(item map[string]any) string {
	t, _ := item["type"].(string)
	if callID, _ := item["call_id"].(string); callID != "" && t != "" {
		return t + ":call:" + callID
	}
	if id, _ := item["id"].(string); id != "" && t != "" {
		return t + ":id:" + id
	}
	return ""
}

func dsStringifyAny(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	default:
		b, err := marshalJSONNoEscape(x)
		if err != nil {
			return fmt.Sprintf("%v", v)
		}
		return string(b)
	}
}

func dsAnySliceFromMaps(items []map[string]any) []any {
	out := make([]any, len(items))
	for i, m := range items {
		out[i] = m
	}
	return out
}

func dsCloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	b, err := marshalJSONNoEscape(m)
	if err != nil {
		cp := make(map[string]any, len(m))
		for k, v := range m {
			cp[k] = v
		}
		return cp
	}
	var cp map[string]any
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.UseNumber()
	if err := dec.Decode(&cp); err != nil {
		return nil
	}
	return cp
}
