package gateway

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"sort"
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
	DisableDSML              bool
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
	wrapApplyPatch         bool
	disableToolSearch      bool
	stripStrict            bool
	stripCustomDesc        bool
	disableReadURL         bool
	fallbackPlainWebSearch bool
	disableWebSearch       bool
	stripImages            bool
}

type dsTransformedRequest struct {
	payload                 map[string]any
	originalModel           string
	targetModel             string
	originalPrevRespID      string
	originalToolChoice      any
	session                 toolbridge.SessionSnapshot
	sessionReuse            toolbridge.SessionReuse
	toolMeta                *toolbridge.ToolMeta
	allowedToolNames        map[string]bool
	toolChoiceNone          bool
	wantsReasoningSummary   bool
	wantsEncryptedReasoning bool
	stream                  bool
	hasWebSearch            bool
	hasDeepSeekWebSearch    bool
	hasReadURL              bool
	hasNativeCustom         bool
	hasToolSearch           bool
	hasStrictTools          bool
	hasImages               bool

	// Diagnostic metadata (schema-only, no user prompts or secrets).
	rawToolCount     int
	rawToolSummary   string
	addToolItemCount int
	addToolCount     int
	addToolSummary   string
	sentToolCount    int
	sentToolSum      string
	rawToolChoice    string
	sentToolChoice   string
	rawTopKeys       string
	prevRespStatus   string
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
	"prompt_cache_options",
	"stream_options",
	"client_metadata",
	"access_programs",
	"request_country",
	"generate",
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
	prevRespStatus := "none"
	if origPrevID != "" {
		if cfg.SessionStore != nil {
			if snap, found := cfg.SessionStore.GetSession(origPrevID); found {
				prevSnap = snap
				prevRespStatus = "hit"
			} else {
				prevRespStatus = "miss"
				if logger != nil {
					logger.Printf("deepseek_responses: previous_response_id %s not found in session cache", logField(origPrevID))
				}
			}
		} else {
			prevRespStatus = "no_store"
		}
	}

	rawToolCount, rawToolSummary := dsSummarizeTools(rawReq["tools"])
	addLists, addToolItemCount := toolbridge.ExtractAdditionalToolLists(rawReq["input"])
	addToolCount, addToolSummary := 0, "[]"
	if addToolItemCount > 0 {
		mergedAdd := toolbridge.MergeResponsesToolLists(addLists...)
		addToolCount, addToolSummary = dsSummarizeTools(mergedAdd)
	}
	rawToolChoice := dsSummarizeToolChoice(rawReq["tool_choice"])
	rawTopKeys := dsSummarizeTopKeys(rawReq)

	// Rebuild the current mappings from the merged declarations. Copying the
	// previous turn's reverse map would keep removed tools callable via DSML.
	meta := toolbridge.NewToolMeta()
	meta.DisableDSML = cfg.DisableDSML
	allowedToolNames := make(map[string]bool)

	targetModel := cfg.resolveTargetModel(origModel)
	req["model"] = targetModel
	isV4Pro := strings.Contains(strings.ToLower(targetModel), "pro")

	// Model-aware proactive flags so unmodified OpenAI/Codex clients work on
	// the first attempt without wasted 400 round-trips.
	effectiveFlags := flags
	if isV4Pro {
		effectiveFlags.disableToolSearch = true
		effectiveFlags.stripImages = true
	}

	wantsEncryptedReasoning := dsIncludeHas(req["include"], "reasoning.encrypted_content")
	wantsReasoningSummary := cfg.MirrorReasoningToSummary || dsRequestWantsReasoningSummary(req)

	instructions, _ := req["instructions"].(string)
	if instructions == "" && prevSnap != nil && prevSnap.Instructions != "" {
		instructions = prevSnap.Instructions
		req["instructions"] = instructions
	}

	dsNormalizeReasoningParam(req, cfg.DefaultReasoningEffort)
	dsNormalizeTextParam(req)

	combined := dsCombineInput(req["input"], prevSnap)
	var prior []any
	if prevSnap != nil {
		prior = dsAnySliceFromMaps(prevSnap.EffectiveTools)
	}
	top, ok := req["tools"].([]any)
	if req["tools"] != nil && !ok {
		return nil, errors.New("tools must be an array")
	}
	lists := append([][]any{prior}, addLists...)
	declared := toolbridge.MergeResponsesToolLists(append(lists, top)...)
	discoveries := activeDiscoveries(combined)
	merged := declared
	if len(discoveries) > 0 {
		merged = toolbridge.MergeDiscoveredToolLists(declared, discoveries...)
	}

	// Decide once for definitions, search history, deferred loading and retry.
	hasWeb := !effectiveFlags.disableWebSearch && dsToolSliceHasWebSearch(merged)
	choice, _ := object(req["tool_choice"])
	if hasWeb && cfg.ConflictStrategy == "always_wrap" {
		effectiveFlags.wrapApplyPatch = true
	}
	if hasWeb || choice["type"] == "allowed_tools" || !dsToolsHasClientToolSearch(merged) || reservedFunctionNames(merged)["tool_search"] {
		effectiveFlags.disableToolSearch = true
	}

	// Assign aliases to declared and discovered tools together, before replay.
	// Keep original declarations in the session. The current choice only
	// restricts this request.
	effectiveTools := dsExtractOutputMaps(declared)
	wireTools, toolStats := dsTransformToolSlice(merged, meta, allowedToolNames, cfg, effectiveFlags, isV4Pro, logger)
	var searchDefinitions map[toolSelector]map[string]any
	if meta.NativeToolSearch && len(discoveries) > 0 {
		explicit := make(map[toolSelector]bool)
		for _, key := range definitionSelectors(declared) {
			explicit[key] = true
		}
		searchDefinitions = make(map[toolSelector]map[string]any)
		base := wireTools[:0]
		for _, raw := range wireTools {
			tool, _ := object(raw)
			key := upstreamSelector(tool, meta)
			searchDefinitions[key] = tool
			if explicit[key] || tool["type"] == "deepseek_read_url" {
				base = append(base, tool)
			}
		}
		wireTools = base
	}
	if len(wireTools) > 0 {
		req["tools"] = wireTools
	} else {
		delete(req, "tools")
	}
	normInputs, hasImages := dsTransformInput(req, combined, prevSnap, cfg.SessionStore, meta, effectiveFlags, isV4Pro, toolStats.hasNativeCustom)
	toolChoiceNone, err := dsTransformToolChoice(req, meta, allowedToolNames, searchDefinitions)
	if err != nil {
		return nil, err
	}
	if len(normInputs) > 0 {
		req["input"] = dsWireInputs(normInputs, meta, searchDefinitions)
	} else if instructions == "" {
		req["input"] = ""
	} else {
		delete(req, "input")
	}

	for _, f := range dsUnsupportedTopLevelFields {
		delete(req, f)
	}

	sentToolCount, sentToolSum := dsSummarizeTools(req["tools"])
	sentToolChoice := dsSummarizeToolChoice(req["tool_choice"])

	session := toolbridge.SessionSnapshot{
		Instructions:     instructions,
		HistoryItems:     normInputs,
		EffectiveTools:   effectiveTools,
		ToolMeta:         meta,
		AllowedToolNames: allowedToolNames,
	}
	return &dsTransformedRequest{
		payload:                 req,
		originalModel:           origModel,
		targetModel:             targetModel,
		originalPrevRespID:      origPrevID,
		originalToolChoice:      rawReq["tool_choice"],
		session:                 session,
		sessionReuse:            prevSnap.ReuseFor(&session),
		toolMeta:                meta,
		allowedToolNames:        allowedToolNames,
		toolChoiceNone:          toolChoiceNone,
		wantsReasoningSummary:   wantsReasoningSummary,
		wantsEncryptedReasoning: wantsEncryptedReasoning,
		stream:                  stream,
		hasWebSearch:            toolStats.hasWebSearch,
		hasDeepSeekWebSearch:    toolStats.hasDeepSeekWebSearch,
		hasReadURL:              toolStats.hasReadURL,
		hasNativeCustom:         toolStats.hasNativeCustom,
		hasToolSearch:           toolStats.hasToolSearch,
		hasStrictTools:          toolStats.hasStrictTools,
		hasImages:               hasImages,
		rawToolCount:            rawToolCount,
		rawToolSummary:          rawToolSummary,
		addToolItemCount:        addToolItemCount,
		addToolCount:            addToolCount,
		addToolSummary:          addToolSummary,
		sentToolCount:           sentToolCount,
		sentToolSum:             sentToolSum,
		rawToolChoice:           rawToolChoice,
		sentToolChoice:          sentToolChoice,
		rawTopKeys:              rawTopKeys,
		prevRespStatus:          prevRespStatus,
	}, nil
}

func dsIncludeHas(raw any, target string) bool {
	arr, ok := raw.([]any)
	if !ok {
		return false
	}
	for _, el := range arr {
		if s, ok := el.(string); ok && strings.EqualFold(strings.TrimSpace(s), target) {
			return true
		}
	}
	return false
}

func dsRequestWantsReasoningSummary(req map[string]any) bool {
	rm, ok := req["reasoning"].(map[string]any)
	if !ok || rm == nil {
		return false
	}
	summary, _ := rm["summary"].(string)
	switch strings.ToLower(strings.TrimSpace(summary)) {
	case "", "none", "off", "disabled":
		return false
	default:
		return true
	}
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
	case "xhigh", "ultra", "max":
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

type dsToolStats struct {
	hasWebSearch         bool
	hasDeepSeekWebSearch bool
	hasReadURL           bool
	hasNativeCustom      bool
	hasToolSearch        bool
	hasStrictTools       bool
}

func dsToolsHasClientToolSearch(rawTools []any) bool {
	for _, entry := range rawTools {
		tool, ok := entry.(map[string]any)
		if !ok || tool == nil {
			continue
		}
		if tType, _ := tool["type"].(string); tType == "tool_search" {
			execMode, _ := tool["execution"].(string)
			if strings.EqualFold(strings.TrimSpace(execMode), "client") {
				return true
			}
		}
	}
	return false
}

func dsToolSliceHasWebSearch(rawTools []any) bool {
	for _, entry := range rawTools {
		tool, ok := entry.(map[string]any)
		if !ok || tool == nil {
			continue
		}
		tType, _ := tool["type"].(string)
		if tType == "web_search" || tType == "deepseek_web_search" || strings.HasPrefix(tType, "web_search_preview") {
			return true
		}
	}
	return false
}

func dsUnwrapDefaultNamespaces(rawTools []any) []any {
	out := make([]any, 0, len(rawTools))
	var appendTool func(entry any)
	appendTool = func(entry any) {
		tool, ok := entry.(map[string]any)
		if !ok || tool == nil {
			out = append(out, entry)
			return
		}
		if tType, _ := tool["type"].(string); tType == "namespace" {
			nsName, _ := tool["name"].(string)
			if toolbridge.NormalizeToolNamespace(nsName) == "" {
				inner, _ := tool["tools"].([]any)
				for _, sub := range inner {
					if sm, ok := sub.(map[string]any); ok && sm != nil {
						cp := dsCloneMap(sm)
						if st, _ := cp["type"].(string); st == "" {
							cp["type"] = "function"
						}
						appendTool(cp)
					}
				}
				return
			}
		}
		out = append(out, tool)
	}
	for _, el := range rawTools {
		appendTool(el)
	}
	return out
}

func dsTransformToolSlice(
	rawTools []any,
	meta *toolbridge.ToolMeta,
	allowedToolNames map[string]bool,
	cfg DeepSeekConfig,
	flags dsTransformFlags,
	isV4Pro bool,
	logger *log.Logger,
) ([]any, dsToolStats) {
	rawTools = dsUnwrapDefaultNamespaces(rawTools)
	out := make([]any, 0, len(rawTools)+2)
	var stats dsToolStats
	addedWebSearch := false
	addedReadURL := false
	addedToolSearch := false
	taken := reservedFunctionNames(rawTools)
	seenFuncNames := make(map[string]bool)

	registerSafeName := func(origName string) string {
		if toolbridge.IsValidFunctionName(origName) && !seenFuncNames[origName] {
			return origName
		}
		if existing, ok := meta.SanitizedByOrig[origName]; ok && !seenFuncNames[existing] {
			return existing
		}
		safe := toolbridge.MakeSafeFunctionName(origName, taken)
		if safe != origName {
			meta.RenamedFuncs[safe] = origName
			meta.SanitizedByOrig[origName] = safe
		}
		return safe
	}

	addFunction := func(fn map[string]any) {
		name, _ := fn["name"].(string)
		if name == "" || seenFuncNames[name] {
			return
		}
		seenFuncNames[name] = true
		taken[name] = true
		if allowedToolNames != nil {
			allowedToolNames[name] = true
		}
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
			flatTool := dsFlattenNestedTool(tool, "function")
			origName, _ := flatTool["name"].(string)
			if origName == "" {
				if logger != nil {
					logger.Printf("deepseek_responses: dropping unnamed function tool (keys=%s)", dsSummarizeTopKeys(tool))
				}
				continue
			}
			safeName := registerSafeName(origName)
			toolForNorm := flatTool
			if safeName != origName {
				toolForNorm = dsCloneMap(flatTool)
				toolForNorm["name"] = safeName
			}
			fn, strict := dsNormalizeFunctionTool(toolForNorm, flags)
			if strict {
				stats.hasStrictTools = true
			}
			addFunction(fn)

		case "custom":
			flatTool := dsFlattenNestedTool(tool, "custom")
			origName, _ := flatTool["name"].(string)
			if origName == "" {
				if logger != nil {
					logger.Printf("deepseek_responses: dropping unnamed custom tool (keys=%s)", dsSummarizeTopKeys(tool))
				}
				continue
			}
			if origName == "apply_patch" && !flags.wrapApplyPatch {
				delete(meta.WrappedCustomTools, "apply_patch")
				meta.NativeCustomTools["apply_patch"] = true
				if allowedToolNames != nil {
					allowedToolNames["apply_patch"] = true
				}
				ct := map[string]any{
					"type": "custom",
					"name": "apply_patch",
				}
				if !flags.stripCustomDesc {
					if desc, _ := flatTool["description"].(string); desc != "" {
						ct["description"] = desc
					}
				}
				out = append(out, ct)
				stats.hasNativeCustom = true
			} else {
				safeName := registerSafeName(origName)
				delete(meta.NativeCustomTools, safeName)
				meta.WrappedCustomTools[safeName] = true
				addFunction(dsBuildWrappedCustomFunc(safeName, flatTool, flags))
			}

		case "apply_patch":
			meta.BuiltinApplyPatch = bridgeAlias(toolbridge.BuiltinApplyPatchFuncName, taken)
			desc, params := toolbridge.BuiltinApplyPatchDefinition()
			if flags.stripStrict {
				delete(params, "additionalProperties")
			}
			addFunction(map[string]any{
				"type":        "function",
				"name":        meta.BuiltinApplyPatch,
				"description": desc,
				"parameters":  params,
			})

		case "local_shell":
			meta.LocalShellFunc = bridgeAlias(toolbridge.LocalShellFuncName, taken)
			desc, params := toolbridge.LocalShellDefinition()
			if flags.stripStrict {
				delete(params, "additionalProperties")
			}
			addFunction(map[string]any{
				"type":        "function",
				"name":        meta.LocalShellFunc,
				"description": desc,
				"parameters":  params,
			})

		case "shell":
			meta.ShellFunc = bridgeAlias(toolbridge.ShellFuncName, taken)
			desc, params := toolbridge.ShellDefinition()
			if flags.stripStrict {
				delete(params, "additionalProperties")
			}
			addFunction(map[string]any{
				"type":        "function",
				"name":        meta.ShellFunc,
				"description": desc,
				"parameters":  params,
			})

		case "namespace":
			rawNS, _ := tool["name"].(string)
			nsName := toolbridge.NormalizeToolNamespace(rawNS)
			nsDesc, _ := tool["description"].(string)
			innerTools, _ := tool["tools"].([]any)
			for _, sub := range innerTools {
				subTool, ok := sub.(map[string]any)
				if !ok || subTool == nil {
					continue
				}
				subType, _ := subTool["type"].(string)
				if subType == "custom" {
					subTool = dsFlattenNestedTool(subTool, "custom")
				} else {
					subTool = dsFlattenNestedTool(subTool, "function")
				}
				subName, _ := subTool["name"].(string)
				if subName == "" {
					continue
				}
				flatName := toolbridge.MakeFlatNamespaceName(nsName, subName, taken)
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
						stats.hasStrictTools = true
					}
					addFunction(fn)
				}
			}

		case "web_search", "web_search_preview", "web_search_preview_2025_03_11", "deepseek_web_search":
			if flags.disableWebSearch {
				continue
			}
			stats.hasWebSearch = true
			if !addedWebSearch {
				addedWebSearch = true
				useDeepSeekWS := (cfg.MapWebSearch && !isV4Pro) || tType == "deepseek_web_search"
				if flags.fallbackPlainWebSearch {
					useDeepSeekWS = false
				}
				if useDeepSeekWS {
					out = append(out, map[string]any{"type": "deepseek_web_search"})
					stats.hasDeepSeekWebSearch = true
					if cfg.EnableReadURL && !flags.disableReadURL && !addedReadURL {
						addedReadURL = true
						stats.hasReadURL = true
						out = append(out, map[string]any{"type": "deepseek_read_url"})
					}
				} else {
					out = append(out, map[string]any{"type": "web_search"})
				}
			}

		case "deepseek_read_url":
			if flags.disableWebSearch || flags.disableReadURL {
				continue
			}
			if !addedReadURL {
				addedReadURL = true
				stats.hasReadURL = true
				out = append(out, map[string]any{"type": "deepseek_read_url"})
			}

		case "tool_search":
			execMode, _ := tool["execution"].(string)
			if !strings.EqualFold(strings.TrimSpace(execMode), "client") {
				continue
			}
			if flags.disableToolSearch {
				if _, hasParams := tool["parameters"].(map[string]any); hasParams && !addedToolSearch {
					addedToolSearch = true
					fnName := bridgeAlias("tool_search", taken)
					meta.ToolSearchFunc = fnName
					desc, params := toolbridge.ToolSearchDefinition(tool)
					if flags.stripStrict {
						delete(params, "additionalProperties")
					}
					addFunction(map[string]any{
						"type":        "function",
						"name":        fnName,
						"description": desc,
						"parameters":  params,
					})
				}
				continue
			}
			if !addedToolSearch {
				addedToolSearch = true
				stats.hasToolSearch = true
				meta.NativeToolSearch = true
				if allowedToolNames != nil {
					allowedToolNames["tool_search"] = true
				}
				ts := map[string]any{
					"type":      "tool_search",
					"execution": "client",
				}
				if desc, _ := tool["description"].(string); desc != "" {
					ts["description"] = desc
				}
				if params, ok := tool["parameters"].(map[string]any); ok && len(params) > 0 {
					ts["parameters"] = dsCloneMap(params)
				}
				if !flags.stripStrict {
					if strict, ok := tool["strict"].(bool); ok {
						ts["strict"] = strict
					}
				}
				out = append(out, ts)
			}

		default:
			if logger != nil {
				logger.Printf("deepseek_responses: dropping unsupported tool type %s", logField(tType))
			}
		}
	}

	return out, stats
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
		cloned := dsCloneMap(params)
		if cloned["type"] == "object" && cloned["properties"] == nil {
			cloned["properties"] = map[string]any{}
		}
		fn["parameters"] = cloned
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
	params := toolbridge.WrappedCustomParameters()
	if flags.stripStrict {
		delete(params, "additionalProperties")
	}
	fn := map[string]any{
		"type":        "function",
		"name":        name,
		"description": toolbridge.WrappedCustomDescription(name, tool),
		"parameters":  params,
	}
	if !flags.disableToolSearch {
		if dl, ok := tool["defer_loading"].(bool); ok && dl {
			fn["defer_loading"] = true
		}
	}
	return fn
}

// DeepSeek does not implement allowed_tools. Restrict the actual definitions
// and the DSML parser together, leaving the session's declarations intact.
func dsTransformToolChoice(req map[string]any, meta *toolbridge.ToolMeta, allowed map[string]bool, searchDefinitions map[toolSelector]map[string]any) (bool, error) {
	raw := req["tool_choice"]
	if raw == nil {
		return false, nil
	}
	tools, _ := req["tools"].([]any)
	if s, ok := raw.(string); ok {
		if s != "none" && s != "auto" && s != "required" {
			return false, fmt.Errorf("unsupported tool_choice %q", s)
		}
		if len(tools) == 0 {
			if s == "required" {
				return false, errors.New("tool_choice requires a supported tool")
			}
			delete(req, "tool_choice")
		}
		return s == "none", nil
	}
	choice, ok := object(raw)
	if !ok {
		return false, errors.New("tool_choice must be a string or an object")
	}
	if choice["type"] == "allowed_tools" {
		return false, dsRestrictTools(req, choice, meta, allowed)
	}

	// Native search results live in input. A forced choice must use the
	// actual wire type and name even for a tool found only there.
	want := clientSelector(choice)
	t := searchDefinitions[want]
	if t == nil {
		for _, rawTool := range tools {
			def, _ := object(rawTool)
			if upstreamSelector(def, meta) == want {
				t = def
				break
			}
		}
	}
	if t == nil {
		return false, fmt.Errorf("tool_choice names undefined or unsupported %s %q", want.kind, want.name)
	}
	clear(allowed)
	switch t["type"] {
	case "function", "custom":
		name := toolName(t)
		allowed[name] = true
		req["tool_choice"] = map[string]any{"type": t["type"], "name": name}
	case "tool_search":
		allowed["tool_search"] = true
		req["tool_choice"] = map[string]any{"type": "tool_search"}
	default:
		// Hosted search tools don't support a named choice.
		req["tools"] = []any{t}
		req["tool_choice"] = "required"
	}
	return false, nil
}

// The native Responses and Chat endpoints both need an explicit subset.
func dsRestrictTools(req, choice map[string]any, meta *toolbridge.ToolMeta, allowed map[string]bool) error {
	tools, _ := req["tools"].([]any)
	mode, selected, err := resolveAllowedTools(choice, tools, meta)
	if err != nil {
		return err
	}
	req["tools"] = dsAnySliceFromMaps(selected)
	req["tool_choice"] = mode
	clear(allowed)
	for _, t := range selected {
		if name := toolName(t); name != "" {
			allowed[name] = true
		}
	}
	return nil
}

func dsCombineInput(raw any, prevSnap *toolbridge.SessionSnapshot) []map[string]any {
	incoming := dsExtractInputItems(raw)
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

	return combined
}

// Keep search history in client form between turns. Native search and its
// function fallback can alternate after web_search, a model change or a retry.
func dsWireInputs(items []map[string]any, meta *toolbridge.ToolMeta, defs map[toolSelector]map[string]any) []any {
	out := make([]any, 0, len(items))
	for _, item := range items {
		switch item["type"] {
		case "tool_search_call":
			if meta.ToolSearchFunc != "" {
				fc := map[string]any{
					"type": "function_call", "name": meta.ToolSearchFunc, "call_id": item["call_id"],
					"arguments": cmp.Or(dsStringifyAny(item["arguments"]), "{}"),
				}
				copyFields(item, fc, "id")
				out = append(out, fc)
			} else if meta.NativeToolSearch {
				out = append(out, item)
			}
		case "tool_search_output":
			tools, _ := item["tools"].([]any)
			if meta.ToolSearchFunc != "" {
				out = append(out, map[string]any{
					"type": "function_call_output", "call_id": item["call_id"], "output": dsStringifyAny(tools),
				})
			} else if meta.NativeToolSearch {
				normalized := make([]any, 0, len(tools))
				for _, key := range definitionSelectors(tools) {
					if def := defs[key]; def != nil {
						normalized = append(normalized, def)
					}
				}
				search := maps.Clone(item)
				search["tools"] = normalized
				out = append(out, search)
			}
		default:
			out = append(out, item)
		}
	}
	return out
}

// Rebind a previous upstream alias by client identity. Historical calls may
// need replay even when the current namespace no longer declares the tool.
func dsRebindHistoryCall(item map[string]any, previous, current *toolbridge.ToolMeta) map[string]any {
	name := stringValue(item["name"])
	kind, orig, ns := previous.ClassifyFunctionCall(name)
	var newName string
	switch kind {
	case toolbridge.CallKindToolSearch:
		return toolbridge.BuildToolSearchCallItem(stringValue(item["id"]), stringValue(item["call_id"]), dsStringifyAny(item["arguments"]), stringValue(item["status"]))
	case toolbridge.CallKindBuiltinApplyPatch:
		newName = current.BuiltinApplyPatch
	case toolbridge.CallKindShell:
		newName = current.ShellFunc
	case toolbridge.CallKindLocalShell:
		newName = current.LocalShellFunc
	case toolbridge.CallKindNamespaceFunc, toolbridge.CallKindWrappedCustom:
		if ns != "" {
			newName = current.FlatByNamespaceKey[toolbridge.NSKey(ns, orig)]
		} else {
			newName = cmp.Or(current.SanitizedByOrig[orig], orig)
		}
	}
	if newName != "" && newName != name {
		item = maps.Clone(item)
		item["name"] = newName
	}
	return item
}

func dsTransformInput(
	req map[string]any,
	combined []map[string]any,
	prevSnap *toolbridge.SessionSnapshot,
	sessStore *toolbridge.SessionStore,
	meta *toolbridge.ToolMeta,
	flags dsTransformFlags,
	isV4Pro bool,
	hasNativeApplyPatch bool,
) ([]map[string]any, bool) {
	out := make([]map[string]any, 0, len(combined))
	seenCallIDs := make(map[string]string)
	localCalls := make(localShellCalls)
	hasImages := false

	// Keep the previous snapshot intact for the reuse comparison. Most
	// normalizers build new maps. Copy only items edited in place.
	for idx, item := range combined {
		if item == nil {
			continue
		}
		if prevSnap != nil && idx < len(prevSnap.HistoryItems) && item["type"] == "function_call" {
			item = dsRebindHistoryCall(item, prevSnap.ToolMeta, meta)
		}
		iType, _ := item["type"].(string)
		if iType == "" {
			if _, hasRole := item["role"]; hasRole {
				iType = "message"
			}
		}

		switch iType {
		case "additional_tools", "configuration_update", "compaction_trigger", "context_compaction", "compaction", "compaction_summary", "image_generation_call":
			// Handled upstream (e.g. additional_tools merged into effective tools) or
			// Codex/OpenAI internal lifecycle markers with no DeepSeek input item representation.
			continue

		case "agent_message":
			if agentMsg := dsConvertAgentMessageItem(item); agentMsg != nil {
				out = append(out, agentMsg)
			}

		case "message":
			if normMsg, msgHasImg := dsNormalizeMessageItem(item, isV4Pro, flags.stripImages); normMsg != nil {
				if msgHasImg {
					hasImages = true
				}
				out = append(out, normMsg)
			}

		case "reasoning":
			if normReason := dsNormalizeReasoningItem(item, sessStore); normReason != nil {
				out = append(out, normReason)
			}

		case "function_call":
			name, _ := item["name"].(string)
			rawNS, _ := item["namespace"].(string)
			ns := toolbridge.NormalizeToolNamespace(rawNS)
			if ns != "" && name != "" {
				if flat, ok := meta.FlatByNamespaceKey[toolbridge.NSKey(ns, name)]; ok {
					name = flat
				} else {
					name = toolbridge.SanitizeIdentifier(ns + "__" + name)
				}
			} else if safe, ok := meta.SanitizedByOrig[name]; ok && safe != "" {
				name = safe
			}
			argsStr, ok := item["arguments"].(string)
			if !ok {
				if item["arguments"] == nil {
					argsStr = "{}"
				} else if b, err := marshalJSONNoEscape(item["arguments"]); err == nil {
					argsStr = string(b)
				} else {
					argsStr = "{}"
				}
			}
			callID, _ := item["call_id"].(string)
			// Saved bridged local_shell calls are ordinary function calls here.
			localCalls.remember(item)
			if name == "apply_patch" && hasNativeApplyPatch && !flags.wrapApplyPatch && !meta.WrappedCustomTools["apply_patch"] {
				ct := map[string]any{
					"type":    "custom_tool_call",
					"call_id": callID,
					"name":    "apply_patch",
					"input":   meta.CustomInput(argsStr),
				}
				if id, _ := item["id"].(string); id != "" {
					ct["id"] = id
				}
				if callID != "" {
					seenCallIDs[callID] = "custom_tool_call"
				}
				out = append(out, ct)
				continue
			}
			fc := map[string]any{
				"type":      "function_call",
				"call_id":   callID,
				"name":      name,
				"arguments": argsStr,
			}
			if id, _ := item["id"].(string); id != "" {
				fc["id"] = id
			}
			if callID != "" {
				seenCallIDs[callID] = "function_call"
			}
			out = append(out, fc)

		case "function_call_output":
			callID, _ := item["call_id"].(string)
			if callID == "" || seenCallIDs[callID] == "" {
				out = append(out, dsOrphanOutputAsMessage(callID, item["output"]))
				continue
			}
			outType := "function_call_output"
			if seenCallIDs[callID] == "custom_tool_call" {
				outType = "custom_tool_call_output"
			}
			normOut, outHasImg := dsNormalizeToolOutputValue(item["output"], flags.stripImages)
			if outHasImg {
				hasImages = true
			}
			out = append(out, map[string]any{
				"type":    outType,
				"call_id": callID,
				"output":  normOut,
			})

		case "custom_tool_call":
			name, _ := item["name"].(string)
			rawNS, _ := item["namespace"].(string)
			ns := toolbridge.NormalizeToolNamespace(rawNS)
			callID, _ := item["call_id"].(string)
			rawIn := dsStringifyAny(item["input"])

			flatName := name
			if ns != "" && name != "" {
				if f, ok := meta.FlatByNamespaceKey[toolbridge.NSKey(ns, name)]; ok {
					flatName = f
				} else {
					flatName = toolbridge.SanitizeIdentifier(ns + "__" + name)
				}
			} else if safe, ok := meta.SanitizedByOrig[name]; ok && safe != "" {
				flatName = safe
			}

			shouldWrap := name != "apply_patch" || ns != "" || meta.WrappedCustomTools[flatName] || flags.wrapApplyPatch
			if shouldWrap {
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
			outType := "custom_tool_call_output"
			if callType == "function_call" {
				outType = "function_call_output"
			}
			normOut, outHasImg := dsNormalizeToolOutputValue(item["output"], flags.stripImages)
			if outHasImg {
				hasImages = true
			}
			out = append(out, map[string]any{
				"type":    outType,
				"call_id": callID,
				"output":  normOut,
			})

		case "apply_patch_call":
			callID, _ := item["call_id"].(string)
			argsBytes, _ := marshalJSONNoEscape(item["operation"])
			if len(argsBytes) == 0 || string(argsBytes) == "null" {
				argsBytes = []byte("{}")
			}
			fc := map[string]any{
				"type":      "function_call",
				"call_id":   callID,
				"name":      cmp.Or(meta.BuiltinApplyPatch, toolbridge.BuiltinApplyPatchFuncName),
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
			localCalls.remember(item)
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
				"name":      cmp.Or(meta.LocalShellFunc, toolbridge.LocalShellFuncName),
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
			callID := localCalls.outputID(item)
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
				"name":      cmp.Or(meta.ShellFunc, toolbridge.ShellFuncName),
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
			if !flags.disableWebSearch {
				item = maps.Clone(item)
				delete(item, "internal_chat_message_metadata_passthrough")
				delete(item, "encrypted_content")
				out = append(out, item)
			}

		case "tool_search_call", "tool_search_output":
			if stringValue(item["execution"]) == "server" {
				continue
			}
			callID := stringValue(item["call_id"])
			if iType == "tool_search_call" {
				seenCallIDs[callID] = iType
			} else if callID == "" || seenCallIDs[callID] != "tool_search_call" {
				if meta.ToolSearchFunc != "" {
					out = append(out, dsOrphanOutputAsMessage(callID, item["tools"]))
				}
				continue
			}
			item = maps.Clone(item)
			delete(item, "internal_chat_message_metadata_passthrough")
			delete(item, "encrypted_content")
			out = append(out, item)

		case "item_reference":
			if id, _ := item["id"].(string); id != "" && sessStore != nil {
				if cached, ok := sessStore.GetReasoning(id); ok {
					out = append(out, cached)
				}
			}
		}
	}

	paired := dsEnforceToolCallPairing(out)
	if dsRequestHasActiveThinking(req) {
		paired = dsEnsureThinkingReasoningItems(paired)
	}
	return paired, hasImages
}

// dsEnforceToolCallPairing enforces DeepSeek's strict Responses API invariant
// that every function_call/custom_tool_call batch is immediately followed by
// its matching output items before any subsequent message item, and that no
// call is left dangling without an output.
func dsEnforceToolCallPairing(items []map[string]any) []map[string]any {
	if len(items) == 0 {
		return items
	}

	// Index outputs by call_id so we can pair calls cleanly without altering
	// valid already-paired sequences.
	outputsByCallID := make(map[string][]int)
	for idx, it := range items {
		t, _ := it["type"].(string)
		if t == "function_call_output" || t == "custom_tool_call_output" || t == "tool_search_output" {
			if cid, _ := it["call_id"].(string); cid != "" {
				outputsByCallID[cid] = append(outputsByCallID[cid], idx)
			}
		}
	}

	consumed := make([]bool, len(items))
	res := make([]map[string]any, 0, len(items))

	for i := 0; i < len(items); i++ {
		if consumed[i] {
			continue
		}
		t, _ := items[i]["type"].(string)
		if t != "function_call" && t != "custom_tool_call" && t != "tool_search_call" {
			consumed[i] = true
			res = append(res, items[i])
			continue
		}

		// Collect contiguous batch of call items.
		type pendingCall struct {
			callID   string
			callType string
		}
		var batch []pendingCall
		for i < len(items) {
			if consumed[i] {
				i++
				continue
			}
			ct, _ := items[i]["type"].(string)
			if ct != "function_call" && ct != "custom_tool_call" && ct != "tool_search_call" {
				break
			}
			consumed[i] = true
			res = append(res, items[i])
			cid, _ := items[i]["call_id"].(string)
			batch = append(batch, pendingCall{callID: cid, callType: ct})
			i++
		}
		i-- // outer loop increments i

		// Emit already-immediately-following outputs for this batch in their
		// original relative order first, then pull any displaced later outputs,
		// and finally synthesize a fallback output for any dangling call.
		batchIDs := make(map[string]bool, len(batch))
		for _, bc := range batch {
			if bc.callID != "" {
				batchIDs[bc.callID] = true
			}
		}
		paired := make(map[string]bool, len(batch))

		// Preserve outputs that already immediately follow the call batch.
		j := i + 1
		for j < len(items) {
			if consumed[j] {
				j++
				continue
			}
			ot, _ := items[j]["type"].(string)
			if ot != "function_call_output" && ot != "custom_tool_call_output" && ot != "tool_search_output" {
				break
			}
			cid, _ := items[j]["call_id"].(string)
			if batchIDs[cid] && !paired[cid] {
				consumed[j] = true
				paired[cid] = true
				res = append(res, items[j])
			}
			j++
		}

		// Pull displaced outputs or synthesize missing ones in batch order.
		for _, bc := range batch {
			if bc.callID == "" || paired[bc.callID] {
				continue
			}
			foundIdx := -1
			for _, oidx := range outputsByCallID[bc.callID] {
				if !consumed[oidx] {
					foundIdx = oidx
					break
				}
			}
			if foundIdx >= 0 {
				consumed[foundIdx] = true
				paired[bc.callID] = true
				res = append(res, items[foundIdx])
			} else {
				if bc.callType == "tool_search_call" {
					res = append(res, map[string]any{
						"type": "tool_search_output", "call_id": bc.callID, "execution": "client", "status": "completed", "tools": []any{},
					})
					continue
				}
				outType := "function_call_output"
				if bc.callType == "custom_tool_call" {
					outType = "custom_tool_call_output"
				}
				paired[bc.callID] = true
				res = append(res, map[string]any{
					"type":    outType,
					"call_id": bc.callID,
					"output":  "[Tool execution returned no output or was interrupted]",
				})
			}
		}
	}

	return res
}

func dsNormalizeToolOutputValue(raw any, stripImages bool) (any, bool) {
	if raw == nil {
		return "", false
	}
	switch v := raw.(type) {
	case string:
		return v, false
	case []any:
		out := make([]any, 0, len(v))
		hasImages := false
		for _, el := range v {
			pm, ok := el.(map[string]any)
			if !ok || pm == nil {
				continue
			}
			pt, _ := pm["type"].(string)
			switch pt {
			case "input_image", "image_url", "image":
				if stripImages {
					out = append(out, map[string]any{"type": "input_text", "text": "[image omitted]"})
				} else {
					hasImages = true
					out = append(out, dsSanitizeImagePart(pm))
				}
			case "input_text", "text", "output_text":
				text, _ := pm["text"].(string)
				out = append(out, map[string]any{"type": "input_text", "text": text})
			default:
				out = append(out, dsCloneMap(pm))
			}
		}
		if len(out) == 0 {
			return "", false
		}
		return out, hasImages
	default:
		return dsStringifyAny(v), false
	}
}

func dsNormalizeMessageItem(item map[string]any, isV4Pro, stripImages bool) (map[string]any, bool) {
	role, _ := item["role"].(string)
	if role == "" {
		role = "user"
	}
	// DeepSeek treats role "developer" as "user" on deepseek-v4-pro; promote
	// to "system" so Codex developer instructions keep system precedence.
	if role == "developer" && isV4Pro {
		role = "system"
	}
	msg := map[string]any{"type": "message", "role": role}
	hasImages := false
	switch content := item["content"].(type) {
	case string:
		msg["content"] = content
	case []any:
		parts := make([]any, 0, len(content))
		hadImageOmitted := false
		for _, p := range content {
			pm, ok := p.(map[string]any)
			if !ok || pm == nil {
				continue
			}
			pt, _ := pm["type"].(string)
			if pt == "input_image" || pt == "image_url" || pt == "image" {
				if role == "assistant" || stripImages {
					hadImageOmitted = true
					if role != "assistant" {
						parts = append(parts, map[string]any{"type": "input_text", "text": "[image omitted]"})
					}
					continue
				}
				hasImages = true
				parts = append(parts, dsSanitizeImagePart(pm))
				continue
			}
			if pt == "input_text" || pt == "output_text" || pt == "text" {
				text, _ := pm["text"].(string)
				normType := "input_text"
				if role == "assistant" {
					normType = "output_text"
				}
				np := map[string]any{"type": normType, "text": text}
				if role == "assistant" {
					if anns, ok := pm["annotations"].([]any); ok && len(anns) > 0 {
						np["annotations"] = anns
					}
				}
				parts = append(parts, np)
				continue
			}
			parts = append(parts, dsCloneMap(pm))
		}
		if len(parts) == 0 {
			if hadImageOmitted {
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
	return msg, hasImages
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
	if sessStore != nil {
		if id != "" {
			if cached, ok := sessStore.GetReasoning(id); ok {
				return cached
			}
		}
		if enc, _ := item["encrypted_content"].(string); enc != "" {
			if cached, ok := sessStore.GetReasoning(strings.TrimPrefix(enc, dsReasoningTokenPrefix)); ok {
				return cached
			}
		}
	}
	if rawSummary, ok := item["summary"].([]any); ok && len(rawSummary) > 0 {
		parts := make([]any, 0, len(rawSummary))
		for _, p := range rawSummary {
			pm, ok := p.(map[string]any)
			if !ok {
				continue
			}
			pt, _ := pm["type"].(string)
			text, _ := pm["text"].(string)
			if text == "" {
				continue
			}
			if pt == "" || pt == "summary_text" || pt == "reasoning_text" || pt == "text" {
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
	return nil
}

func dsSanitizeImagePart(pm map[string]any) map[string]any {
	cp := dsCloneMap(pm)
	delete(cp, "internal_chat_message_metadata_passthrough")
	delete(cp, "encrypted_content")
	return cp
}

func dsConvertAgentMessageItem(item map[string]any) map[string]any {
	var texts []string
	switch c := item["content"].(type) {
	case string:
		if c != "" {
			texts = append(texts, c)
		}
	case []any:
		for _, el := range c {
			switch p := el.(type) {
			case string:
				if p != "" {
					texts = append(texts, p)
				}
			case map[string]any:
				if t, _ := p["text"].(string); t != "" {
					texts = append(texts, t)
				}
			}
		}
	}
	if len(texts) == 0 {
		if t, _ := item["text"].(string); t != "" {
			texts = append(texts, t)
		} else if t, _ := item["message"].(string); t != "" {
			texts = append(texts, t)
		}
	}
	body := strings.TrimSpace(strings.Join(texts, "\n"))
	if body == "" {
		return nil
	}
	sender := ""
	for _, k := range []string{"sender", "author", "from", "agent_name", "role"} {
		if v, _ := item[k].(string); v != "" && v != "user" && v != "assistant" && v != "developer" {
			sender = v
			break
		}
	}
	if sender != "" {
		body = fmt.Sprintf("[Agent message from %s]\n%s", sender, body)
	}
	return map[string]any{
		"type":    "message",
		"role":    "user",
		"content": body,
	}
}

func dsRequestHasActiveThinking(req map[string]any) bool {
	rm, ok := req["reasoning"].(map[string]any)
	if !ok || rm == nil {
		return false
	}
	eff, _ := rm["effort"].(string)
	eff = strings.ToLower(strings.TrimSpace(eff))
	return eff != "" && eff != "none"
}

// dsEnsureThinkingReasoningItems guarantees DeepSeek's thinking-mode invariant
// ("The reasoning_text in the thinking mode must be passed back to the API.")
// across multi-turn history even if an external client or cache eviction omitted
// a prior turn's reasoning item.
func dsEnsureThinkingReasoningItems(items []map[string]any) []map[string]any {
	if len(items) == 0 {
		return items
	}
	res := make([]map[string]any, 0, len(items)+2)
	sawReasoning := false
	inAssistantStep := false

	synthPlaceholder := func() map[string]any {
		return map[string]any{
			"type": "reasoning",
			"content": []any{
				map[string]any{"type": "reasoning_text", "text": "."},
			},
		}
	}

	for _, it := range items {
		t, _ := it["type"].(string)
		switch t {
		case "reasoning":
			sawReasoning = true
			inAssistantStep = true
			res = append(res, it)
		case "message":
			role, _ := it["role"].(string)
			if role == "assistant" {
				if !inAssistantStep && !sawReasoning {
					res = append(res, synthPlaceholder())
					sawReasoning = true
				}
				inAssistantStep = true
			} else {
				inAssistantStep = false
				sawReasoning = false
			}
			res = append(res, it)
		case "function_call", "custom_tool_call", "tool_search_call", "web_search_call":
			if !inAssistantStep && !sawReasoning {
				res = append(res, synthPlaceholder())
				sawReasoning = true
			}
			inAssistantStep = true
			res = append(res, it)
		case "function_call_output", "custom_tool_call_output", "tool_search_output":
			inAssistantStep = false
			sawReasoning = false
			res = append(res, it)
		default:
			res = append(res, it)
		}
	}
	return res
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
		switch t {
		case "function_call", "custom_tool_call", "apply_patch_call", "local_shell_call", "shell_call", "tool_search_call":
			return "call:" + callID
		case "function_call_output", "custom_tool_call_output", "apply_patch_call_output", "local_shell_call_output", "shell_call_output", "tool_search_output":
			return "call_output:" + callID
		default:
			return t + ":call:" + callID
		}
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

// dsFlattenNestedTool unwraps Chat-Completions-style nested tool payloads
// (`{"type":"function","function":{"name":...}}` or `{"type":"custom","custom":{"name":...}}`)
// into the flat Responses API tool shape when top-level "name" is absent.
func dsFlattenNestedTool(tool map[string]any, nestedKey string) map[string]any {
	if tool == nil {
		return nil
	}
	if name, _ := tool["name"].(string); name != "" {
		return tool
	}
	nested, ok := tool[nestedKey].(map[string]any)
	if !ok || len(nested) == 0 {
		return tool
	}
	flat := dsCloneMap(tool)
	for _, k := range []string{"name", "description", "parameters", "strict", "format", "defer_loading"} {
		if _, exists := flat[k]; !exists {
			if v, ok := nested[k]; ok {
				flat[k] = v
			}
		}
	}
	delete(flat, nestedKey)
	return flat
}

func dsSummarizeTools(raw any) (int, string) {
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return 0, "[]"
	}
	const maxListed = 16
	parts := make([]string, 0, min(len(arr), maxListed))
	for i, el := range arr {
		if i >= maxListed {
			parts = append(parts, fmt.Sprintf("+%d_more", len(arr)-maxListed))
			break
		}
		m, ok := el.(map[string]any)
		if !ok || m == nil {
			parts = append(parts, "non_object")
			continue
		}
		tType, _ := m["type"].(string)
		name, _ := m["name"].(string)
		nestedTag := ""
		if name == "" {
			if fn, ok := m["function"].(map[string]any); ok {
				if n, _ := fn["name"].(string); n != "" {
					name = n
					nestedTag = "nested_"
				}
			} else if cm, ok := m["custom"].(map[string]any); ok {
				if n, _ := cm["name"].(string); n != "" {
					name = n
					nestedTag = "nested_"
				}
			}
		}
		if tType == "namespace" {
			subCount := 0
			if subs, ok := m["tools"].([]any); ok {
				subCount = len(subs)
			}
			parts = append(parts, fmt.Sprintf("namespace:%s(%d)", name, subCount))
		} else if name != "" {
			parts = append(parts, fmt.Sprintf("%s%s:%s", nestedTag, tType, name))
		} else {
			parts = append(parts, tType)
		}
	}
	return len(arr), "[" + strings.Join(parts, ",") + "]"
}

func dsSummarizeToolChoice(raw any) string {
	if raw == nil {
		return "unset"
	}
	switch v := raw.(type) {
	case string:
		return v
	case map[string]any:
		t, _ := v["type"].(string)
		name, _ := v["name"].(string)
		if name == "" {
			if fn, ok := v["function"].(map[string]any); ok {
				name, _ = fn["name"].(string)
			} else if cm, ok := v["custom"].(map[string]any); ok {
				name, _ = cm["name"].(string)
			}
		}
		if mode, _ := v["mode"].(string); mode != "" {
			return fmt.Sprintf("%s(%s)", t, mode)
		}
		if name != "" {
			return fmt.Sprintf("%s:%s", t, name)
		}
		return t
	default:
		return "other"
	}
}

func dsSummarizeTopKeys(m map[string]any) string {
	if len(m) == 0 {
		return "[]"
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(keys) > 20 {
		keys = append(keys[:20], fmt.Sprintf("+%d_more", len(keys)-20))
	}
	return "[" + strings.Join(keys, ",") + "]"
}

func dsSummarizeAllowedTools(allowed map[string]bool) string {
	if len(allowed) == 0 {
		return "[]"
	}
	names := make([]string, 0, len(allowed))
	for name, ok := range allowed {
		if ok {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	if len(names) > 16 {
		names = append(names[:16], fmt.Sprintf("+%d_more", len(names)-16))
	}
	return "[" + strings.Join(names, ",") + "]"
}

func dsSummarizeOutputItems(items []map[string]any) string {
	if len(items) == 0 {
		return "[]"
	}
	parts := make([]string, 0, len(items))
	for _, it := range items {
		if it == nil {
			continue
		}
		t, _ := it["type"].(string)
		name, _ := it["name"].(string)
		if name != "" {
			parts = append(parts, t+":"+name)
		} else {
			parts = append(parts, t)
		}
	}
	return "[" + strings.Join(parts, ",") + "]"
}
