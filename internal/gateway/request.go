package gateway

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	"github.com/lieyan/responses2chat/internal/toolbridge"
)

type requestMeta struct {
	original          map[string]any
	appliedTools      []any
	appliedToolChoice any
	stream            bool
	reasoning         bool
	toolMeta          *toolbridge.ToolMeta
}

const maxModelNameBytes = 512

func convertRequest(body []byte, reasoningPassthrough bool) (map[string]any, requestMeta, error) {
	return convertRequestWithOptions(body, reasoningPassthrough, false)
}

func convertRequestWithOptions(body []byte, reasoningPassthrough, bridgeTools bool) (map[string]any, requestMeta, error) {
	src, err := decodeJSONObject(bytes.NewReader(body))
	if err != nil {
		return nil, requestMeta{}, fmt.Errorf("invalid JSON request: %w", err)
	}
	model, ok := src["model"].(string)
	if !ok || strings.TrimSpace(model) == "" {
		return nil, requestMeta{}, errors.New("model must be a non-empty string")
	}
	if len(model) > maxModelNameBytes {
		return nil, requestMeta{}, fmt.Errorf("model must not exceed %d bytes", maxModelNameBytes)
	}

	dst := make(map[string]any)
	meta := requestMeta{original: src, reasoning: reasoningPassthrough}
	copyFields(src, dst,
		"model", "parallel_tool_calls", "temperature", "top_p",
		"prompt_cache_key", "safety_identifier", "user", "service_tier", "metadata",
	)
	// Chat's store flag cannot implement Responses object retrieval or
	// previous_response_id chaining, especially because response IDs are rewritten.
	// Disable storage explicitly instead of advertising state the gateway cannot use.
	dst["store"] = false

	addLists, addItemCount := toolbridge.ExtractAdditionalToolLists(src["input"])
	var toolMeta *toolbridge.ToolMeta
	if bridgeTools || addItemCount > 0 || rawToolsHasDefaultFunctionsNamespace(src["tools"]) {
		toolMeta = toolbridge.NewToolMeta()
	}

	rawTools := src["tools"]
	if addItemCount > 0 {
		var topSlice []any
		if rawTools != nil {
			var ok bool
			topSlice, ok = rawTools.([]any)
			if !ok {
				return nil, requestMeta{}, errors.New("tools must be an array")
			}
		}
		allLists := make([][]any, 0, len(addLists)+1)
		allLists = append(allLists, addLists...)
		if len(topSlice) > 0 {
			allLists = append(allLists, topSlice)
		}
		merged := toolbridge.MergeResponsesToolLists(allLists...)
		if discLists := toolbridge.ExtractDiscoveredToolSearchLists(src["input"]); len(discLists) > 0 {
			merged = toolbridge.MergeDiscoveredToolLists(merged, discLists...)
		}
		rawTools = merged
	} else if toolMeta != nil {
		if topSlice, ok := rawTools.([]any); ok && len(topSlice) > 0 {
			if discLists := toolbridge.ExtractDiscoveredToolSearchLists(src["input"]); len(discLists) > 0 {
				rawTools = toolbridge.MergeDiscoveredToolLists(topSlice, discLists...)
			}
		}
	}

	tools, err := convertToolsWithBridge(rawTools, toolMeta)
	if err != nil {
		return nil, requestMeta{}, err
	}
	if len(tools.chat) > 0 {
		dst["tools"] = tools.chat
	}
	meta.appliedTools = tools.responses
	meta.toolMeta = toolMeta
	choice, choiceOK, err := convertToolChoiceWithBridge(src["tool_choice"], tools, toolMeta)
	if err != nil {
		return nil, requestMeta{}, err
	}
	if choiceOK {
		dst["tool_choice"] = choice.chat
		meta.appliedToolChoice = choice.responses
	}

	messages := make([]any, 0)
	if rawInstructions, exists := src["instructions"]; exists && rawInstructions != nil {
		instructions, ok := rawInstructions.(string)
		if !ok {
			return nil, requestMeta{}, errors.New("instructions must be a string or null")
		}
		messages = append(messages, map[string]any{
			"role":    "developer",
			"content": instructions,
		})
	}
	if input, ok := src["input"]; ok && input != nil {
		converted, err := convertInputWithBridge(input, reasoningPassthrough, toolMeta)
		if err != nil {
			return nil, requestMeta{}, err
		}
		messages = append(messages, converted...)
	}
	dst["messages"] = messages

	if value, ok := src["max_output_tokens"]; ok {
		dst["max_completion_tokens"] = value
	}
	if topLogprobs, ok := src["top_logprobs"]; ok {
		dst["top_logprobs"] = topLogprobs
		dst["logprobs"] = true
	}
	if rawReasoning, exists := src["reasoning"]; exists && rawReasoning != nil {
		reasoning, ok := object(rawReasoning)
		if !ok {
			return nil, requestMeta{}, errors.New("reasoning must be an object or null")
		}
		if effort, ok := reasoning["effort"]; ok && effort != nil {
			if _, ok := effort.(string); !ok {
				return nil, requestMeta{}, errors.New("reasoning.effort must be a string or null")
			}
			dst["reasoning_effort"] = effort
		}
	}
	if rawText, exists := src["text"]; exists && rawText != nil {
		text, ok := object(rawText)
		if !ok {
			return nil, requestMeta{}, errors.New("text must be an object or null")
		}
		if verbosity, ok := text["verbosity"]; ok && verbosity != nil {
			if _, ok := verbosity.(string); !ok {
				return nil, requestMeta{}, errors.New("text.verbosity must be a string or null")
			}
			dst["verbosity"] = verbosity
		}
		if rawFormat, exists := text["format"]; exists && rawFormat != nil {
			format, ok := object(rawFormat)
			if !ok {
				return nil, requestMeta{}, errors.New("text.format must be an object or null")
			}
			converted, convertedOK, err := convertTextFormat(format)
			if err != nil {
				return nil, requestMeta{}, err
			}
			if convertedOK {
				dst["response_format"] = converted
			}
		}
	}

	if rawStream, exists := src["stream"]; exists {
		stream, ok := rawStream.(bool)
		if !ok {
			return nil, requestMeta{}, errors.New("stream must be a boolean")
		}
		meta.stream = stream
		dst["stream"] = stream
		// Responses requires usage in its terminal event. Chat streams only send it
		// when explicitly requested.
		if stream {
			dst["stream_options"] = map[string]any{"include_usage": true}
		}
	}

	return dst, meta, nil
}

func copyFields(src, dst map[string]any, fields ...string) {
	for _, field := range fields {
		if value, ok := src[field]; ok && value != nil {
			dst[field] = value
		}
	}
}

func object(value any) (map[string]any, bool) {
	v, ok := value.(map[string]any)
	return v, ok
}

func convertInputWithBridge(input any, reasoningPassthrough bool, toolMeta *toolbridge.ToolMeta) ([]any, error) {
	switch value := input.(type) {
	case string:
		return []any{map[string]any{"role": "user", "content": value}}, nil
	case []any:
		return convertItemsWithBridge(value, reasoningPassthrough, toolMeta)
	default:
		return nil, errors.New("input must be a string or an array of input items")
	}
}

func convertItemsWithBridge(items []any, reasoningPassthrough bool, toolMeta *toolbridge.ToolMeta) ([]any, error) {
	messages := make([]any, 0, len(items))
	lastAssistant := -1
	pendingReasoning := ""

	attachReasoning := func(assistant map[string]any) {
		if pendingReasoning == "" {
			return
		}
		if assistant["reasoning_content"] == nil {
			assistant["reasoning_content"] = pendingReasoning
		}
		pendingReasoning = ""
	}

	for index, raw := range items {
		item, ok := object(raw)
		if !ok {
			return nil, fmt.Errorf("input[%d] must be an object", index)
		}
		path := fmt.Sprintf("input[%d]", index)
		itemType := ""
		if rawType, exists := item["type"]; exists {
			var typeOK bool
			itemType, typeOK = rawType.(string)
			if !typeOK || itemType == "" {
				return nil, fmt.Errorf("%s.type must be a non-empty string", path)
			}
		} else if _, hasRole := item["role"]; hasRole {
			itemType = "message"
		} else {
			return nil, fmt.Errorf("%s must contain type or role", path)
		}

		switch itemType {
		case "agent_message":
			if agentMsg := dsConvertAgentMessageItem(item); agentMsg != nil {
				messages = append(messages, map[string]any{
					"role":    "user",
					"content": agentMsg["content"],
				})
				lastAssistant = -1
				pendingReasoning = ""
			}
		case "message":
			message, ok, err := convertMessage(item, path)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			messages = append(messages, message)
			if message["role"] == "assistant" {
				lastAssistant = len(messages) - 1
				attachReasoning(message)
			} else {
				lastAssistant = -1
				pendingReasoning = ""
			}
		case "function_call":
			call, err := convertFunctionCallWithBridge(item, path, toolMeta)
			if err != nil {
				return nil, err
			}
			if lastAssistant < 0 {
				assistant := map[string]any{
					"role":       "assistant",
					"tool_calls": []any{call},
				}
				attachReasoning(assistant)
				messages = append(messages, assistant)
				lastAssistant = len(messages) - 1
			} else {
				assistant := messages[lastAssistant].(map[string]any)
				calls, _ := assistant["tool_calls"].([]any)
				assistant["tool_calls"] = append(calls, call)
				attachReasoning(assistant)
			}
		case "function_call_output":
			message, err := convertFunctionOutput(item, path)
			if err != nil {
				return nil, err
			}
			messages = append(messages, message)
			lastAssistant = -1
			pendingReasoning = ""
		case "custom_tool_call", "apply_patch_call", "local_shell_call", "shell_call", "tool_search_call":
			if toolMeta == nil {
				continue
			}
			call, err := convertBridgedCallToChat(item, itemType, path, toolMeta)
			if err != nil {
				return nil, err
			}
			if lastAssistant < 0 {
				assistant := map[string]any{
					"role":       "assistant",
					"tool_calls": []any{call},
				}
				attachReasoning(assistant)
				messages = append(messages, assistant)
				lastAssistant = len(messages) - 1
			} else {
				assistant := messages[lastAssistant].(map[string]any)
				calls, _ := assistant["tool_calls"].([]any)
				assistant["tool_calls"] = append(calls, call)
				attachReasoning(assistant)
			}
		case "custom_tool_call_output", "apply_patch_call_output", "local_shell_call_output", "shell_call_output", "tool_search_output":
			if toolMeta == nil {
				continue
			}
			message, err := convertBridgedOutputToChat(item, path)
			if err != nil {
				return nil, err
			}
			messages = append(messages, message)
			lastAssistant = -1
			pendingReasoning = ""
		case "reasoning":
			if !reasoningPassthrough {
				continue
			}
			// A reasoning Item precedes the assistant message or function call it
			// belongs to; hold its text and attach it to that assistant message as
			// the non-standard reasoning_content field understood by reasoning-model
			// Chat upstreams.
			if text := reasoningItemText(item); text != "" {
				if pendingReasoning != "" {
					pendingReasoning += "\n"
				}
				pendingReasoning += text
			}
		default:
			// Hosted/MCP/computer/shell/image-generation calls, item references,
			// approvals and any future Items have no faithful Chat Completions
			// message representation. They are intentionally dropped.
		}
	}
	return messages, nil
}

func reasoningItemText(item map[string]any) string {
	collect := func(value any, partType, field string) string {
		parts, _ := value.([]any)
		texts := make([]string, 0, len(parts))
		for _, raw := range parts {
			part, ok := object(raw)
			if !ok || part["type"] != partType {
				continue
			}
			if text, ok := part[field].(string); ok && text != "" {
				texts = append(texts, text)
			}
		}
		return strings.Join(texts, "\n")
	}
	if text := collect(item["content"], "reasoning_text", "text"); text != "" {
		return text
	}
	return collect(item["summary"], "summary_text", "text")
}

func convertMessage(item map[string]any, path string) (map[string]any, bool, error) {
	role, roleOK := item["role"].(string)
	if !roleOK || role == "" {
		return nil, false, fmt.Errorf("%s.role must be a supported non-empty string", path)
	}
	switch role {
	case "user", "assistant", "system", "developer":
	default:
		return nil, false, fmt.Errorf("%s.role %q is not supported", path, role)
	}

	content, ok, err := convertContent(item["content"], role, path+".content")
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	message := map[string]any{"role": role, "content": content}
	if rawName, exists := item["name"]; exists && rawName != nil {
		name, ok := rawName.(string)
		if !ok {
			return nil, false, fmt.Errorf("%s.name must be a string", path)
		}
		if name != "" {
			message["name"] = name
		}
	}
	return message, true, nil
}

func convertContent(value any, role, path string) (any, bool, error) {
	if text, ok := value.(string); ok {
		return text, true, nil
	}
	parts, ok := value.([]any)
	if !ok {
		return nil, false, fmt.Errorf("%s must be a string or an array", path)
	}

	converted := make([]any, 0, len(parts))
	for index, raw := range parts {
		part, ok := object(raw)
		if !ok {
			return nil, false, fmt.Errorf("%s[%d] must be an object", path, index)
		}
		partPath := fmt.Sprintf("%s[%d]", path, index)
		partType, ok := part["type"].(string)
		if !ok || partType == "" {
			return nil, false, fmt.Errorf("%s.type must be a non-empty string", partPath)
		}
		switch partType {
		case "input_text", "output_text", "text":
			text, ok := part["text"].(string)
			if !ok {
				return nil, false, fmt.Errorf("%s.text must be a string", partPath)
			}
			converted = append(converted, map[string]any{"type": "text", "text": text})
		case "refusal":
			if role == "assistant" {
				refusal, ok := part["refusal"].(string)
				if !ok {
					return nil, false, fmt.Errorf("%s.refusal must be a string", partPath)
				}
				converted = append(converted, map[string]any{"type": "refusal", "refusal": refusal})
			}
		case "input_image", "image_url":
			if role != "user" {
				continue
			}
			image, err := convertImagePart(part, partPath)
			if err != nil {
				return nil, false, err
			}
			if image != nil {
				converted = append(converted, image)
			}
		case "input_file", "file":
			if role != "user" {
				continue
			}
			file, err := convertFilePart(part, partPath)
			if err != nil {
				return nil, false, err
			}
			if file != nil {
				converted = append(converted, file)
			}
		}
	}
	if len(converted) == 0 {
		return nil, false, nil
	}
	return converted, true, nil
}

func convertImagePart(part map[string]any, path string) (map[string]any, error) {
	if rawURL, exists := part["image_url"]; exists && rawURL != nil {
		if nested, ok := object(rawURL); ok {
			url, ok := nested["url"].(string)
			if !ok || url == "" {
				return nil, fmt.Errorf("%s.image_url.url must be a non-empty string", path)
			}
			imageURL := map[string]any{"url": url}
			if rawDetail, exists := nested["detail"]; exists && rawDetail != nil {
				detail, ok := rawDetail.(string)
				if !ok {
					return nil, fmt.Errorf("%s.image_url.detail must be a string", path)
				}
				if detail != "" {
					imageURL["detail"] = detail
				}
			}
			return map[string]any{"type": "image_url", "image_url": imageURL}, nil
		}
		url, ok := rawURL.(string)
		if !ok || url == "" {
			return nil, fmt.Errorf("%s.image_url must be a non-empty string", path)
		}
		imageURL := map[string]any{"url": url}
		if rawDetail, exists := part["detail"]; exists && rawDetail != nil {
			detail, ok := rawDetail.(string)
			if !ok {
				return nil, fmt.Errorf("%s.detail must be a string", path)
			}
			if detail != "" {
				imageURL["detail"] = detail
			}
		}
		return map[string]any{"type": "image_url", "image_url": imageURL}, nil
	}
	if rawFileID, exists := part["file_id"]; exists {
		fileID, ok := rawFileID.(string)
		if !ok || fileID == "" {
			return nil, fmt.Errorf("%s.file_id must be a non-empty string", path)
		}
		// Chat Completions cannot address a Responses image by file_id.
		return nil, nil
	}
	return nil, fmt.Errorf("%s must contain image_url or file_id", path)
}

func convertFilePart(part map[string]any, path string) (map[string]any, error) {
	if rawFile, exists := part["file"]; exists && rawFile != nil {
		nested, ok := object(rawFile)
		if !ok {
			return nil, fmt.Errorf("%s.file must be an object", path)
		}
		part = nested
		path += ".file"
	}
	file := make(map[string]any)
	for _, field := range []string{"file_id", "file_data", "filename"} {
		raw, exists := part[field]
		if !exists {
			continue
		}
		value, ok := raw.(string)
		if !ok || value == "" {
			return nil, fmt.Errorf("%s.%s must be a non-empty string", path, field)
		}
		file[field] = value
	}
	if file["file_id"] == nil && file["file_data"] == nil {
		if rawURL, exists := part["file_url"]; exists {
			fileURL, ok := rawURL.(string)
			if !ok || fileURL == "" {
				return nil, fmt.Errorf("%s.file_url must be a non-empty string", path)
			}
			// file_url is valid in Responses, but Chat Completions has no equivalent.
			return nil, nil
		}
		return nil, fmt.Errorf("%s must contain file_id, file_data, or file_url", path)
	}
	return map[string]any{"type": "file", "file": file}, nil
}

func convertFunctionCallWithBridge(item map[string]any, path string, toolMeta *toolbridge.ToolMeta) (map[string]any, error) {
	name, ok := item["name"].(string)
	if !ok || name == "" {
		return nil, fmt.Errorf("%s.name must be a non-empty string", path)
	}
	if toolMeta != nil {
		rawNS, _ := item["namespace"].(string)
		if ns := toolbridge.NormalizeToolNamespace(rawNS); ns != "" {
			if flat, found := toolMeta.FlatByNamespaceKey[toolbridge.NSKey(ns, name)]; found {
				name = flat
			} else {
				name = toolbridge.SanitizeIdentifier(ns + "__" + name)
			}
		}
	}
	arguments, ok := item["arguments"].(string)
	if !ok {
		return nil, fmt.Errorf("%s.arguments must be a string", path)
	}
	callID := ""
	if rawCallID, exists := item["call_id"]; exists {
		var callIDOK bool
		callID, callIDOK = rawCallID.(string)
		if !callIDOK || callID == "" {
			return nil, fmt.Errorf("%s.call_id must be a non-empty string", path)
		}
	} else if rawID, exists := item["id"]; exists {
		var idOK bool
		callID, idOK = rawID.(string)
		if !idOK || callID == "" {
			return nil, fmt.Errorf("%s.id must be a non-empty string", path)
		}
	}
	if callID == "" {
		return nil, fmt.Errorf("%s.call_id must be a non-empty string", path)
	}
	return map[string]any{
		"id":   callID,
		"type": "function",
		"function": map[string]any{
			"name":      name,
			"arguments": arguments,
		},
	}, nil
}

func convertBridgedCallToChat(item map[string]any, itemType, path string, toolMeta *toolbridge.ToolMeta) (map[string]any, error) {
	callID, _ := item["call_id"].(string)
	if callID == "" {
		callID, _ = item["id"].(string)
	}
	if callID == "" {
		return nil, fmt.Errorf("%s.call_id must be a non-empty string", path)
	}
	var name string
	var args string
	switch itemType {
	case "custom_tool_call":
		origName, _ := item["name"].(string)
		if origName == "" {
			return nil, fmt.Errorf("%s.name must be a non-empty string", path)
		}
		name = origName
		rawNS, _ := item["namespace"].(string)
		if ns := toolbridge.NormalizeToolNamespace(rawNS); ns != "" {
			if flat, found := toolMeta.FlatByNamespaceKey[toolbridge.NSKey(ns, origName)]; found {
				name = flat
			} else {
				name = toolbridge.SanitizeIdentifier(ns + "__" + origName)
			}
		}
		toolMeta.WrappedCustomTools[name] = true
		b, _ := marshalJSONNoEscape(map[string]string{"input": dsStringifyAny(item["input"])})
		args = string(b)
	case "tool_search_call":
		name = toolMeta.ToolSearchFunc
		if name == "" {
			name = "tool_search"
			toolMeta.ToolSearchFunc = name
		}
		args = dsStringifyAny(item["arguments"])
		if strings.TrimSpace(args) == "" || args == "null" {
			args = "{}"
		}
	case "apply_patch_call":
		name = toolbridge.BuiltinApplyPatchFuncName
		toolMeta.BuiltinApplyPatch = name
		b, _ := marshalJSONNoEscape(item["operation"])
		if len(b) == 0 || string(b) == "null" {
			b = []byte("{}")
		}
		args = string(b)
	case "local_shell_call":
		name = toolbridge.LocalShellFuncName
		toolMeta.LocalShellFunc = name
		actionCopy := dsCloneMap(asMap(item["action"]))
		delete(actionCopy, "type")
		b, _ := marshalJSONNoEscape(actionCopy)
		if len(b) == 0 || string(b) == "null" {
			b = []byte("{}")
		}
		args = string(b)
	case "shell_call":
		name = toolbridge.ShellFuncName
		toolMeta.ShellFunc = name
		b, _ := marshalJSONNoEscape(item["action"])
		if len(b) == 0 || string(b) == "null" {
			b = []byte("{}")
		}
		args = string(b)
	}
	return map[string]any{
		"id":   callID,
		"type": "function",
		"function": map[string]any{
			"name":      name,
			"arguments": args,
		},
	}, nil
}

func convertBridgedOutputToChat(item map[string]any, path string) (map[string]any, error) {
	callID, _ := item["call_id"].(string)
	if callID == "" {
		return nil, fmt.Errorf("%s.call_id must be a non-empty string", path)
	}
	var content any = ""
	if output, exists := item["output"]; exists && output != nil {
		if converted, err := convertToolOutput(output, path+".output"); err == nil {
			content = converted
		} else {
			content = dsStringifyAny(output)
		}
	} else if toolsVal, hasTools := item["tools"]; hasTools && toolsVal != nil {
		content = dsStringifyAny(toolsVal)
	} else if status, _ := item["status"].(string); status != "" {
		content = "status: " + status
	}
	return map[string]any{
		"role":         "tool",
		"tool_call_id": callID,
		"content":      content,
	}, nil
}

func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func convertFunctionOutput(item map[string]any, path string) (map[string]any, error) {
	callID, _ := item["call_id"].(string)
	if callID == "" {
		return nil, fmt.Errorf("%s.call_id must be a non-empty string", path)
	}
	output, exists := item["output"]
	if !exists {
		return nil, fmt.Errorf("%s.output is required", path)
	}
	content, err := convertToolOutput(output, path+".output")
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"role":         "tool",
		"tool_call_id": callID,
		"content":      content,
	}, nil
}

func convertToolOutput(value any, path string) (any, error) {
	if text, ok := value.(string); ok {
		return text, nil
	}
	parts, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("%s must be a string or an array", path)
	}
	converted := make([]any, 0, len(parts))
	for index, raw := range parts {
		part, ok := object(raw)
		if !ok {
			return nil, fmt.Errorf("%s[%d] must be an object", path, index)
		}
		partType, ok := part["type"].(string)
		if !ok || partType == "" {
			return nil, fmt.Errorf("%s[%d].type must be a non-empty string", path, index)
		}
		switch partType {
		case "input_text", "output_text", "text":
			text, ok := part["text"].(string)
			if !ok {
				return nil, fmt.Errorf("%s[%d].text must be a string", path, index)
			}
			converted = append(converted, map[string]any{"type": "text", "text": text})
		case "input_image", "image_url":
			image, err := convertImagePart(part, fmt.Sprintf("%s[%d]", path, index))
			if err != nil {
				return nil, err
			}
			if image != nil {
				converted = append(converted, image)
			}
		}
	}
	if len(converted) == 0 {
		return "", nil
	}
	return converted, nil
}

type convertedTools struct {
	chat      []any
	responses []any
}

func rawToolsHasDefaultFunctionsNamespace(value any) bool {
	items, ok := value.([]any)
	if !ok {
		return false
	}
	for _, raw := range items {
		m, ok := object(raw)
		if !ok {
			continue
		}
		if m["type"] == "namespace" {
			ns, _ := m["name"].(string)
			if toolbridge.NormalizeToolNamespace(ns) == "" {
				return true
			}
		}
	}
	return false
}

func convertToolsWithBridge(value any, toolMeta *toolbridge.ToolMeta) (convertedTools, error) {
	if value == nil {
		return convertedTools{chat: []any{}, responses: []any{}}, nil
	}
	items, ok := value.([]any)
	if !ok {
		return convertedTools{}, errors.New("tools must be an array")
	}
	if toolMeta != nil {
		items = dsUnwrapDefaultNamespaces(items)
	}
	result := convertedTools{
		chat:      make([]any, 0, len(items)),
		responses: make([]any, 0, len(items)),
	}
	seenFuncNames := make(map[string]bool)
	addChatFunc := func(name, desc string, params map[string]any, strict any) {
		if name == "" || seenFuncNames[name] {
			return
		}
		seenFuncNames[name] = true
		def := map[string]any{"name": name}
		if desc != "" {
			def["description"] = desc
		}
		if params != nil {
			def["parameters"] = params
		}
		if strict != nil {
			def["strict"] = strict
		}
		result.chat = append(result.chat, map[string]any{
			"type":     "function",
			"function": def,
		})
	}

	for index, raw := range items {
		tool, ok := object(raw)
		if !ok {
			return convertedTools{}, fmt.Errorf("tools[%d] must be an object", index)
		}
		toolType, ok := tool["type"].(string)
		if !ok || toolType == "" {
			return convertedTools{}, fmt.Errorf("tools[%d].type must be a non-empty string", index)
		}
		switch toolType {
		case "function":
			name, ok := tool["name"].(string)
			if !ok || name == "" {
				return convertedTools{}, fmt.Errorf("tools[%d].name must be a non-empty string", index)
			}
			if description, exists := tool["description"]; exists && description != nil {
				if _, ok := description.(string); !ok {
					return convertedTools{}, fmt.Errorf("tools[%d].description must be a string", index)
				}
			}
			if parameters, exists := tool["parameters"]; exists && parameters != nil {
				if _, ok := object(parameters); !ok {
					return convertedTools{}, fmt.Errorf("tools[%d].parameters must be an object", index)
				}
			}
			if strict, exists := tool["strict"]; exists && strict != nil {
				if _, ok := strict.(bool); !ok {
					return convertedTools{}, fmt.Errorf("tools[%d].strict must be a boolean", index)
				}
			}
			seenFuncNames[name] = true
			definition := map[string]any{"name": name}
			copyFields(tool, definition, "description", "parameters", "strict")
			result.chat = append(result.chat, map[string]any{
				"type":     "function",
				"function": definition,
			})
			responseTool := map[string]any{"type": "function", "name": name}
			copyFields(tool, responseTool, "description", "parameters", "strict")
			result.responses = append(result.responses, responseTool)

		case "custom":
			if toolMeta == nil {
				continue
			}
			name, ok := tool["name"].(string)
			if !ok || name == "" {
				return convertedTools{}, fmt.Errorf("tools[%d].name must be a non-empty string", index)
			}
			toolMeta.WrappedCustomTools[name] = true
			addChatFunc(name, toolbridge.WrappedCustomDescription(name, tool), toolbridge.WrappedCustomParameters(), nil)
			result.responses = append(result.responses, dsCloneMap(tool))

		case "apply_patch":
			if toolMeta == nil {
				continue
			}
			toolMeta.BuiltinApplyPatch = toolbridge.BuiltinApplyPatchFuncName
			desc, params := toolbridge.BuiltinApplyPatchDefinition()
			addChatFunc(toolbridge.BuiltinApplyPatchFuncName, desc, params, nil)
			result.responses = append(result.responses, dsCloneMap(tool))

		case "local_shell":
			if toolMeta == nil {
				continue
			}
			toolMeta.LocalShellFunc = toolbridge.LocalShellFuncName
			desc, params := toolbridge.LocalShellDefinition()
			addChatFunc(toolbridge.LocalShellFuncName, desc, params, nil)
			result.responses = append(result.responses, dsCloneMap(tool))

		case "shell":
			if toolMeta == nil {
				continue
			}
			toolMeta.ShellFunc = toolbridge.ShellFuncName
			desc, params := toolbridge.ShellDefinition()
			addChatFunc(toolbridge.ShellFuncName, desc, params, nil)
			result.responses = append(result.responses, dsCloneMap(tool))

		case "namespace":
			if toolMeta == nil {
				continue
			}
			rawNS, _ := tool["name"].(string)
			nsName := toolbridge.NormalizeToolNamespace(rawNS)
			nsDesc, _ := tool["description"].(string)
			innerTools, _ := tool["tools"].([]any)
			for _, sub := range innerTools {
				subTool, ok := object(sub)
				if !ok {
					continue
				}
				subType, _ := subTool["type"].(string)
				subName, _ := subTool["name"].(string)
				if subName == "" {
					continue
				}
				flatName := toolbridge.MakeFlatNamespaceName(nsName, subName, seenFuncNames)
				isCustom := subType == "custom"
				toolMeta.NamespaceByFlat[flatName] = toolbridge.NamespaceTarget{
					Namespace: nsName,
					Name:      subName,
					IsCustom:  isCustom,
				}
				toolMeta.FlatByNamespaceKey[toolbridge.NSKey(nsName, subName)] = flatName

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
					toolMeta.WrappedCustomTools[flatName] = true
					addChatFunc(flatName, toolbridge.WrappedCustomDescription(flatName, subClone), toolbridge.WrappedCustomParameters(), nil)
				} else {
					params, _ := object(subClone["parameters"])
					desc, _ := subClone["description"].(string)
					addChatFunc(flatName, desc, params, subClone["strict"])
				}
			}
			result.responses = append(result.responses, dsCloneMap(tool))

		case "tool_search":
			if toolMeta == nil {
				continue
			}
			execMode, _ := tool["execution"].(string)
			if !strings.EqualFold(strings.TrimSpace(execMode), "client") {
				continue
			}
			if _, hasParams := tool["parameters"].(map[string]any); !hasParams {
				continue
			}
			fnName := "tool_search"
			if seenFuncNames[fnName] {
				fnName = toolbridge.ToolSearchFuncName
			}
			toolMeta.ToolSearchFunc = fnName
			desc, params := toolbridge.ToolSearchDefinition(tool)
			addChatFunc(fnName, desc, params, nil)
			result.responses = append(result.responses, dsCloneMap(tool))
		}
	}
	return result, nil
}

type convertedChoice struct {
	chat      any
	responses any
}

func convertToolChoiceWithBridge(value any, tools convertedTools, toolMeta *toolbridge.ToolMeta) (convertedChoice, bool, error) {
	if value == nil {
		return convertedChoice{}, false, nil
	}
	hasTools := len(tools.chat) > 0
	if mode, ok := value.(string); ok {
		switch mode {
		case "none":
			return convertedChoice{chat: mode, responses: mode}, true, nil
		case "auto", "required":
			if !hasTools {
				return convertedChoice{chat: "none", responses: "none"}, true, nil
			}
			return convertedChoice{chat: mode, responses: mode}, true, nil
		}
		return convertedChoice{}, false, fmt.Errorf("unsupported tool_choice %q", mode)
	}
	choice, ok := object(value)
	if !ok {
		return convertedChoice{}, false, errors.New("tool_choice must be a string or an object")
	}
	choiceType, ok := choice["type"].(string)
	if !ok || choiceType == "" {
		return convertedChoice{}, false, errors.New("tool_choice.type must be a non-empty string")
	}

	if toolMeta != nil {
		switch choiceType {
		case "custom":
			name, ok := choice["name"].(string)
			if !ok || name == "" {
				return convertedChoice{}, false, errors.New("tool_choice.name must be a non-empty string")
			}
			chatName := name
			rawNS, _ := choice["namespace"].(string)
			if ns := toolbridge.NormalizeToolNamespace(rawNS); ns != "" {
				if flat, found := toolMeta.FlatByNamespaceKey[toolbridge.NSKey(ns, name)]; found {
					chatName = flat
				}
			}
			if toolMeta.WrappedCustomTools[chatName] {
				respChoice := map[string]any{"type": "custom", "name": name}
				if ns := toolbridge.NormalizeToolNamespace(rawNS); ns != "" {
					respChoice["namespace"] = ns
				}
				return convertedChoice{
					chat:      map[string]any{"type": "function", "function": map[string]any{"name": chatName}},
					responses: respChoice,
				}, true, nil
			}
			return convertedChoice{}, false, nil
		case "tool_search":
			if toolMeta.ToolSearchFunc != "" {
				return convertedChoice{
					chat:      map[string]any{"type": "function", "function": map[string]any{"name": toolMeta.ToolSearchFunc}},
					responses: map[string]any{"type": "tool_search"},
				}, true, nil
			}
			return convertedChoice{}, false, nil
		case "apply_patch":
			if toolMeta.BuiltinApplyPatch != "" {
				return convertedChoice{
					chat:      map[string]any{"type": "function", "function": map[string]any{"name": toolMeta.BuiltinApplyPatch}},
					responses: map[string]any{"type": "apply_patch"},
				}, true, nil
			}
			return convertedChoice{}, false, nil
		case "local_shell":
			if toolMeta.LocalShellFunc != "" {
				return convertedChoice{
					chat:      map[string]any{"type": "function", "function": map[string]any{"name": toolMeta.LocalShellFunc}},
					responses: map[string]any{"type": "local_shell"},
				}, true, nil
			}
			return convertedChoice{}, false, nil
		case "shell":
			if toolMeta.ShellFunc != "" {
				return convertedChoice{
					chat:      map[string]any{"type": "function", "function": map[string]any{"name": toolMeta.ShellFunc}},
					responses: map[string]any{"type": "shell"},
				}, true, nil
			}
			return convertedChoice{}, false, nil
		}
	}

	if choiceType != "function" {
		return convertedChoice{}, false, nil
	}
	name, ok := choice["name"].(string)
	if !ok || name == "" {
		return convertedChoice{}, false, errors.New("tool_choice.name must be a non-empty string")
	}
	if !hasTools {
		return convertedChoice{}, false, errors.New("tool_choice requires a supported function tool")
	}
	chatName := name
	rawNS, _ := choice["namespace"].(string)
	ns := toolbridge.NormalizeToolNamespace(rawNS)
	if toolMeta != nil && ns != "" {
		if flat, found := toolMeta.FlatByNamespaceKey[toolbridge.NSKey(ns, name)]; found {
			chatName = flat
		}
	}
	found := false
	for _, raw := range tools.chat {
		tool, _ := object(raw)
		fn, _ := object(tool["function"])
		if fn["name"] == chatName {
			found = true
			break
		}
	}
	if !found {
		return convertedChoice{}, false, fmt.Errorf("tool_choice names undefined function %q", name)
	}
	respChoice := map[string]any{"type": "function", "name": name}
	if ns != "" {
		respChoice["namespace"] = ns
	}
	return convertedChoice{
		chat: map[string]any{
			"type":     "function",
			"function": map[string]any{"name": chatName},
		},
		responses: respChoice,
	}, true, nil
}

func convertTextFormat(format map[string]any) (map[string]any, bool, error) {
	formatType, ok := format["type"].(string)
	if !ok || formatType == "" {
		return nil, false, errors.New("text.format.type must be a non-empty string")
	}
	switch formatType {
	case "text":
		return nil, false, nil
	case "json_object":
		return map[string]any{"type": "json_object"}, true, nil
	case "json_schema":
		name, ok := format["name"].(string)
		if !ok || name == "" {
			return nil, false, errors.New("text.format.name must be a non-empty string for json_schema")
		}
		definition, ok := object(format["schema"])
		if !ok {
			return nil, false, errors.New("text.format.schema must be an object for json_schema")
		}
		schema := map[string]any{"name": name, "schema": definition}
		if description, exists := format["description"]; exists && description != nil {
			if _, ok := description.(string); !ok {
				return nil, false, errors.New("text.format.description must be a string or null")
			}
			schema["description"] = description
		}
		if strict, exists := format["strict"]; exists && strict != nil {
			if _, ok := strict.(bool); !ok {
				return nil, false, errors.New("text.format.strict must be a boolean or null")
			}
			schema["strict"] = strict
		}
		return map[string]any{"type": "json_schema", "json_schema": schema}, true, nil
	default:
		return nil, false, nil
	}
}
