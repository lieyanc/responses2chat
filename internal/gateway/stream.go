package gateway

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/lieyan/responses2chat/internal/toolbridge"
)

type eventWriter struct {
	w        io.Writer
	flusher  http.Flusher
	sequence int64
}

func newEventWriter(w http.ResponseWriter) (*eventWriter, error) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		return nil, errors.New("response writer does not support streaming")
	}
	return &eventWriter{w: w, flusher: flusher}, nil
}

func (w *eventWriter) event(eventType string, data map[string]any) error {
	data["type"] = eventType
	data["sequence_number"] = w.sequence
	w.sequence++
	var payload bytes.Buffer
	encoder := json.NewEncoder(&payload)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(data); err != nil {
		return err
	}
	encoded := bytes.TrimSuffix(payload.Bytes(), []byte{'\n'})
	if _, err := fmt.Fprintf(w.w, "event: %s\ndata: %s\n\n", eventType, encoded); err != nil {
		return err
	}
	w.flusher.Flush()
	return nil
}

type streamPart struct {
	kind         string
	contentIndex int
	text         strings.Builder
	logprobs     []any
	annotations  []any
	added        bool
}

type streamMessage struct {
	id          string
	outputIndex int
	added       bool
	parts       map[string]*streamPart
	partOrder   []string
}

type streamTool struct {
	chatIndex          int
	id                 string
	callID             string
	name               string
	arguments          strings.Builder
	emittedBytes       int
	outputIndex        int
	added              bool
	modern             bool
	bridgeKind         toolbridge.CallKind
	origName           string
	namespace          string
	extractor          *toolbridge.JSONInputExtractor
	emittedCustomDelta bool
}

type streamReasoning struct {
	id          string
	outputIndex int
	added       bool
	text        strings.Builder
}

type streamState struct {
	meta         requestMeta
	writer       *eventWriter
	responseID   string
	created      int64
	model        string
	started      bool
	reasoning    *streamReasoning
	message      *streamMessage
	tools        map[int]*streamTool
	nextOutput   int
	finishReason string
	sawFinish    bool
	usage        any
	serviceTier  any
	failed       bool
}

func convertStream(w http.ResponseWriter, input io.Reader, meta requestMeta, maxStateBytes int64) error {
	events, err := newEventWriter(w)
	if err != nil {
		return err
	}
	state := &streamState{meta: meta, writer: events, tools: make(map[int]*streamTool)}
	var consumed int64
	maxEventBytes := minInt64(maxStateBytes, 16<<20)
	err = readSSE(input, maxEventBytes, func(event string, data string) error {
		if int64(len(data)) > maxStateBytes-consumed {
			return fmt.Errorf("upstream stream exceeds %d bytes", maxStateBytes)
		}
		consumed += int64(len(data))
		if data == "[DONE]" {
			return io.EOF
		}
		chunk, err := decodeJSONObject(strings.NewReader(data))
		if err != nil {
			if event != "" && event != "message" && event != "error" {
				return nil
			}
			return fmt.Errorf("invalid upstream SSE JSON: %w", err)
		}
		if event == "error" {
			if upstreamError, ok := object(chunk["error"]); ok {
				return state.fail(upstreamError)
			}
			return state.fail(chunk)
		}
		if event != "" && event != "message" {
			if _, compatible := chunk["choices"]; !compatible {
				return nil
			}
		}
		if upstreamError, ok := object(chunk["error"]); ok {
			return state.fail(upstreamError)
		}
		return state.consume(chunk)
	})
	if err != nil && !errors.Is(err, io.EOF) {
		if state.failed {
			return err
		}
		_ = state.fail(map[string]any{
			"message": err.Error(),
			"type":    "upstream_error",
			"code":    "stream_error",
			"param":   nil,
		})
		return err
	}
	if !state.started {
		return state.fail(map[string]any{
			"message": "upstream stream ended before producing a response",
			"type":    "upstream_error",
			"code":    "empty_stream",
			"param":   nil,
		})
	}
	if !state.sawFinish {
		return state.fail(map[string]any{
			"message": "upstream stream ended before finish_reason",
			"type":    "upstream_error",
			"code":    "truncated_stream",
			"param":   nil,
		})
	}
	return state.finish()
}

func (s *streamState) consume(chunk map[string]any) error {
	if !s.started {
		s.responseID = responseID(stringValue(chunk["id"]))
		s.created = int64Number(chunk["created"])
		if s.created == 0 {
			s.created = time.Now().Unix()
		}
		s.model = stringValue(chunk["model"])
		if s.model == "" {
			s.model = stringValue(s.meta.original["model"])
		}
		s.started = true
		response := responseEnvelope(s.meta, s.responseID, s.created, s.model, "in_progress", []any{}, nil)
		if err := s.writer.event("response.created", map[string]any{"response": response}); err != nil {
			return err
		}
		if err := s.writer.event("response.in_progress", map[string]any{"response": response}); err != nil {
			return err
		}
	}
	if model := stringValue(chunk["model"]); model != "" {
		s.model = model
	}
	if usage := convertUsage(chunk["usage"]); usage != nil {
		s.usage = usage
	}
	if tier, ok := chunk["service_tier"]; ok && tier != nil {
		s.serviceTier = tier
	}

	choices, _ := chunk["choices"].([]any)
	for _, rawChoice := range choices {
		choice, ok := object(rawChoice)
		if !ok {
			continue
		}
		if int64Number(choice["index"]) != 0 {
			continue
		}
		if finish, ok := choice["finish_reason"].(string); ok && finish != "" {
			s.finishReason = finish
			s.sawFinish = true
		}
		delta, _ := object(choice["delta"])
		if s.meta.reasoning {
			if reasoning := chatReasoningText(delta); reasoning != "" {
				if err := s.reasoningDelta(reasoning); err != nil {
					return err
				}
			}
		}
		if content, ok := delta["content"].(string); ok && content != "" {
			if err := s.textDelta("output_text", content, choice["logprobs"]); err != nil {
				return err
			}
		}
		if converted := annotations(delta["annotations"]); len(converted) > 0 {
			if err := s.annotationAdded(converted); err != nil {
				return err
			}
		}
		if refusal, ok := delta["refusal"].(string); ok && refusal != "" {
			if err := s.textDelta("refusal", refusal, nil); err != nil {
				return err
			}
		}
		// Older Chat-compatible upstreams can still emit the deprecated
		// delta.function_call shape. Responses has only the modern function-call
		// Item, so normalize it into tool index zero.
		if rawLegacy, exists := delta["function_call"]; exists && rawLegacy != nil {
			legacy, ok := object(rawLegacy)
			if !ok {
				return errors.New("upstream function_call delta must be an object")
			}
			tool := s.ensureTool(0)
			if tool.modern {
				return errors.New("upstream mixed legacy and modern function calls at index 0")
			}
			if tool.callID == "" {
				tool.callID = newID("call")
			}
			if rawName, exists := legacy["name"]; exists && rawName != nil {
				name, ok := rawName.(string)
				if !ok {
					return errors.New("upstream function_call delta name must be a string")
				}
				tool.name += name
			}
			if rawArguments, exists := legacy["arguments"]; exists && rawArguments != nil {
				arguments, ok := rawArguments.(string)
				if !ok {
					return errors.New("upstream function_call delta arguments must be a string")
				}
				tool.arguments.WriteString(arguments)
			}
			if err := s.emitToolPending(tool, false); err != nil {
				return err
			}
		}
		rawToolCalls, hasToolCalls := delta["tool_calls"]
		toolCalls, toolCallsOK := rawToolCalls.([]any)
		if hasToolCalls && rawToolCalls != nil && !toolCallsOK {
			return errors.New("upstream tool_calls delta must be an array")
		}
		for _, rawCall := range toolCalls {
			call, ok := object(rawCall)
			if !ok {
				return errors.New("upstream tool_calls delta item must be an object")
			}
			index := int(int64Number(call["index"]))
			tool := s.ensureTool(index)
			tool.modern = true
			// Serializers without omitempty emit null or "" for id and the
			// function fields on continuation chunks; treat those like absent
			// fields instead of failing the stream.
			if rawID, exists := call["id"]; exists && rawID != nil {
				id, ok := rawID.(string)
				if !ok {
					return errors.New("upstream tool call id must be a string")
				}
				if id != "" {
					if tool.callID != "" && tool.callID != id {
						return errors.New("upstream changed a tool call id mid-stream")
					}
					tool.callID = id
				}
			}
			rawFunction, hasFunction := call["function"]
			function, functionOK := object(rawFunction)
			if hasFunction && rawFunction != nil && !functionOK {
				return errors.New("upstream tool call function delta must be an object")
			}
			if rawName, exists := function["name"]; exists && rawName != nil {
				name, ok := rawName.(string)
				if !ok {
					return errors.New("upstream tool call name delta must be a string")
				}
				tool.name += name
			}
			if rawArguments, exists := function["arguments"]; exists && rawArguments != nil {
				arguments, ok := rawArguments.(string)
				if !ok {
					return errors.New("upstream tool call arguments delta must be a string")
				}
				tool.arguments.WriteString(arguments)
			}
			if err := s.emitToolPending(tool, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *streamState) reasoningDelta(delta string) error {
	if s.reasoning == nil {
		s.reasoning = &streamReasoning{
			id:          newID("rs"),
			outputIndex: s.nextOutput,
		}
		s.nextOutput++
	}
	if !s.reasoning.added {
		s.reasoning.added = true
		if err := s.writer.event("response.output_item.added", map[string]any{
			"output_index": s.reasoning.outputIndex,
			"item": map[string]any{
				"id":      s.reasoning.id,
				"type":    "reasoning",
				"status":  "in_progress",
				"summary": []any{},
			},
		}); err != nil {
			return err
		}
		if err := s.writer.event("response.reasoning_summary_part.added", map[string]any{
			"item_id":       s.reasoning.id,
			"output_index":  s.reasoning.outputIndex,
			"summary_index": 0,
			"part":          map[string]any{"type": "summary_text", "text": ""},
		}); err != nil {
			return err
		}
	}
	s.reasoning.text.WriteString(delta)
	return s.writer.event("response.reasoning_summary_text.delta", map[string]any{
		"item_id":       s.reasoning.id,
		"output_index":  s.reasoning.outputIndex,
		"summary_index": 0,
		"delta":         delta,
	})
}

func (s *streamState) ensureMessage() (*streamMessage, error) {
	if s.message == nil {
		s.message = &streamMessage{
			id:          newID("msg"),
			outputIndex: s.nextOutput,
			parts:       make(map[string]*streamPart),
		}
		s.nextOutput++
	}
	if !s.message.added {
		s.message.added = true
		if err := s.writer.event("response.output_item.added", map[string]any{
			"output_index": s.message.outputIndex,
			"item": map[string]any{
				"id":      s.message.id,
				"type":    "message",
				"status":  "in_progress",
				"role":    "assistant",
				"content": []any{},
			},
		}); err != nil {
			return nil, err
		}
	}
	return s.message, nil
}

func (s *streamState) ensurePart(kind string) (*streamMessage, *streamPart, error) {
	message, err := s.ensureMessage()
	if err != nil {
		return nil, nil, err
	}
	part := message.parts[kind]
	if part == nil {
		part = &streamPart{
			kind:         kind,
			contentIndex: len(message.partOrder),
			logprobs:     []any{},
			annotations:  []any{},
		}
		message.parts[kind] = part
		message.partOrder = append(message.partOrder, kind)
	}
	if !part.added {
		part.added = true
		var payload map[string]any
		if kind == "output_text" {
			payload = map[string]any{"type": "output_text", "text": "", "annotations": []any{}}
		} else {
			payload = map[string]any{"type": "refusal", "refusal": ""}
		}
		if err := s.writer.event("response.content_part.added", map[string]any{
			"item_id":       message.id,
			"output_index":  message.outputIndex,
			"content_index": part.contentIndex,
			"part":          payload,
		}); err != nil {
			return nil, nil, err
		}
	}
	return message, part, nil
}

func (s *streamState) textDelta(kind, delta string, logprobs any) error {
	message, part, err := s.ensurePart(kind)
	if err != nil {
		return err
	}
	part.text.WriteString(delta)
	eventType := "response.output_text.delta"
	payload := map[string]any{
		"item_id":       message.id,
		"output_index":  message.outputIndex,
		"content_index": part.contentIndex,
		"delta":         delta,
	}
	if kind == "refusal" {
		eventType = "response.refusal.delta"
	} else {
		converted := streamLogprobs(logprobs)
		if converted == nil {
			converted = []any{}
		}
		if values, ok := converted.([]any); ok {
			part.logprobs = append(part.logprobs, values...)
		}
		payload["logprobs"] = converted
	}
	return s.writer.event(eventType, payload)
}

func (s *streamState) annotationAdded(values []any) error {
	message, part, err := s.ensurePart("output_text")
	if err != nil {
		return err
	}
	for _, annotation := range values {
		index := len(part.annotations)
		part.annotations = append(part.annotations, annotation)
		if err := s.writer.event("response.output_text.annotation.added", map[string]any{
			"item_id":          message.id,
			"output_index":     message.outputIndex,
			"content_index":    part.contentIndex,
			"annotation_index": index,
			"annotation":       annotation,
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *streamState) ensureTool(index int) *streamTool {
	if tool := s.tools[index]; tool != nil {
		return tool
	}
	tool := &streamTool{
		chatIndex:   index,
		id:          newID("fc"),
		outputIndex: s.nextOutput,
	}
	s.nextOutput++
	s.tools[index] = tool
	return tool
}

func (s *streamState) emitToolPending(tool *streamTool, finishing bool) error {
	// Chat streams have no function-name delta event equivalent in Responses.
	// Wait until arguments begin (when the name is normally complete) or the
	// stream finishes so output_item.added cannot expose a partial name.
	if !tool.added && tool.name != "" && (tool.arguments.Len() > 0 || finishing) {
		if tool.callID == "" {
			if !finishing {
				return nil
			}
			tool.callID = newID("call")
		}
		if s.meta.toolMeta != nil && s.meta.toolMeta.HasBridges() {
			tool.bridgeKind, tool.origName, tool.namespace = s.meta.toolMeta.ClassifyFunctionCall(tool.name)
			if tool.bridgeKind == toolbridge.CallKindWrappedCustom && tool.extractor == nil {
				tool.extractor = &toolbridge.JSONInputExtractor{}
			}
		} else {
			tool.bridgeKind = toolbridge.CallKindNative
			tool.origName = tool.name
		}

		// Structured bridged calls (builtin apply_patch, local_shell, shell, tool_search)
		// need complete JSON arguments before emitting output_item.added.
		if !finishing && (tool.bridgeKind == toolbridge.CallKindBuiltinApplyPatch ||
			tool.bridgeKind == toolbridge.CallKindLocalShell ||
			tool.bridgeKind == toolbridge.CallKindShell ||
			tool.bridgeKind == toolbridge.CallKindToolSearch) {
			return nil
		}

		tool.added = true
		var addedItem map[string]any
		switch tool.bridgeKind {
		case toolbridge.CallKindWrappedCustom:
			addedItem = map[string]any{
				"id":      tool.id,
				"type":    "custom_tool_call",
				"status":  "in_progress",
				"call_id": tool.callID,
				"name":    tool.origName,
				"input":   "",
			}
			if tool.namespace != "" {
				addedItem["namespace"] = tool.namespace
			}
		case toolbridge.CallKindNamespaceFunc:
			addedItem = map[string]any{
				"id":        tool.id,
				"type":      "function_call",
				"status":    "in_progress",
				"call_id":   tool.callID,
				"name":      tool.origName,
				"namespace": tool.namespace,
				"arguments": "",
			}
		case toolbridge.CallKindBuiltinApplyPatch, toolbridge.CallKindLocalShell, toolbridge.CallKindShell, toolbridge.CallKindToolSearch:
			addedItem = tool.item(s.meta.toolMeta, "in_progress")
		default:
			addedItem = map[string]any{
				"id":        tool.id,
				"type":      "function_call",
				"status":    "in_progress",
				"call_id":   tool.callID,
				"name":      tool.name,
				"arguments": "",
			}
		}
		if err := s.writer.event("response.output_item.added", map[string]any{
			"output_index": tool.outputIndex,
			"item":         addedItem,
		}); err != nil {
			return err
		}
	}
	arguments := tool.arguments.String()
	if tool.added && tool.emittedBytes < len(arguments) {
		delta := arguments[tool.emittedBytes:]
		tool.emittedBytes = len(arguments)
		switch tool.bridgeKind {
		case toolbridge.CallKindWrappedCustom:
			if extracted := tool.extractor.Feed(delta); extracted != "" {
				tool.emittedCustomDelta = true
				ev := map[string]any{
					"item_id":      tool.id,
					"output_index": tool.outputIndex,
					"delta":        extracted,
				}
				if tool.callID != "" {
					ev["call_id"] = tool.callID
				}
				return s.writer.event("response.custom_tool_call_input.delta", ev)
			}
			return nil
		case toolbridge.CallKindBuiltinApplyPatch, toolbridge.CallKindLocalShell, toolbridge.CallKindShell, toolbridge.CallKindToolSearch:
			return nil
		default:
			return s.writer.event("response.function_call_arguments.delta", map[string]any{
				"item_id":      tool.id,
				"output_index": tool.outputIndex,
				"delta":        delta,
			})
		}
	}
	return nil
}

func (s *streamState) finish() error {
	status, incomplete, ok := responseStatus(s.finishReason)
	if !ok {
		return s.fail(map[string]any{
			"message": fmt.Sprintf("upstream stream has unsupported finish_reason %q", s.finishReason),
			"type":    "upstream_error",
			"code":    "invalid_finish_reason",
			"param":   nil,
		})
	}
	itemStatus := "completed"
	if status == "incomplete" {
		itemStatus = "incomplete"
	}
	if s.message == nil && len(s.tools) == 0 && s.finishReason != "tool_calls" {
		if err := s.textDelta("output_text", "", nil); err != nil {
			return err
		}
	}
	if s.reasoning != nil && s.reasoning.added {
		reasoningText := s.reasoning.text.String()
		if err := s.writer.event("response.reasoning_summary_text.done", map[string]any{
			"item_id":       s.reasoning.id,
			"output_index":  s.reasoning.outputIndex,
			"summary_index": 0,
			"text":          reasoningText,
		}); err != nil {
			return err
		}
		if err := s.writer.event("response.reasoning_summary_part.done", map[string]any{
			"item_id":       s.reasoning.id,
			"output_index":  s.reasoning.outputIndex,
			"summary_index": 0,
			"part":          map[string]any{"type": "summary_text", "text": reasoningText},
		}); err != nil {
			return err
		}
		if err := s.writer.event("response.output_item.done", map[string]any{
			"output_index": s.reasoning.outputIndex,
			"item":         reasoningItem(s.reasoning.id, reasoningText, itemStatus),
		}); err != nil {
			return err
		}
	}
	if s.message != nil {
		for _, kind := range s.message.partOrder {
			part := s.message.parts[kind]
			partText := part.text.String()
			eventType := "response.output_text.done"
			content := map[string]any{"type": "output_text", "text": partText, "annotations": part.annotations}
			payload := map[string]any{
				"item_id":       s.message.id,
				"output_index":  s.message.outputIndex,
				"content_index": part.contentIndex,
				"text":          partText,
			}
			if kind == "refusal" {
				eventType = "response.refusal.done"
				content = map[string]any{"type": "refusal", "refusal": partText}
				delete(payload, "text")
				payload["refusal"] = partText
			} else {
				payload["logprobs"] = part.logprobs
				content["logprobs"] = part.logprobs
			}
			if err := s.writer.event(eventType, payload); err != nil {
				return err
			}
			if err := s.writer.event("response.content_part.done", map[string]any{
				"item_id":       s.message.id,
				"output_index":  s.message.outputIndex,
				"content_index": part.contentIndex,
				"part":          content,
			}); err != nil {
				return err
			}
		}
		if err := s.writer.event("response.output_item.done", map[string]any{
			"output_index": s.message.outputIndex,
			"item":         s.messageItem(itemStatus),
		}); err != nil {
			return err
		}
	}
	tools := s.sortedTools()
	if (s.finishReason == "tool_calls" || s.finishReason == "function_call") && len(tools) == 0 {
		return s.fail(map[string]any{
			"message": "upstream stream finished for tool calls without producing one",
			"type":    "upstream_error",
			"code":    "invalid_tool_call",
			"param":   nil,
		})
	}
	for _, tool := range tools {
		if tool.name == "" || tool.callID == "" {
			return s.fail(map[string]any{
				"message": "upstream stream produced an incomplete function call",
				"type":    "upstream_error",
				"code":    "invalid_tool_call",
				"param":   nil,
			})
		}
	}
	for _, tool := range tools {
		if err := s.emitToolPending(tool, true); err != nil {
			return err
		}
		if !tool.added {
			continue
		}
		switch tool.bridgeKind {
		case toolbridge.CallKindWrappedCustom:
			rawInput := toolbridge.ExtractWrappedCustomInput(tool.arguments.String())
			if !tool.emittedCustomDelta && rawInput != "" {
				deltaEv := map[string]any{
					"item_id":      tool.id,
					"output_index": tool.outputIndex,
					"delta":        rawInput,
				}
				if tool.callID != "" {
					deltaEv["call_id"] = tool.callID
				}
				if err := s.writer.event("response.custom_tool_call_input.delta", deltaEv); err != nil {
					return err
				}
			}
			doneEv := map[string]any{
				"item_id":      tool.id,
				"output_index": tool.outputIndex,
				"input":        rawInput,
			}
			if tool.callID != "" {
				doneEv["call_id"] = tool.callID
			}
			if err := s.writer.event("response.custom_tool_call_input.done", doneEv); err != nil {
				return err
			}
		case toolbridge.CallKindBuiltinApplyPatch, toolbridge.CallKindLocalShell, toolbridge.CallKindShell, toolbridge.CallKindToolSearch:
			// Structured call items do not emit function_call_arguments.done.
		default:
			doneName := tool.name
			if tool.bridgeKind == toolbridge.CallKindNamespaceFunc && tool.origName != "" {
				doneName = tool.origName
			}
			if err := s.writer.event("response.function_call_arguments.done", map[string]any{
				"item_id":      tool.id,
				"output_index": tool.outputIndex,
				"arguments":    tool.arguments.String(),
				"name":         doneName,
			}); err != nil {
				return err
			}
		}
		if err := s.writer.event("response.output_item.done", map[string]any{
			"output_index": tool.outputIndex,
			"item":         tool.item(s.meta.toolMeta, itemStatus),
		}); err != nil {
			return err
		}
	}

	response := responseEnvelope(s.meta, s.responseID, s.created, s.model, status, s.finalOutput(itemStatus), s.usage)
	response["incomplete_details"] = incomplete
	if status == "completed" {
		response["completed_at"] = time.Now().Unix()
	}
	if s.serviceTier != nil {
		response["service_tier"] = s.serviceTier
	}
	eventType := "response.completed"
	if status == "incomplete" {
		eventType = "response.incomplete"
	}
	return s.writer.event(eventType, map[string]any{"response": response})
}

func (s *streamState) fail(upstream map[string]any) error {
	if s.failed {
		return errors.New(stringValue(upstream["message"]))
	}
	s.failed = true
	message := stringValue(upstream["message"])
	if message == "" {
		message = "upstream stream failed"
	}
	errorPayload := map[string]any{
		"code":    upstream["code"],
		"message": message,
		"param":   upstream["param"],
	}
	if err := s.writer.event("error", errorPayload); err != nil {
		return err
	}
	if !s.started {
		s.responseID = newID("resp")
		s.created = time.Now().Unix()
		s.model = stringValue(s.meta.original["model"])
		s.started = true
	}
	response := responseEnvelope(s.meta, s.responseID, s.created, s.model, "failed", s.finalOutput("incomplete"), s.usage)
	response["error"] = map[string]any{
		"code":    upstream["code"],
		"message": message,
	}
	if err := s.writer.event("response.failed", map[string]any{"response": response}); err != nil {
		return err
	}
	return errors.New(message)
}

func (s *streamState) messageItem(status string) map[string]any {
	content := make([]any, 0, len(s.message.partOrder))
	for _, kind := range s.message.partOrder {
		part := s.message.parts[kind]
		partText := part.text.String()
		if kind == "refusal" {
			content = append(content, map[string]any{"type": "refusal", "refusal": partText})
		} else {
			content = append(content, map[string]any{
				"type":        "output_text",
				"text":        partText,
				"annotations": part.annotations,
				"logprobs":    part.logprobs,
			})
		}
	}
	return map[string]any{
		"id":      s.message.id,
		"type":    "message",
		"status":  status,
		"role":    "assistant",
		"content": content,
	}
}

func (t *streamTool) item(toolMeta *toolbridge.ToolMeta, status string) map[string]any {
	if toolMeta != nil && toolMeta.HasBridges() {
		return toolMeta.RewriteFunctionCallItem(t.id, t.callID, t.name, t.arguments.String(), status)
	}
	return map[string]any{
		"id":        t.id,
		"type":      "function_call",
		"status":    status,
		"call_id":   t.callID,
		"name":      t.name,
		"arguments": t.arguments.String(),
	}
}

func (s *streamState) finalOutput(status string) []any {
	type indexed struct {
		index int
		item  any
	}
	items := make([]indexed, 0, 2+len(s.tools))
	if s.reasoning != nil && s.reasoning.added {
		items = append(items, indexed{s.reasoning.outputIndex, reasoningItem(s.reasoning.id, s.reasoning.text.String(), status)})
	}
	if s.message != nil {
		items = append(items, indexed{s.message.outputIndex, s.messageItem(status)})
	}
	for _, tool := range s.tools {
		if tool.added {
			items = append(items, indexed{tool.outputIndex, tool.item(s.meta.toolMeta, status)})
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].index < items[j].index })
	output := make([]any, 0, len(items))
	for _, item := range items {
		output = append(output, item.item)
	}
	return output
}

func (s *streamState) sortedTools() []*streamTool {
	tools := make([]*streamTool, 0, len(s.tools))
	for _, tool := range s.tools {
		tools = append(tools, tool)
	}
	sort.Slice(tools, func(i, j int) bool { return tools[i].outputIndex < tools[j].outputIndex })
	return tools
}

func streamLogprobs(value any) any {
	logprobs, ok := object(value)
	if !ok {
		return nil
	}
	return logprobs["content"]
}

func readSSE(input io.Reader, maxEventBytes int64, consume func(event, data string) error) error {
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 64<<10), int(maxEventBytes+(64<<10)))
	var event string
	var data bytes.Buffer
	flush := func() error {
		if data.Len() == 0 {
			event = ""
			return nil
		}
		value := strings.TrimSuffix(data.String(), "\n")
		data.Reset()
		currentEvent := event
		event = ""
		return consume(currentEvent, value)
	}
	for scanner.Scan() {
		line := strings.TrimSuffix(scanner.Text(), "\r")
		if line == "" {
			if err := flush(); err != nil {
				return err
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value, found := strings.Cut(line, ":")
		if found && strings.HasPrefix(value, " ") {
			value = value[1:]
		}
		switch field {
		case "event":
			event = value
		case "data":
			if int64(data.Len()+len(value)+1) > maxEventBytes {
				return fmt.Errorf("upstream SSE event exceeds %d bytes", maxEventBytes)
			}
			data.WriteString(value)
			data.WriteByte('\n')
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return flush()
}
