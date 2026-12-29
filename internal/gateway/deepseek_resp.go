package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"

	"github.com/lieyan/responses2chat/internal/toolbridge"
)

const maxDSMLDiagTextBytes = 256 << 10

func (tr *dsTransformedRequest) relayTools() dsRelayTools {
	if tr == nil {
		return dsRelayTools{}
	}
	return dsRelayTools{allowed: tr.allowedToolNames, none: tr.toolChoiceNone, meta: tr.toolMeta}
}

func dsRecoveredRawItem(call toolbridge.DSMLCall, meta *toolbridge.ToolMeta) map[string]any {
	id := newID("fc")
	callID := newID("call")
	if meta != nil && meta.NativeToolSearch && call.Name == "tool_search" {
		return toolbridge.BuildToolSearchCallItem(id, callID, call.Arguments, "completed")
	}
	if meta != nil && meta.NativeCustomTools[call.Name] {
		rawInput := toolbridge.ExtractWrappedCustomInput(call.Arguments)
		if call.RawBody != "" && call.Arguments == "{}" {
			rawInput = call.RawBody
		}
		return map[string]any{
			"id":      id,
			"type":    "custom_tool_call",
			"call_id": callID,
			"name":    call.Name,
			"input":   rawInput,
			"status":  "completed",
		}
	}
	args := call.Arguments
	if meta != nil && meta.WrappedCustomTools[call.Name] && call.RawBody != "" && args == "{}" {
		if b, err := marshalJSONNoEscape(map[string]string{"input": call.RawBody}); err == nil {
			args = string(b)
		}
	}
	return map[string]any{
		"id":        id,
		"type":      "function_call",
		"call_id":   callID,
		"name":      call.Name,
		"arguments": args,
		"status":    "completed",
	}
}

// dsRecoverOutputList scans non-streaming response outputs for
// leaked DSML tool calls inside assistant message text, stripping the markup
// and appending recovered tool call items immediately after the message.
func dsRecoverOutputList(rawOutputs []map[string]any, tr *dsTransformedRequest) ([]map[string]any, []string) {
	if !tr.relayTools().recoverDSML() || len(rawOutputs) == 0 {
		return rawOutputs, nil
	}

	out := make([]map[string]any, 0, len(rawOutputs))
	var recoveredNames []string

	for _, item := range rawOutputs {
		if item == nil || item["type"] != "message" {
			out = append(out, item)
			continue
		}
		cp := dsCloneMap(item)
		var msgCalls []toolbridge.DSMLCall
		hasRemainingContent := false

		switch content := cp["content"].(type) {
		case string:
			clean, calls := toolbridge.ExtractDSML(content, tr.allowedToolNames, tr.toolMeta)
			if len(calls) > 0 {
				msgCalls = append(msgCalls, calls...)
				if clean != "" {
					cp["content"] = []any{map[string]any{"type": "output_text", "text": clean, "annotations": []any{}}}
					hasRemainingContent = true
				} else {
					cp["content"] = []any{}
				}
			} else {
				hasRemainingContent = true
			}
		case []any:
			newParts := make([]any, 0, len(content))
			for _, rawPart := range content {
				pm, ok := rawPart.(map[string]any)
				if !ok || pm == nil {
					newParts = append(newParts, rawPart)
					hasRemainingContent = true
					continue
				}
				pt, _ := pm["type"].(string)
				if pt == "output_text" || pt == "text" {
					text, _ := pm["text"].(string)
					clean, calls := toolbridge.ExtractDSML(text, tr.allowedToolNames, tr.toolMeta)
					if len(calls) > 0 {
						msgCalls = append(msgCalls, calls...)
						pm["text"] = clean
						anns, _ := pm["annotations"].([]any)
						if clean != "" || len(anns) > 0 {
							newParts = append(newParts, pm)
							hasRemainingContent = true
						}
						continue
					}
				}
				newParts = append(newParts, pm)
				hasRemainingContent = true
			}
			cp["content"] = newParts
		default:
			hasRemainingContent = true
		}

		if len(msgCalls) == 0 {
			out = append(out, item)
			continue
		}
		if hasRemainingContent {
			if cp["phase"] == "final_answer" {
				cp["phase"] = "commentary"
			}
			out = append(out, cp)
		}
		for _, call := range msgCalls {
			recoveredNames = append(recoveredNames, call.Name)
			out = append(out, dsRecoveredRawItem(call, tr.toolMeta))
		}
	}

	return out, recoveredNames
}

func transformDeepSeekNonStreamResponse(
	rawBody []byte,
	tr *dsTransformedRequest,
	cfg DeepSeekConfig,
	logger *log.Logger,
) ([]byte, error) {
	respObj, err := decodeJSONObject(bytes.NewReader(rawBody))
	if err != nil {
		return rawBody, nil
	}

	rawRespID, _ := respObj["id"].(string)
	rawOutputs := dsExtractOutputMaps(respObj["output"])
	var upstreamText strings.Builder
	for _, it := range rawOutputs {
		if !cfg.DisableDSML && it != nil && it["type"] == "message" {
			t := dsExtractMessageOutputText(it)
			if t != "" && upstreamText.Len() < maxDSMLDiagTextBytes {
				upstreamText.WriteString(t)
			}
		}
	}
	cleanRawOutputs := rawOutputs
	var recoveredNames []string
	if !cfg.DisableDSML {
		cleanRawOutputs, recoveredNames = dsRecoverOutputList(rawOutputs, tr)
		if len(recoveredNames) > 0 {
			respObj["output"] = dsAnySliceFromMaps(cleanRawOutputs)
		}
	}
	dsSaveTurnToStore(cfg.SessionStore, rawRespID, tr, cleanRawOutputs)

	dsRewriteResponseObject(respObj, tr, cfg)

	if logger != nil {
		emittedOutputs := dsExtractOutputMaps(respObj["output"])
		dsmlSeen := strings.Contains(upstreamText.String(), "DSML")
		logger.Printf("deepseek_responses_done: stream=false upstream_items=%s emitted_items=%s dsml_seen=%t dsml_recovered=%d",
			dsSummarizeOutputItems(rawOutputs), dsSummarizeOutputItems(emittedOutputs), dsmlSeen, len(recoveredNames))
		if dsmlSeen {
			tr.relayTools().logDSML(logger, "deepseek_responses_dsml", upstreamText.String(), recoveredNames)
		}
	}

	out, err := marshalJSONNoEscape(respObj)
	if err != nil {
		return rawBody, err
	}
	return out, nil
}

type dsStreamEmitter struct {
	w       http.ResponseWriter
	flusher http.Flusher
	nextSeq int64
}

func (e *dsStreamEmitter) emit(eventName string, payload map[string]any) error {
	if stringValue(payload["type"]) == "" {
		payload["type"] = eventName
	}
	payload["sequence_number"] = e.nextSeq
	e.nextSeq++
	return dsWriteJSONSSE(e.w, e.flusher, eventName, payload)
}

type dsActiveStreamItem struct {
	kind         toolbridge.CallKind
	upstreamName string
	argsDone     bool
	origName     string
	itemID       string
	callID       string
	upOutIdx     int
	hasUpOutIdx  bool
	downOutIdx   int
	extractor    *toolbridge.JSONInputExtractor
	emittedInput strings.Builder
	argsBuf      strings.Builder
}

func (t *dsActiveStreamItem) emitCustomDelta(e *dsStreamEmitter, delta string) error {
	if delta == "" {
		return nil
	}
	t.emittedInput.WriteString(delta)
	return e.emit("response.custom_tool_call_input.delta", map[string]any{
		"item_id": t.itemID, "call_id": t.callID, "output_index": t.downOutIdx, "delta": delta,
	})
}

func (t *dsActiveStreamItem) finishCustom(e *dsStreamEmitter, input string) error {
	// Full arguments may include a suffix missing from the streamed fragments.
	if suffix, ok := strings.CutPrefix(input, t.emittedInput.String()); ok {
		if err := t.emitCustomDelta(e, suffix); err != nil {
			return err
		}
	}
	return e.emit("response.custom_tool_call_input.done", map[string]any{
		"item_id": t.itemID, "call_id": t.callID, "output_index": t.downOutIdx, "input": input,
	})
}

func (t *dsActiveStreamItem) finishFunction(e *dsStreamEmitter, args string, event map[string]any) error {
	if suffix, ok := strings.CutPrefix(args, t.argsBuf.String()); ok && suffix != "" {
		if err := e.emit("response.function_call_arguments.delta", map[string]any{
			"item_id": t.itemID, "output_index": t.downOutIdx, "delta": suffix,
		}); err != nil {
			return err
		}
	}
	if event == nil {
		event = map[string]any{}
	}
	event["item_id"] = t.itemID
	event["output_index"] = t.downOutIdx
	event["arguments"] = args
	if t.origName != "" {
		event["name"] = t.origName
	}
	return e.emit("response.function_call_arguments.done", event)
}

func dsIntVal(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		return int(n), true
	case json.Number:
		i, err := n.Int64()
		if err != nil {
			return 0, false
		}
		return int(i), true
	default:
		return 0, false
	}
}

func streamRewriteDeepSeekResponses(
	w http.ResponseWriter,
	upstreamBody io.Reader,
	tr *dsTransformedRequest,
	cfg DeepSeekConfig,
	maxEventBytes int64,
	logger *log.Logger,
) error {
	flusher, _ := w.(http.Flusher)
	emitter := &dsStreamEmitter{w: w, flusher: flusher}
	reader := newSSEFrameReader(upstreamBody, maxEventBytes)

	recoverDSML := !cfg.DisableDSML && tr.relayTools().recoverDSML()
	mirrorReasoning := cfg.MirrorReasoningToSummary || (tr != nil && tr.wantsReasoningSummary)
	reasoningSummaryAdded := make(map[string]bool)

	reasoningKey := func(payload map[string]any) string {
		if id, _ := payload["item_id"].(string); id != "" {
			return "id:" + id
		}
		if oi, ok := dsIntVal(payload["output_index"]); ok {
			return "idx:" + strconv.Itoa(oi)
		}
		return "default"
	}

	activeToolsByID := make(map[string]*dsActiveStreamItem)
	activeToolsByUpIdx := make(map[int]*dsActiveStreamItem)
	activeMsgsByID := make(map[string]*dsActiveStreamMessage)
	activeMsgsByUpIdx := make(map[int]*dsActiveStreamMessage)

	outputs := newDSStreamOutputs()
	remapPayloadOutIdx := func(payload map[string]any) {
		if upIdx, ok := dsIntVal(payload["output_index"]); ok {
			if mapped, found := outputs.byUpIndex[upIdx]; found {
				payload["output_index"] = mapped
			}
		}
	}

	registerTool := func(t *dsActiveStreamItem) {
		if t.itemID != "" {
			activeToolsByID[t.itemID] = t
		}
		if t.callID != "" && t.callID != t.itemID {
			activeToolsByID[t.callID] = t
		}
		if t.hasUpOutIdx {
			activeToolsByUpIdx[t.upOutIdx] = t
		}
	}
	lookupTool := func(itemID string, upIdx int, hasUpIdx bool) *dsActiveStreamItem {
		if itemID != "" {
			if t, ok := activeToolsByID[itemID]; ok {
				return t
			}
		}
		if hasUpIdx {
			if t, ok := activeToolsByUpIdx[upIdx]; ok {
				return t
			}
		}
		return nil
	}
	removeTool := func(t *dsActiveStreamItem) {
		if t == nil {
			return
		}
		if t.itemID != "" {
			delete(activeToolsByID, t.itemID)
		}
		if t.callID != "" {
			delete(activeToolsByID, t.callID)
		}
		if t.hasUpOutIdx {
			delete(activeToolsByUpIdx, t.upOutIdx)
		}
	}

	registerMsg := func(m *dsActiveStreamMessage) {
		if m.itemID != "" {
			activeMsgsByID[m.itemID] = m
		}
		if m.hasUpOutIdx {
			activeMsgsByUpIdx[m.upOutIdx] = m
		}
	}
	lookupMsg := func(itemID string, upIdx int, hasUpIdx bool) *dsActiveStreamMessage {
		if itemID != "" {
			if m, ok := activeMsgsByID[itemID]; ok {
				return m
			}
		}
		if hasUpIdx {
			if m, ok := activeMsgsByUpIdx[upIdx]; ok {
				if itemID != "" && m.synthesizedID && !m.itemEmitted {
					m.synthesizedID = false
					delete(activeMsgsByID, m.itemID)
					m.itemID = itemID
					activeMsgsByID[itemID] = m
					if m.addedPayload != nil {
						if it, ok := m.addedPayload["item"].(map[string]any); ok {
							it["id"] = itemID
						}
					}
				}
				return m
			}
		}
		return nil
	}
	lazyMsgInits := 0
	ensureActiveMsg := func(itemID string, upIdx int, hasUpIdx bool, added map[string]any) *dsActiveStreamMessage {
		if m := lookupMsg(itemID, upIdx, hasUpIdx); m != nil {
			return m
		}
		if !recoverDSML {
			return nil
		}
		synth := false
		if itemID == "" {
			itemID = newID("msg")
			synth = true
		}
		m := &dsActiveStreamMessage{
			itemID:        itemID,
			synthesizedID: synth,
			upOutIdx:      upIdx,
			hasUpOutIdx:   hasUpIdx,
			parts:         make(map[int]*dsStreamPart),
			emitter:       emitter,
			outputs:       outputs,
			tr:            tr,
			addedPayload:  added,
		}
		registerMsg(m)
		if added == nil {
			lazyMsgInits++
		}
		return m
	}
	removeMsg := func(m *dsActiveStreamMessage) {
		if m == nil {
			return
		}
		if m.itemID != "" {
			delete(activeMsgsByID, m.itemID)
		}
		if m.hasUpOutIdx {
			delete(activeMsgsByUpIdx, m.upOutIdx)
		}
	}

	var upstreamDoneItems []map[string]any
	var upstreamTextDiag strings.Builder
	var recoveredDSMLNames []string
	var capturedRespID string
	savedSession := false
	var finalRewrittenOutputs []map[string]any

	recordUpstreamText := func(s string) {
		if cfg.DisableDSML || s == "" || upstreamTextDiag.Len() >= maxDSMLDiagTextBytes {
			return
		}
		rem := maxDSMLDiagTextBytes - upstreamTextDiag.Len()
		if len(s) > rem {
			s = s[:rem]
		}
		upstreamTextDiag.WriteString(s)
	}

	finishItem := func(payload map[string]any) error {
		upIdx, hasUpIdx := dsIntVal(payload["output_index"])
		item, ok := object(payload["item"])
		if !ok {
			return emitter.emit("response.output_item.done", payload)
		}
		itemID := stringValue(item["id"])
		if !outputs.markDone(itemID, upIdx, hasUpIdx) {
			return nil
		}
		if logger != nil {
			upstreamDoneItems = append(upstreamDoneItems, item)
		}
		if item["type"] == "message" {
			if !cfg.DisableDSML && !strings.Contains(upstreamTextDiag.String(), "DSML") {
				recordUpstreamText(dsExtractMessageOutputText(item))
			}
			if recoverDSML {
				m := ensureActiveMsg(itemID, upIdx, hasUpIdx, nil)
				removeMsg(m)
				calls, err := m.finish(item)
				if err != nil {
					return err
				}
				if m.itemEmitted {
					rewritten := dsRewriteOutputItem(item, tr, cfg)
					outputs.items[m.downOutIdx] = dsStreamOutput{item, rewritten}
					payload["output_index"] = m.downOutIdx
					payload["item"] = rewritten
					if err := emitter.emit("response.output_item.done", payload); err != nil {
						return err
					}
				}
				for _, call := range calls {
					recoveredDSMLNames = append(recoveredDSMLNames, call.Name)
					raw := dsRecoveredRawItem(call, tr.toolMeta)
					rewritten := dsRewriteOutputItem(raw, tr, cfg)
					idx := outputs.alloc()
					outputs.items[idx] = dsStreamOutput{raw, rewritten}
					if err := dsEmitSynthesizedToolCall(emitter, idx, rewritten); err != nil {
						return err
					}
				}
				return nil
			}
		}

		tracker := lookupTool(itemID, upIdx, hasUpIdx)
		removeTool(tracker)
		if tracker != nil {
			itemID = tracker.itemID
			item["id"] = itemID
			if stringValue(item["call_id"]) == "" {
				item["call_id"] = tracker.callID
			}
			if stringValue(item["name"]) == "" {
				item["name"] = tracker.upstreamName
			}
			field := "arguments"
			if item["type"] == "custom_tool_call" {
				field = "input"
			}
			if tracker.argsDone || stringValue(item[field]) == "" {
				item[field] = tracker.argsBuf.String()
			}
		}
		if !cfg.DisableDSML {
			switch item["type"] {
			case "function_call":
				if args := stringValue(item["arguments"]); args != "" {
					item["arguments"] = toolbridge.RepairFunctionCallArguments(args)
				}
			case "custom_tool_call":
				if input := stringValue(item["input"]); input != "" {
					item["input"] = toolbridge.SanitizeLeakedDSMLTail(input)
				}
			}
		}
		rewritten := dsRewriteOutputItem(item, tr, cfg)
		next := len(outputs.items)
		idx := outputs.resolve(itemID, upIdx, hasUpIdx)
		outputs.items[idx] = dsStreamOutput{item, rewritten}
		if idx == next {
			// Structured actions were deferred until their arguments were
			// available. A terminal-only tool also needs the full lifecycle.
			switch rewritten["type"] {
			case "function_call", "custom_tool_call", "apply_patch_call", "local_shell_call", "shell_call", "tool_search_call":
				if stringValue(rewritten["id"]) == "" {
					item["id"] = newID("fc")
					rewritten["id"] = item["id"]
				}
				return dsEmitSynthesizedToolCall(emitter, idx, rewritten)
			}
		}
		if tracker != nil && !tracker.argsDone {
			switch rewritten["type"] {
			case "custom_tool_call":
				if err := tracker.finishCustom(emitter, stringValue(rewritten["input"])); err != nil {
					return err
				}
			case "function_call":
				if err := tracker.finishFunction(emitter, stringValue(rewritten["arguments"]), nil); err != nil {
					return err
				}
			}
		}
		payload["output_index"] = idx
		payload["item"] = rewritten
		return emitter.emit("response.output_item.done", payload)
	}

	for {
		ev, err := reader.Next()
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}

		trimmed := strings.TrimSpace(ev.Data)
		if trimmed == "" || trimmed == "[DONE]" {
			if writeErr := writeSSEFrame(w, flusher, ev); writeErr != nil {
				return writeErr
			}
			continue
		}

		payload, jsonErr := decodeJSONObject(strings.NewReader(trimmed))
		if jsonErr != nil {
			if writeErr := writeSSEFrame(w, flusher, ev); writeErr != nil {
				return writeErr
			}
			continue
		}

		evType, _ := payload["type"].(string)
		if evType == "" {
			evType = ev.Event
		}

		switch evType {
		case "response.created", "response.in_progress", "response.failed":
			if respObj, ok := payload["response"].(map[string]any); ok {
				if id, _ := respObj["id"].(string); id != "" {
					capturedRespID = id
				}
				dsRewriteResponseObject(respObj, tr, cfg)
			}
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.completed", "response.incomplete":
			if respObj, ok := payload["response"].(map[string]any); ok {
				if id, _ := respObj["id"].(string); id != "" {
					capturedRespID = id
				}
				// A terminal snapshot can contain items with no preceding done
				// event. Complete just those, preserving IDs of recovered calls.
				for i, item := range dsExtractOutputMaps(respObj["output"]) {
					if err := finishItem(map[string]any{"output_index": i, "item": item}); err != nil {
						return err
					}
				}
				raw, rewritten := outputs.lists()
				finalRewrittenOutputs = rewritten
				dsSaveTurnToStore(cfg.SessionStore, capturedRespID, tr, raw)
				savedSession = true
				dsRestoreResponseFields(respObj, tr, cfg)
				respObj["output"] = dsAnySliceFromMaps(rewritten)
			}
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.output_item.added":
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			if item, ok := payload["item"].(map[string]any); ok && item != nil {
				iType, _ := item["type"].(string)

				if iType == "message" && recoverDSML {
					m := ensureActiveMsg(stringValue(item["id"]), upIdx, hasUpIdx, payload)
					item["id"] = m.itemID
					// Some upstreams include initial text in the added snapshot.
					// Keep it out of the wire event until it has been filtered.
					switch content := item["content"].(type) {
					case string:
						m.part(0, map[string]any{"text": content})
					case []any:
						for i, raw := range content {
							if part, ok := object(raw); ok {
								m.part(i, part)
							}
						}
					}
					item["content"] = []any{}
					continue
				}

				if iType == "function_call" || iType == "custom_tool_call" {
					name := stringValue(item["name"])
					kind, origName, ns := tr.toolMeta.ClassifyFunctionCall(name)
					field := "arguments"
					if iType == "custom_tool_call" {
						field = "input"
						kind = toolbridge.CallKindNative
					}
					itemID := stringValue(item["id"])
					if itemID == "" {
						itemID = newID("fc")
						item["id"] = itemID
					}
					callID := stringValue(item["call_id"])
					if callID == "" {
						callID = newID("call")
						item["call_id"] = callID
					}
					initial := stringValue(item[field])
					tracker := &dsActiveStreamItem{
						kind: kind, upstreamName: name, origName: origName,
						itemID: itemID, callID: callID, upOutIdx: upIdx, hasUpOutIdx: hasUpIdx,
					}
					tracker.argsBuf.WriteString(initial)
					registerTool(tracker)
					switch kind {
					case toolbridge.CallKindBuiltinApplyPatch, toolbridge.CallKindLocalShell, toolbridge.CallKindShell, toolbridge.CallKindToolSearch:
						// Actions are objects. Only emit them once the JSON is complete.
						continue
					case toolbridge.CallKindWrappedCustom:
						tracker.extractor = &toolbridge.JSONInputExtractor{}
						item["type"] = "custom_tool_call"
						delete(item, "arguments")
						item["input"] = ""
					}
					if origName != "" {
						item["name"] = origName
					}
					if ns != "" {
						item["namespace"] = ns
					}
					tracker.downOutIdx = outputs.resolve(itemID, upIdx, hasUpIdx)
					payload["output_index"] = tracker.downOutIdx
					if err := emitter.emit(ev.Event, payload); err != nil {
						return err
					}
					if tracker.extractor != nil {
						if err := tracker.emitCustomDelta(emitter, tracker.extractor.Feed(initial)); err != nil {
							return err
						}
					} else if iType == "custom_tool_call" {
						tracker.emittedInput.WriteString(initial)
					}
					continue
				}
				if iType == "reasoning" {
					if sum, ok := item["summary"].([]any); !ok || sum == nil {
						item["summary"] = []any{}
					}
				}
			}
			if item, ok := object(payload["item"]); ok {
				payload["output_index"] = outputs.resolve(stringValue(item["id"]), upIdx, hasUpIdx)
			}
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.content_part.added", "response.content_part.done",
			"response.output_text.delta", "response.output_text.annotation.added", "response.output_text.done",
			"response.refusal.delta", "response.refusal.done":
			itemID := stringValue(payload["item_id"])
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			part, _ := object(payload["part"])
			switch evType {
			case "response.output_text.delta":
				recordUpstreamText(stringValue(payload["delta"]))
			case "response.content_part.added":
				recordUpstreamText(stringValue(part["text"]))
			case "response.output_text.done":
				if upstreamTextDiag.Len() == 0 {
					recordUpstreamText(stringValue(payload["text"]))
				}
			}
			m := lookupMsg(itemID, upIdx, hasUpIdx)
			if m == nil && (strings.HasPrefix(evType, "response.output_text.") || part["type"] == "output_text" || part["type"] == "text") {
				m = ensureActiveMsg(itemID, upIdx, hasUpIdx, nil)
			}
			if m != nil {
				if err := m.handle(evType, payload); err != nil {
					return err
				}
				continue
			}
			remapPayloadOutIdx(payload)
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.function_call_arguments.delta":
			itemID, _ := payload["item_id"].(string)
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			delta, _ := payload["delta"].(string)
			if tracker := lookupTool(itemID, upIdx, hasUpIdx); tracker != nil {
				tracker.argsBuf.WriteString(delta)
				switch tracker.kind {
				case toolbridge.CallKindWrappedCustom:
					if err := tracker.emitCustomDelta(emitter, tracker.extractor.Feed(delta)); err != nil {
						return err
					}
					continue
				case toolbridge.CallKindBuiltinApplyPatch, toolbridge.CallKindLocalShell, toolbridge.CallKindShell, toolbridge.CallKindToolSearch:
					continue
				case toolbridge.CallKindNative, toolbridge.CallKindNamespaceFunc:
					payload["item_id"] = tracker.itemID
					payload["output_index"] = tracker.downOutIdx
					if err := emitter.emit(ev.Event, payload); err != nil {
						return err
					}
					continue
				}
			}
			remapPayloadOutIdx(payload)
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.function_call_arguments.done", "response.custom_tool_call_input.done":
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			tracker := lookupTool(stringValue(payload["item_id"]), upIdx, hasUpIdx)
			field := "arguments"
			if evType == "response.custom_tool_call_input.done" {
				field = "input"
			}
			full := stringValue(payload[field])
			if full == "" && tracker != nil {
				full = tracker.argsBuf.String()
			}
			if !cfg.DisableDSML {
				if field == "input" {
					full = toolbridge.SanitizeLeakedDSMLTail(full)
				} else {
					full = toolbridge.RepairFunctionCallArguments(full)
				}
			}
			payload[field] = full
			if tracker != nil {
				switch {
				case field == "input":
					payload["item_id"] = tracker.itemID
					payload["output_index"] = tracker.downOutIdx
					if err := emitter.emit(evType, payload); err != nil {
						return err
					}
				case tracker.kind == toolbridge.CallKindWrappedCustom:
					if err := tracker.finishCustom(emitter, tr.toolMeta.CustomInput(full)); err != nil {
						return err
					}
				case tracker.kind == toolbridge.CallKindNative || tracker.kind == toolbridge.CallKindNamespaceFunc:
					if err := tracker.finishFunction(emitter, full, payload); err != nil {
						return err
					}
				}
				tracker.argsDone = true
				tracker.argsBuf.Reset()
				tracker.argsBuf.WriteString(full)
				continue
			}
			remapPayloadOutIdx(payload)
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.custom_tool_call_input.delta":
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			if tracker := lookupTool(stringValue(payload["item_id"]), upIdx, hasUpIdx); tracker != nil {
				delta := stringValue(payload["delta"])
				tracker.argsBuf.WriteString(delta)
				tracker.emittedInput.WriteString(delta)
				payload["item_id"] = tracker.itemID
				payload["output_index"] = tracker.downOutIdx
			} else {
				remapPayloadOutIdx(payload)
			}
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.output_item.done":
			if err := finishItem(payload); err != nil {
				return err
			}

		case "response.reasoning_text.delta":
			remapPayloadOutIdx(payload)
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}
			if mirrorReasoning {
				rk := reasoningKey(payload)
				if !reasoningSummaryAdded[rk] {
					reasoningSummaryAdded[rk] = true
					partAdded := map[string]any{
						"type":          "response.reasoning_summary_part.added",
						"item_id":       payload["item_id"],
						"output_index":  payload["output_index"],
						"summary_index": 0,
						"part":          map[string]any{"type": "summary_text", "text": ""},
					}
					if err := emitter.emit("response.reasoning_summary_part.added", partAdded); err != nil {
						return err
					}
				}
				mirror := map[string]any{
					"type":          "response.reasoning_summary_text.delta",
					"item_id":       payload["item_id"],
					"output_index":  payload["output_index"],
					"summary_index": 0,
					"delta":         payload["delta"],
				}
				if err := emitter.emit("response.reasoning_summary_text.delta", mirror); err != nil {
					return err
				}
			}

		case "response.reasoning_text.done":
			remapPayloadOutIdx(payload)
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}
			if mirrorReasoning {
				rk := reasoningKey(payload)
				if !reasoningSummaryAdded[rk] {
					reasoningSummaryAdded[rk] = true
					partAdded := map[string]any{
						"type":          "response.reasoning_summary_part.added",
						"item_id":       payload["item_id"],
						"output_index":  payload["output_index"],
						"summary_index": 0,
						"part":          map[string]any{"type": "summary_text", "text": ""},
					}
					if err := emitter.emit("response.reasoning_summary_part.added", partAdded); err != nil {
						return err
					}
				}
				mirror := map[string]any{
					"type":          "response.reasoning_summary_text.done",
					"item_id":       payload["item_id"],
					"output_index":  payload["output_index"],
					"summary_index": 0,
					"text":          payload["text"],
				}
				if err := emitter.emit("response.reasoning_summary_text.done", mirror); err != nil {
					return err
				}
				partDone := map[string]any{
					"type":          "response.reasoning_summary_part.done",
					"item_id":       payload["item_id"],
					"output_index":  payload["output_index"],
					"summary_index": 0,
					"part":          map[string]any{"type": "summary_text", "text": payload["text"]},
				}
				if err := emitter.emit("response.reasoning_summary_part.done", partDone); err != nil {
					return err
				}
			}

		default:
			remapPayloadOutIdx(payload)
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}
		}
	}

	if !savedSession {
		var raw []map[string]any
		raw, finalRewrittenOutputs = outputs.lists()
		if len(raw) > 0 {
			dsSaveTurnToStore(cfg.SessionStore, capturedRespID, tr, raw)
		}
	}
	if logger != nil {
		rawText := upstreamTextDiag.String()
		dsmlSeen := strings.Contains(rawText, "DSML")
		logger.Printf("deepseek_responses_done: stream=true upstream_items=%s emitted_items=%s dsml_seen=%t dsml_recovered=%d lazy_msg=%d",
			dsSummarizeOutputItems(upstreamDoneItems), dsSummarizeOutputItems(finalRewrittenOutputs), dsmlSeen, len(recoveredDSMLNames), lazyMsgInits)
		if dsmlSeen {
			tr.relayTools().logDSML(logger, "deepseek_responses_dsml", rawText, recoveredDSMLNames)
		}
	}
	return nil
}

func dsEmitSynthesizedToolCall(emitter *dsStreamEmitter, outputIndex int, rewritten map[string]any) error {
	iType, _ := rewritten["type"].(string)
	itemID, _ := rewritten["id"].(string)
	if itemID == "" {
		itemID = newID("fc")
		rewritten["id"] = itemID
	}

	switch iType {
	case "custom_tool_call":
		rawInput, _ := rewritten["input"].(string)
		callID, _ := rewritten["call_id"].(string)
		added := dsCloneMap(rewritten)
		added["status"] = "in_progress"
		added["input"] = ""
		if err := emitter.emit("response.output_item.added", map[string]any{
			"type":         "response.output_item.added",
			"output_index": outputIndex,
			"item":         added,
		}); err != nil {
			return err
		}
		if rawInput != "" {
			deltaEv := map[string]any{
				"type":         "response.custom_tool_call_input.delta",
				"item_id":      itemID,
				"output_index": outputIndex,
				"delta":        rawInput,
			}
			if callID != "" {
				deltaEv["call_id"] = callID
			}
			if err := emitter.emit("response.custom_tool_call_input.delta", deltaEv); err != nil {
				return err
			}
		}
		doneEv := map[string]any{
			"type":         "response.custom_tool_call_input.done",
			"item_id":      itemID,
			"output_index": outputIndex,
			"input":        rawInput,
		}
		if callID != "" {
			doneEv["call_id"] = callID
		}
		if err := emitter.emit("response.custom_tool_call_input.done", doneEv); err != nil {
			return err
		}
		return emitter.emit("response.output_item.done", map[string]any{
			"type":         "response.output_item.done",
			"output_index": outputIndex,
			"item":         rewritten,
		})

	case "apply_patch_call", "local_shell_call", "shell_call", "tool_search_call":
		added := dsCloneMap(rewritten)
		added["status"] = "in_progress"
		if err := emitter.emit("response.output_item.added", map[string]any{
			"type":         "response.output_item.added",
			"output_index": outputIndex,
			"item":         added,
		}); err != nil {
			return err
		}
		return emitter.emit("response.output_item.done", map[string]any{
			"type":         "response.output_item.done",
			"output_index": outputIndex,
			"item":         rewritten,
		})

	default:
		args, _ := rewritten["arguments"].(string)
		name, _ := rewritten["name"].(string)
		added := dsCloneMap(rewritten)
		added["status"] = "in_progress"
		added["arguments"] = ""
		if err := emitter.emit("response.output_item.added", map[string]any{
			"type":         "response.output_item.added",
			"output_index": outputIndex,
			"item":         added,
		}); err != nil {
			return err
		}
		if args != "" {
			if err := emitter.emit("response.function_call_arguments.delta", map[string]any{
				"type":         "response.function_call_arguments.delta",
				"item_id":      itemID,
				"output_index": outputIndex,
				"delta":        args,
			}); err != nil {
				return err
			}
		}
		doneEv := map[string]any{
			"type":         "response.function_call_arguments.done",
			"item_id":      itemID,
			"output_index": outputIndex,
			"arguments":    args,
		}
		if name != "" {
			doneEv["name"] = name
		}
		if err := emitter.emit("response.function_call_arguments.done", doneEv); err != nil {
			return err
		}
		return emitter.emit("response.output_item.done", map[string]any{
			"type":         "response.output_item.done",
			"output_index": outputIndex,
			"item":         rewritten,
		})
	}
}

func dsExtractMessageOutputText(item map[string]any) string {
	switch c := item["content"].(type) {
	case string:
		return c
	case []any:
		var sb strings.Builder
		for _, el := range c {
			pm, ok := el.(map[string]any)
			if !ok {
				continue
			}
			pt, _ := pm["type"].(string)
			if pt == "output_text" || pt == "text" {
				if t, _ := pm["text"].(string); t != "" {
					sb.WriteString(t)
				}
			}
		}
		return sb.String()
	default:
		return ""
	}
}

func dsRestoreResponseFields(respObj map[string]any, tr *dsTransformedRequest, cfg DeepSeekConfig) {
	if respObj == nil || tr == nil {
		return
	}
	if cfg.RestoreResponseModel && tr.originalModel != "" {
		respObj["model"] = tr.originalModel
	}
	if tr.originalPrevRespID != "" {
		respObj["previous_response_id"] = tr.originalPrevRespID
	}
	if tr.originalToolChoice != nil {
		respObj["tool_choice"] = tr.originalToolChoice
	}
}

func dsRewriteResponseObject(respObj map[string]any, tr *dsTransformedRequest, cfg DeepSeekConfig) {
	dsRestoreResponseFields(respObj, tr, cfg)
	if rawOut, ok := respObj["output"].([]any); ok {
		rewritten := make([]any, 0, len(rawOut))
		for _, el := range rawOut {
			if m, ok := el.(map[string]any); ok {
				rewritten = append(rewritten, dsRewriteOutputItem(m, tr, cfg))
			} else {
				rewritten = append(rewritten, el)
			}
		}
		respObj["output"] = rewritten
	}
}

const dsReasoningTokenPrefix = "r2c_rs_"

func dsRewriteOutputItem(item map[string]any, tr *dsTransformedRequest, cfg DeepSeekConfig) map[string]any {
	if item == nil {
		return nil
	}
	var meta *toolbridge.ToolMeta
	mirrorReasoning := cfg.MirrorReasoningToSummary
	wantsEncrypted := false
	if tr != nil {
		meta = tr.toolMeta
		if tr.wantsReasoningSummary {
			mirrorReasoning = true
		}
		wantsEncrypted = tr.wantsEncryptedReasoning
	}

	cp := dsCloneMap(item)
	iType, _ := cp["type"].(string)

	if iType == "reasoning" {
		hasReasoningText := false
		var texts []string
		if rawContent, ok := cp["content"].([]any); ok && len(rawContent) > 0 {
			for _, p := range rawContent {
				if pm, ok := p.(map[string]any); ok {
					if t, _ := pm["text"].(string); t != "" {
						texts = append(texts, t)
						hasReasoningText = true
					}
				}
			}
		}
		// Capture the original item once, before adding client-only fields.
		// The synthetic token is a reversible alias for the same cache key.
		if cfg.SessionStore != nil {
			id, _ := cp["id"].(string)
			_, hasEnc := cp["encrypted_content"]
			addToken := wantsEncrypted && hasReasoningText && !hasEnc
			if id == "" && addToken {
				id = newID("rs")
				cp["id"] = id
			}
			cfg.SessionStore.SaveReasoning(id, cp)
			if addToken {
				cp["encrypted_content"] = dsReasoningTokenPrefix + id
			}
		}
		if mirrorReasoning && len(texts) > 0 {
			cp["summary"] = []any{
				map[string]any{"type": "summary_text", "text": strings.Join(texts, "\n")},
			}
		} else if sum, ok := cp["summary"].([]any); !ok || sum == nil {
			// Codex ResponseItem::Reasoning requires a non-null JSON array for summary.
			cp["summary"] = []any{}
		}
		return cp
	}

	if iType == "message" {
		if role, _ := cp["role"].(string); role == "" {
			cp["role"] = "assistant"
		}
		switch c := cp["content"].(type) {
		case nil:
			cp["content"] = []any{}
		case string:
			if c != "" {
				cp["content"] = []any{map[string]any{"type": "output_text", "text": c, "annotations": []any{}}}
			} else {
				cp["content"] = []any{}
			}
		}
		return cp
	}

	if iType == "custom_tool_call" {
		if inp, _ := cp["input"].(string); !cfg.DisableDSML && inp != "" {
			cp["input"] = toolbridge.SanitizeLeakedDSMLTail(inp)
		}
		if kind, orig, ns := meta.ClassifyFunctionCall(stringValue(cp["name"])); kind == toolbridge.CallKindWrappedCustom || kind == toolbridge.CallKindNamespaceFunc {
			cp["name"] = orig
			if ns != "" {
				cp["namespace"] = ns
			}
		}
		return cp
	}

	if iType != "function_call" {
		return cp
	}

	if argsStr, _ := cp["arguments"].(string); !cfg.DisableDSML && argsStr != "" {
		cp["arguments"] = toolbridge.RepairFunctionCallArguments(argsStr)
	}
	if meta == nil {
		return cp
	}

	name, _ := cp["name"].(string)
	kind, _, _ := meta.ClassifyFunctionCall(name)
	if kind == toolbridge.CallKindNative {
		return cp
	}
	id, _ := cp["id"].(string)
	callID, _ := cp["call_id"].(string)
	argsStr, _ := cp["arguments"].(string)
	status, _ := cp["status"].(string)
	return meta.RewriteFunctionCallItem(id, callID, name, argsStr, status)
}

func dsSaveTurnToStore(sessStore *toolbridge.SessionStore, respID string, tr *dsTransformedRequest, rawOutputs []map[string]any) {
	if sessStore == nil || tr == nil || respID == "" {
		return
	}
	snap := tr.session
	snap.ResponseID = respID
	sessStore.SaveContinuation(&snap, tr.sessionReuse, rawOutputs...)
}

func dsExtractOutputMaps(raw any) []map[string]any {
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(arr))
	for _, el := range arr {
		if m, ok := el.(map[string]any); ok {
			out = append(out, dsCloneMap(m))
		}
	}
	return out
}

func dsWriteJSONSSE(w http.ResponseWriter, flusher http.Flusher, eventName string, payload map[string]any) error {
	b, err := marshalJSONNoEscape(payload)
	if err != nil {
		return err
	}
	if eventName == "" {
		eventName, _ = payload["type"].(string)
	}
	return writeSSEFrame(w, flusher, sseFrame{
		Event: eventName,
		Data:  string(b),
	})
}
