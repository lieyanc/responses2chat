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

func dsShouldRecoverDSML(tr *dsTransformedRequest) bool {
	return tr != nil && !tr.toolChoiceNone && len(tr.allowedToolNames) > 0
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

// dsRecoverOutputList scans non-streaming or completed response outputs for
// leaked DSML tool calls inside assistant message text, stripping the markup
// and appending recovered tool call items immediately after the message.
func dsRecoverOutputList(rawOutputs []map[string]any, tr *dsTransformedRequest) ([]map[string]any, bool) {
	if !dsShouldRecoverDSML(tr) || len(rawOutputs) == 0 {
		return rawOutputs, false
	}

	out := make([]map[string]any, 0, len(rawOutputs))
	recoveredAny := false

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
		recoveredAny = true
		if hasRemainingContent {
			if cp["phase"] == "final_answer" {
				cp["phase"] = "commentary"
			}
			out = append(out, cp)
		}
		for _, call := range msgCalls {
			out = append(out, dsRecoveredRawItem(call, tr.toolMeta))
		}
	}

	if !recoveredAny {
		return rawOutputs, false
	}
	return out, true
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
		if it != nil && it["type"] == "message" {
			t := dsExtractMessageOutputText(it)
			if t != "" && upstreamText.Len() < maxDSMLDiagTextBytes {
				upstreamText.WriteString(t)
			}
		}
	}
	cleanRawOutputs, recovered := dsRecoverOutputList(rawOutputs, tr)
	if recovered {
		respObj["output"] = dsAnySliceFromMaps(cleanRawOutputs)
	}
	dsSaveTurnToStore(cfg.SessionStore, rawRespID, tr, cleanRawOutputs)

	dsRewriteResponseObject(respObj, tr, cfg)

	if logger != nil {
		emittedOutputs := dsExtractOutputMaps(respObj["output"])
		dsmlSeen := strings.Contains(upstreamText.String(), "DSML")
		recoveredNames := dsRecoveredCallNamesFromDiff(rawOutputs, cleanRawOutputs)
		logger.Printf("deepseek_responses_done: stream=false upstream_items=%s emitted_items=%s dsml_seen=%t dsml_recovered=%d",
			dsSummarizeOutputItems(rawOutputs), dsSummarizeOutputItems(emittedOutputs), dsmlSeen, len(recoveredNames))
		if dsmlSeen {
			dsLogDSMLDiagnostic(logger, "deepseek_responses_dsml", dsShouldRecoverDSML(tr), tr, upstreamText.String(), recoveredNames)
		}
	}

	out, err := marshalJSONNoEscape(respObj)
	if err != nil {
		return rawBody, err
	}
	return out, nil
}

func dsRecoveredCallNamesFromDiff(rawBefore, cleanAfter []map[string]any) []string {
	isRecoveredCallType := func(t any) bool {
		return t == "function_call" || t == "custom_tool_call" || t == "tool_search_call"
	}
	beforeCalls := 0
	for _, it := range rawBefore {
		if it != nil && isRecoveredCallType(it["type"]) {
			beforeCalls++
		}
	}
	var names []string
	afterCalls := 0
	for _, it := range cleanAfter {
		if it != nil && isRecoveredCallType(it["type"]) {
			afterCalls++
			if afterCalls > beforeCalls {
				if name, _ := it["name"].(string); name != "" {
					names = append(names, name)
				} else if it["type"] == "tool_search_call" {
					names = append(names, "tool_search")
				}
			}
		}
	}
	return names
}

func dsLogDSMLDiagnostic(
	logger *log.Logger,
	prefix string,
	recoverEnabled bool,
	tr *dsTransformedRequest,
	rawText string,
	recoveredNames []string,
) {
	if logger == nil {
		return
	}
	if len(recoveredNames) > 0 {
		logger.Printf("%s: status=recovered count=%d tools=[%s]",
			prefix, len(recoveredNames), strings.Join(recoveredNames, ","))
		return
	}
	var allowed map[string]bool
	var meta *toolbridge.ToolMeta
	tcNone := false
	if tr != nil {
		allowed = tr.allowedToolNames
		meta = tr.toolMeta
		tcNone = tr.toolChoiceNone
	}
	diag := toolbridge.DiagnoseDSML(rawText, allowed, meta)
	logger.Printf("%s: status=LEAKED recover_enabled=%t tc_none=%t allowed_count=%d allowed=%s reason=%s unallowed=%s tags=%d invokes=[%s] tag_ascii=%s",
		prefix, recoverEnabled, tcNone, len(allowed), dsSummarizeAllowedTools(allowed),
		diag.Reason, logField(diag.UnallowedName), diag.TagsMatched, strings.Join(diag.InvokeNames, ","), diag.TagSample)
}

type dsStreamEmitter struct {
	w       http.ResponseWriter
	flusher http.Flusher
	nextSeq int64
}

func (e *dsStreamEmitter) emit(eventName string, payload map[string]any) error {
	payload["sequence_number"] = e.nextSeq
	e.nextSeq++
	return dsWriteJSONSSE(e.w, e.flusher, eventName, payload)
}

type dsActiveStreamItem struct {
	kind            toolbridge.CallKind
	origName        string
	namespace       string
	itemID          string
	callID          string
	upOutIdx        int
	hasUpOutIdx     bool
	downOutIdx      int
	hasDownOutIdx   bool
	extractor       *toolbridge.JSONInputExtractor
	emittedAnyDelta bool
	argsBuf         strings.Builder
}

type dsActiveStreamMessage struct {
	itemID           string
	synthesizedID    bool
	upOutIdx         int
	hasUpOutIdx      bool
	downOutIdx       int
	hasDownOutIdx    bool
	addedPayload     map[string]any
	itemEmitted      bool
	partAddedPayload map[string]any
	partEmitted      bool
	textContentIdx   any
	filter           *toolbridge.DSMLStreamFilter
	emittedText      strings.Builder
	sawAnyDelta      bool
	textDoneEmitted  bool
	partDoneEmitted  bool
	finished         bool
	recoveredCalls   []toolbridge.DSMLCall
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

	recoverDSML := dsShouldRecoverDSML(tr)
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

	nextOutIdx := 0
	upstreamToDownIdx := make(map[int]int)
	allocOutIdx := func() int {
		idx := nextOutIdx
		nextOutIdx++
		return idx
	}
	resolveOutIdx := func(upIdx int, hasUpIdx bool) int {
		if !hasUpIdx {
			return allocOutIdx()
		}
		if mapped, ok := upstreamToDownIdx[upIdx]; ok {
			return mapped
		}
		mapped := allocOutIdx()
		upstreamToDownIdx[upIdx] = mapped
		return mapped
	}
	remapPayloadOutIdx := func(payload map[string]any) {
		if upIdx, ok := dsIntVal(payload["output_index"]); ok {
			if mapped, found := upstreamToDownIdx[upIdx]; found {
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
				if itemID != "" && m.synthesizedID {
					m.synthesizedID = false
					delete(activeMsgsByID, m.itemID)
					m.itemID = itemID
					activeMsgsByID[itemID] = m
					if !m.itemEmitted && m.addedPayload != nil {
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
	ensureActiveMsg := func(itemID string, upIdx int, hasUpIdx bool) *dsActiveStreamMessage {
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
			filter:        toolbridge.NewDSMLStreamFilter(tr.allowedToolNames, tr.toolMeta),
		}
		registerMsg(m)
		lazyMsgInits++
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

	ensureMsgAdded := func(m *dsActiveStreamMessage) error {
		if m.itemEmitted {
			return nil
		}
		if !m.hasDownOutIdx {
			m.downOutIdx = resolveOutIdx(m.upOutIdx, m.hasUpOutIdx)
			m.hasDownOutIdx = true
		}
		added := m.addedPayload
		if added == nil {
			if m.itemID == "" {
				m.itemID = newID("msg")
			}
			added = map[string]any{
				"type": "response.output_item.added",
				"item": map[string]any{
					"id":      m.itemID,
					"type":    "message",
					"status":  "in_progress",
					"role":    "assistant",
					"content": []any{},
				},
			}
		}
		added["output_index"] = m.downOutIdx
		m.itemEmitted = true
		return emitter.emit("response.output_item.added", added)
	}

	ensureMsgTextPartAdded := func(m *dsActiveStreamMessage) error {
		if err := ensureMsgAdded(m); err != nil {
			return err
		}
		if m.partEmitted {
			return nil
		}
		partAdded := m.partAddedPayload
		if partAdded == nil {
			ci := m.textContentIdx
			if ci == nil {
				ci = 0
			}
			partAdded = map[string]any{
				"type":          "response.content_part.added",
				"item_id":       m.itemID,
				"content_index": ci,
				"part": map[string]any{
					"type":        "output_text",
					"text":        "",
					"annotations": []any{},
				},
			}
		}
		partAdded["output_index"] = m.downOutIdx
		m.partEmitted = true
		return emitter.emit("response.content_part.added", partAdded)
	}

	finalizeMsgFilter := func(m *dsActiveStreamMessage, fallbackText string) error {
		if m.finished {
			return nil
		}
		if !m.sawAnyDelta && fallbackText != "" {
			if safe := m.filter.Feed(fallbackText); safe != "" {
				if err := ensureMsgTextPartAdded(m); err != nil {
					return err
				}
				m.emittedText.WriteString(safe)
				ci := m.textContentIdx
				if ci == nil {
					ci = 0
				}
				if err := emitter.emit("response.output_text.delta", map[string]any{
					"type":          "response.output_text.delta",
					"item_id":       m.itemID,
					"output_index":  m.downOutIdx,
					"content_index": ci,
					"delta":         safe,
				}); err != nil {
					return err
				}
			}
		}
		tail, calls := m.filter.Finish()
		m.finished = true
		if len(calls) > 0 {
			m.recoveredCalls = append(m.recoveredCalls, calls...)
		}
		if tail != "" {
			if err := ensureMsgTextPartAdded(m); err != nil {
				return err
			}
			m.emittedText.WriteString(tail)
			ci := m.textContentIdx
			if ci == nil {
				ci = 0
			}
			if err := emitter.emit("response.output_text.delta", map[string]any{
				"type":          "response.output_text.delta",
				"item_id":       m.itemID,
				"output_index":  m.downOutIdx,
				"content_index": ci,
				"delta":         tail,
			}); err != nil {
				return err
			}
		}
		return nil
	}

	var rawCompletedOutputs []map[string]any
	var finalRewrittenOutputs []map[string]any
	var upstreamDoneItems []map[string]any
	var upstreamTextDiag strings.Builder
	var recoveredDSMLNames []string
	var capturedRespID string
	savedSession := false
	sawRecoveredDSML := false

	recordUpstreamText := func(s string) {
		if s == "" || upstreamTextDiag.Len() >= maxDSMLDiagTextBytes {
			return
		}
		rem := maxDSMLDiagTextBytes - upstreamTextDiag.Len()
		if len(s) > rem {
			s = s[:rem]
		}
		upstreamTextDiag.WriteString(s)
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
				rawOut := dsExtractOutputMaps(respObj["output"])
				if sawRecoveredDSML || (len(finalRewrittenOutputs) > 0 && len(finalRewrittenOutputs) >= len(rawOut)) {
					dsSaveTurnToStore(cfg.SessionStore, capturedRespID, tr, rawCompletedOutputs)
					savedSession = true
					respObj["output"] = dsAnySliceFromMaps(finalRewrittenOutputs)
					if cfg.RestoreResponseModel && tr.originalModel != "" {
						respObj["model"] = tr.originalModel
					}
					if tr.originalPrevRespID != "" {
						respObj["previous_response_id"] = tr.originalPrevRespID
					}
				} else {
					if len(rawOut) == 0 && len(rawCompletedOutputs) > 0 {
						rawOut = rawCompletedOutputs
					}
					cleanOut, recovered := dsRecoverOutputList(rawOut, tr)
					if recovered {
						recoveredDSMLNames = append(recoveredDSMLNames, dsRecoveredCallNamesFromDiff(rawOut, cleanOut)...)
						respObj["output"] = dsAnySliceFromMaps(cleanOut)
						rawOut = cleanOut
					}
					dsSaveTurnToStore(cfg.SessionStore, capturedRespID, tr, rawOut)
					savedSession = true
					dsRewriteResponseObject(respObj, tr, cfg)
				}
			}
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.output_item.added":
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			if item, ok := payload["item"].(map[string]any); ok && item != nil {
				iType, _ := item["type"].(string)

				if iType == "message" && recoverDSML {
					itemID, _ := item["id"].(string)
					synth := false
					if itemID == "" {
						itemID = newID("msg")
						item["id"] = itemID
						synth = true
					}
					m := &dsActiveStreamMessage{
						itemID:        itemID,
						synthesizedID: synth,
						upOutIdx:      upIdx,
						hasUpOutIdx:   hasUpIdx,
						addedPayload:  payload,
						filter:        toolbridge.NewDSMLStreamFilter(tr.allowedToolNames, tr.toolMeta),
					}
					registerMsg(m)
					// Defer emitting message added until confirmed non-DSML text arrives.
					continue
				}

				if iType == "function_call" && tr.toolMeta != nil {
					name, _ := item["name"].(string)
					kind, origName, ns := tr.toolMeta.ClassifyFunctionCall(name)
					if kind != toolbridge.CallKindNative {
						itemID, _ := item["id"].(string)
						if itemID == "" {
							itemID = newID("fc")
							item["id"] = itemID
						}
						callID, _ := item["call_id"].(string)
						if callID == "" {
							callID = newID("call")
							item["call_id"] = callID
						}
						initArgs, _ := item["arguments"].(string)

						tracker := &dsActiveStreamItem{
							kind:        kind,
							origName:    origName,
							namespace:   ns,
							itemID:      itemID,
							callID:      callID,
							upOutIdx:    upIdx,
							hasUpOutIdx: hasUpIdx,
						}
						if kind == toolbridge.CallKindWrappedCustom {
							tracker.extractor = &toolbridge.JSONInputExtractor{}
						}
						if initArgs != "" {
							tracker.argsBuf.WriteString(initArgs)
						}
						registerTool(tracker)

						switch kind {
						case toolbridge.CallKindWrappedCustom:
							tracker.downOutIdx = resolveOutIdx(upIdx, hasUpIdx)
							tracker.hasDownOutIdx = true
							payload["output_index"] = tracker.downOutIdx
							item["type"] = "custom_tool_call"
							item["name"] = origName
							if ns != "" {
								item["namespace"] = ns
							}
							delete(item, "arguments")
							item["input"] = ""
							if err := emitter.emit(ev.Event, payload); err != nil {
								return err
							}
							if initArgs != "" {
								if extracted := tracker.extractor.Feed(initArgs); extracted != "" {
									tracker.emittedAnyDelta = true
									if err := emitter.emit("response.custom_tool_call_input.delta", map[string]any{
										"type":         "response.custom_tool_call_input.delta",
										"item_id":      itemID,
										"call_id":      callID,
										"output_index": tracker.downOutIdx,
										"delta":        extracted,
									}); err != nil {
										return err
									}
								}
							}
							continue
						case toolbridge.CallKindNamespaceFunc:
							tracker.downOutIdx = resolveOutIdx(upIdx, hasUpIdx)
							tracker.hasDownOutIdx = true
							payload["output_index"] = tracker.downOutIdx
							item["name"] = origName
							if ns != "" {
								item["namespace"] = ns
							}
							if err := emitter.emit(ev.Event, payload); err != nil {
								return err
							}
							continue
						case toolbridge.CallKindBuiltinApplyPatch, toolbridge.CallKindLocalShell, toolbridge.CallKindShell, toolbridge.CallKindToolSearch:
							// Defer emitting structured call item until arguments JSON completes.
							continue
						}
					}
				}
				if iType == "reasoning" {
					if sum, ok := item["summary"].([]any); !ok || sum == nil {
						item["summary"] = []any{}
					}
				}
				if iType == "custom_tool_call" && tr.toolMeta != nil {
					if name, _ := item["name"].(string); name != "" {
						if orig, ok := tr.toolMeta.RenamedFuncs[name]; ok && orig != "" {
							item["name"] = orig
						}
					}
				}
			}
			if hasUpIdx {
				payload["output_index"] = resolveOutIdx(upIdx, true)
			}
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.content_part.added":
			itemID, _ := payload["item_id"].(string)
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			part, _ := payload["part"].(map[string]any)
			pt, _ := part["type"].(string)
			if m := lookupMsg(itemID, upIdx, hasUpIdx); m != nil {
				if pt == "" || pt == "output_text" || pt == "text" {
					if m.finished {
						// New text content part in the same message item.
						m.finished = false
						m.textDoneEmitted = false
						m.partDoneEmitted = false
						m.partEmitted = false
						m.sawAnyDelta = false
						m.emittedText.Reset()
						m.filter = toolbridge.NewDSMLStreamFilter(tr.allowedToolNames, tr.toolMeta)
					}
					if !m.partEmitted {
						initText, _ := part["text"].(string)
						if initText != "" {
							recordUpstreamText(initText)
							part["text"] = ""
						}
						m.partAddedPayload = payload
						m.textContentIdx = payload["content_index"]
						if initText != "" {
							m.sawAnyDelta = true
							if safe := m.filter.Feed(initText); safe != "" {
								if err := ensureMsgTextPartAdded(m); err != nil {
									return err
								}
								m.emittedText.WriteString(safe)
								ci := m.textContentIdx
								if ci == nil {
									ci = 0
								}
								if err := emitter.emit("response.output_text.delta", map[string]any{
									"type":          "response.output_text.delta",
									"item_id":       m.itemID,
									"output_index":  m.downOutIdx,
									"content_index": ci,
									"delta":         safe,
								}); err != nil {
									return err
								}
							}
						}
						continue
					}
				}
				if err := ensureMsgAdded(m); err != nil {
					return err
				}
				payload["output_index"] = m.downOutIdx
				if err := emitter.emit(ev.Event, payload); err != nil {
					return err
				}
				continue
			}
			remapPayloadOutIdx(payload)
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.output_text.delta":
			itemID, _ := payload["item_id"].(string)
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			delta, _ := payload["delta"].(string)
			recordUpstreamText(delta)
			if m := ensureActiveMsg(itemID, upIdx, hasUpIdx); m != nil {
				if m.finished {
					m.finished = false
					m.textDoneEmitted = false
					m.partDoneEmitted = false
					m.filter = toolbridge.NewDSMLStreamFilter(tr.allowedToolNames, tr.toolMeta)
				}
				m.sawAnyDelta = true
				if safe := m.filter.Feed(delta); safe != "" {
					if err := ensureMsgTextPartAdded(m); err != nil {
						return err
					}
					m.emittedText.WriteString(safe)
					payload["output_index"] = m.downOutIdx
					payload["delta"] = safe
					if err := emitter.emit(ev.Event, payload); err != nil {
						return err
					}
				}
				continue
			}
			remapPayloadOutIdx(payload)
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.output_text.annotation.added":
			itemID, _ := payload["item_id"].(string)
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			if m := lookupMsg(itemID, upIdx, hasUpIdx); m != nil {
				if err := ensureMsgTextPartAdded(m); err != nil {
					return err
				}
				payload["output_index"] = m.downOutIdx
				if err := emitter.emit(ev.Event, payload); err != nil {
					return err
				}
				continue
			}
			remapPayloadOutIdx(payload)
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.output_text.done":
			itemID, _ := payload["item_id"].(string)
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			fallbackText, _ := payload["text"].(string)
			if fallbackText != "" && (upstreamTextDiag.Len() == 0 || (strings.Contains(fallbackText, "DSML") && !strings.Contains(upstreamTextDiag.String(), "DSML"))) {
				recordUpstreamText(fallbackText)
			}
			if m := lookupMsg(itemID, upIdx, hasUpIdx); m != nil {
				if err := finalizeMsgFilter(m, fallbackText); err != nil {
					return err
				}
				if m.emittedText.Len() > 0 || len(m.recoveredCalls) == 0 || m.partEmitted {
					if err := ensureMsgTextPartAdded(m); err != nil {
						return err
					}
					payload["output_index"] = m.downOutIdx
					payload["text"] = m.emittedText.String()
					m.textDoneEmitted = true
					if err := emitter.emit(ev.Event, payload); err != nil {
						return err
					}
				}
				continue
			}
			remapPayloadOutIdx(payload)
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.content_part.done":
			itemID, _ := payload["item_id"].(string)
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			if m := lookupMsg(itemID, upIdx, hasUpIdx); m != nil {
				part, _ := payload["part"].(map[string]any)
				pt, _ := part["type"].(string)
				if pt == "" || pt == "output_text" || pt == "text" {
					fallbackText, _ := part["text"].(string)
					if err := finalizeMsgFilter(m, fallbackText); err != nil {
						return err
					}
					if m.emittedText.Len() == 0 && len(m.recoveredCalls) > 0 && !m.partEmitted {
						continue
					}
					if err := ensureMsgTextPartAdded(m); err != nil {
						return err
					}
					if !m.textDoneEmitted {
						ci := m.textContentIdx
						if ci == nil {
							ci = 0
						}
						m.textDoneEmitted = true
						if err := emitter.emit("response.output_text.done", map[string]any{
							"type":          "response.output_text.done",
							"item_id":       m.itemID,
							"output_index":  m.downOutIdx,
							"content_index": ci,
							"text":          m.emittedText.String(),
						}); err != nil {
							return err
						}
					}
					if part != nil {
						part["text"] = m.emittedText.String()
					}
					payload["output_index"] = m.downOutIdx
					m.partDoneEmitted = true
					if err := emitter.emit(ev.Event, payload); err != nil {
						return err
					}
					continue
				}
				if err := ensureMsgAdded(m); err != nil {
					return err
				}
				payload["output_index"] = m.downOutIdx
				if err := emitter.emit(ev.Event, payload); err != nil {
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
				switch tracker.kind {
				case toolbridge.CallKindWrappedCustom:
					tracker.argsBuf.WriteString(delta)
					if extracted := tracker.extractor.Feed(delta); extracted != "" {
						tracker.emittedAnyDelta = true
						customEv := map[string]any{
							"type":         "response.custom_tool_call_input.delta",
							"item_id":      tracker.itemID,
							"output_index": tracker.downOutIdx,
							"delta":        extracted,
						}
						if tracker.callID != "" {
							customEv["call_id"] = tracker.callID
						}
						if err := emitter.emit("response.custom_tool_call_input.delta", customEv); err != nil {
							return err
						}
					}
					continue
				case toolbridge.CallKindBuiltinApplyPatch, toolbridge.CallKindLocalShell, toolbridge.CallKindShell, toolbridge.CallKindToolSearch:
					tracker.argsBuf.WriteString(delta)
					continue
				case toolbridge.CallKindNamespaceFunc:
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

		case "response.function_call_arguments.done":
			itemID, _ := payload["item_id"].(string)
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			fullArgs, _ := payload["arguments"].(string)
			if fullArgs != "" {
				fullArgs = toolbridge.RepairFunctionCallArguments(fullArgs)
				payload["arguments"] = fullArgs
			}
			if tracker := lookupTool(itemID, upIdx, hasUpIdx); tracker != nil {
				if fullArgs == "" {
					fullArgs = toolbridge.RepairFunctionCallArguments(tracker.argsBuf.String())
				}
				switch tracker.kind {
				case toolbridge.CallKindWrappedCustom:
					rawInput := toolbridge.ExtractWrappedCustomInput(fullArgs)
					if !tracker.emittedAnyDelta && rawInput != "" {
						deltaEv := map[string]any{
							"type":         "response.custom_tool_call_input.delta",
							"item_id":      tracker.itemID,
							"output_index": tracker.downOutIdx,
							"delta":        rawInput,
						}
						if tracker.callID != "" {
							deltaEv["call_id"] = tracker.callID
						}
						if err := emitter.emit("response.custom_tool_call_input.delta", deltaEv); err != nil {
							return err
						}
					}
					doneEv := map[string]any{
						"type":         "response.custom_tool_call_input.done",
						"item_id":      tracker.itemID,
						"output_index": tracker.downOutIdx,
						"input":        rawInput,
					}
					if tracker.callID != "" {
						doneEv["call_id"] = tracker.callID
					}
					if err := emitter.emit("response.custom_tool_call_input.done", doneEv); err != nil {
						return err
					}
					continue
				case toolbridge.CallKindBuiltinApplyPatch, toolbridge.CallKindLocalShell, toolbridge.CallKindShell, toolbridge.CallKindToolSearch:
					if tracker.argsBuf.Len() == 0 && fullArgs != "" {
						tracker.argsBuf.WriteString(fullArgs)
					}
					continue
				case toolbridge.CallKindNamespaceFunc:
					payload["item_id"] = tracker.itemID
					payload["output_index"] = tracker.downOutIdx
					if _, hasName := payload["name"]; hasName && tracker.origName != "" {
						payload["name"] = tracker.origName
					}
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

		case "response.custom_tool_call_input.done":
			if inp, ok := payload["input"].(string); ok && inp != "" {
				payload["input"] = toolbridge.SanitizeLeakedDSMLTail(inp)
			}
			remapPayloadOutIdx(payload)
			if err := emitter.emit(ev.Event, payload); err != nil {
				return err
			}

		case "response.output_item.done":
			upIdx, hasUpIdx := dsIntVal(payload["output_index"])
			if item, ok := payload["item"].(map[string]any); ok && item != nil {
				iType, _ := item["type"].(string)
				itemID, _ := item["id"].(string)
				upstreamDoneItems = append(upstreamDoneItems, dsCloneMap(item))
				if iType == "message" {
					if msgText := dsExtractMessageOutputText(item); msgText != "" && (upstreamTextDiag.Len() == 0 || (strings.Contains(msgText, "DSML") && !strings.Contains(upstreamTextDiag.String(), "DSML"))) {
						recordUpstreamText(msgText)
					}
				}

				if iType == "message" && recoverDSML {
					m := lookupMsg(itemID, upIdx, hasUpIdx)
					removeMsg(m)
					if m == nil {
						if itemID == "" {
							itemID = newID("msg")
							item["id"] = itemID
						}
						m = &dsActiveStreamMessage{
							itemID:      itemID,
							upOutIdx:    upIdx,
							hasUpOutIdx: hasUpIdx,
							filter:      toolbridge.NewDSMLStreamFilter(tr.allowedToolNames, tr.toolMeta),
						}
					}
					if err := finalizeMsgFilter(m, dsExtractMessageOutputText(item)); err != nil {
						return err
					}

					if len(m.recoveredCalls) > 0 {
						sawRecoveredDSML = true
						dsSetMessageOutputText(item, m.emittedText.String())
						if item["phase"] == "final_answer" {
							item["phase"] = "commentary"
						}
					}

					shouldEmitMsg := m.itemEmitted || len(m.recoveredCalls) == 0 || dsMessageHasNonTextParts(item)
					if shouldEmitMsg {
						if err := ensureMsgAdded(m); err != nil {
							return err
						}
						if m.partEmitted && !m.textDoneEmitted {
							ci := m.textContentIdx
							if ci == nil {
								ci = 0
							}
							m.textDoneEmitted = true
							if err := emitter.emit("response.output_text.done", map[string]any{
								"type":          "response.output_text.done",
								"item_id":       m.itemID,
								"output_index":  m.downOutIdx,
								"content_index": ci,
								"text":          m.emittedText.String(),
							}); err != nil {
								return err
							}
						}
						if m.partEmitted && !m.partDoneEmitted {
							ci := m.textContentIdx
							if ci == nil {
								ci = 0
							}
							m.partDoneEmitted = true
							if err := emitter.emit("response.content_part.done", map[string]any{
								"type":          "response.content_part.done",
								"item_id":       m.itemID,
								"output_index":  m.downOutIdx,
								"content_index": ci,
								"part": map[string]any{
									"type":        "output_text",
									"text":        m.emittedText.String(),
									"annotations": []any{},
								},
							}); err != nil {
								return err
							}
						}
						rawItem := dsCloneMap(item)
						rawCompletedOutputs = append(rawCompletedOutputs, rawItem)
						rewrittenMsg := dsRewriteOutputItem(item, tr, cfg)
						payload["output_index"] = m.downOutIdx
						payload["item"] = rewrittenMsg
						finalRewrittenOutputs = append(finalRewrittenOutputs, dsCloneMap(rewrittenMsg))
						if err := emitter.emit(ev.Event, payload); err != nil {
							return err
						}
					}

					for _, call := range m.recoveredCalls {
						recoveredDSMLNames = append(recoveredDSMLNames, call.Name)
						rawCall := dsRecoveredRawItem(call, tr.toolMeta)
						rawCompletedOutputs = append(rawCompletedOutputs, rawCall)
						rewrittenCall := dsRewriteOutputItem(rawCall, tr, cfg)
						callOutIdx := allocOutIdx()
						if err := dsEmitSynthesizedToolCall(emitter, callOutIdx, rewrittenCall); err != nil {
							return err
						}
						finalRewrittenOutputs = append(finalRewrittenOutputs, dsCloneMap(rewrittenCall))
					}
					continue
				}

				tracker := lookupTool(itemID, upIdx, hasUpIdx)
				removeTool(tracker)

				if tracker != nil {
					if itemID == "" && tracker.itemID != "" {
						item["id"] = tracker.itemID
					}
					if cid, _ := item["call_id"].(string); cid == "" && tracker.callID != "" {
						item["call_id"] = tracker.callID
					}
					if tracker.argsBuf.Len() > 0 {
						if argsStr, _ := item["arguments"].(string); argsStr == "" {
							item["arguments"] = tracker.argsBuf.String()
						}
					}
				}
				if iType == "function_call" {
					if argsStr, _ := item["arguments"].(string); argsStr != "" {
						item["arguments"] = toolbridge.RepairFunctionCallArguments(argsStr)
					}
				} else if iType == "custom_tool_call" {
					if inp, _ := item["input"].(string); inp != "" {
						item["input"] = toolbridge.SanitizeLeakedDSMLTail(inp)
					}
				}

				rawItem := dsCloneMap(item)
				rawCompletedOutputs = append(rawCompletedOutputs, rawItem)
				if rawItem["type"] == "reasoning" {
					dsSaveReasoningItem(cfg.SessionStore, rawItem)
				}

				rewritten := dsRewriteOutputItem(item, tr, cfg)
				var downOutIdx int
				if tracker != nil && (tracker.kind == toolbridge.CallKindBuiltinApplyPatch ||
					tracker.kind == toolbridge.CallKindLocalShell ||
					tracker.kind == toolbridge.CallKindShell ||
					tracker.kind == toolbridge.CallKindToolSearch) {
					downOutIdx = allocOutIdx()
					addedItem := dsCloneMap(rewritten)
					addedItem["status"] = "in_progress"
					addedEv := map[string]any{
						"type":         "response.output_item.added",
						"output_index": downOutIdx,
						"item":         addedItem,
					}
					if err := emitter.emit("response.output_item.added", addedEv); err != nil {
						return err
					}
				} else if tracker != nil && tracker.hasDownOutIdx {
					downOutIdx = tracker.downOutIdx
				} else {
					downOutIdx = resolveOutIdx(upIdx, hasUpIdx)
				}
				payload["output_index"] = downOutIdx
				payload["item"] = rewritten
				finalRewrittenOutputs = append(finalRewrittenOutputs, dsCloneMap(rewritten))
			}
			if err := emitter.emit(ev.Event, payload); err != nil {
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

	if !savedSession && capturedRespID != "" && len(rawCompletedOutputs) > 0 {
		dsSaveTurnToStore(cfg.SessionStore, capturedRespID, tr, rawCompletedOutputs)
	}
	if logger != nil {
		rawText := upstreamTextDiag.String()
		dsmlSeen := strings.Contains(rawText, "DSML")
		logger.Printf("deepseek_responses_done: stream=true upstream_items=%s emitted_items=%s dsml_seen=%t dsml_recovered=%d lazy_msg=%d",
			dsSummarizeOutputItems(upstreamDoneItems), dsSummarizeOutputItems(finalRewrittenOutputs), dsmlSeen, len(recoveredDSMLNames), lazyMsgInits)
		if dsmlSeen {
			dsLogDSMLDiagnostic(logger, "deepseek_responses_dsml", recoverDSML, tr, rawText, recoveredDSMLNames)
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

func dsSetMessageOutputText(item map[string]any, cleanText string) {
	switch c := item["content"].(type) {
	case string:
		if cleanText != "" {
			item["content"] = []any{map[string]any{"type": "output_text", "text": cleanText, "annotations": []any{}}}
		} else {
			item["content"] = []any{}
		}
	case []any:
		out := make([]any, 0, len(c))
		setFirst := false
		for _, el := range c {
			pm, ok := el.(map[string]any)
			if !ok || pm == nil {
				out = append(out, el)
				continue
			}
			pt, _ := pm["type"].(string)
			if pt == "output_text" || pt == "text" {
				if !setFirst {
					setFirst = true
					pm["text"] = cleanText
					anns, _ := pm["annotations"].([]any)
					if cleanText != "" || len(anns) > 0 {
						out = append(out, pm)
					}
				}
				continue
			}
			out = append(out, pm)
		}
		item["content"] = out
	}
}

func dsMessageHasNonTextParts(item map[string]any) bool {
	parts, ok := item["content"].([]any)
	if !ok {
		return false
	}
	for _, el := range parts {
		pm, ok := el.(map[string]any)
		if !ok || pm == nil {
			continue
		}
		pt, _ := pm["type"].(string)
		if pt != "" && pt != "output_text" && pt != "text" {
			return true
		}
	}
	return false
}

func dsRewriteResponseObject(respObj map[string]any, tr *dsTransformedRequest, cfg DeepSeekConfig) {
	if respObj == nil || tr == nil {
		return
	}
	if cfg.RestoreResponseModel && tr.originalModel != "" {
		respObj["model"] = tr.originalModel
	}
	if tr.originalPrevRespID != "" {
		respObj["previous_response_id"] = tr.originalPrevRespID
	}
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

func dsSaveReasoningItem(sessStore *toolbridge.SessionStore, rawItem map[string]any) string {
	if sessStore == nil || rawItem == nil {
		return ""
	}
	rid, _ := rawItem["id"].(string)
	if rid == "" {
		rid = newID("rs")
		rawItem["id"] = rid
	}
	encToken := "r2c_rs_" + rid
	sessStore.SaveReasoning(rid, rawItem)
	sessStore.SaveReasoning(encToken, rawItem)
	return encToken
}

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
		if mirrorReasoning && len(texts) > 0 {
			cp["summary"] = []any{
				map[string]any{"type": "summary_text", "text": strings.Join(texts, "\n")},
			}
		} else if sum, ok := cp["summary"].([]any); !ok || sum == nil {
			// Codex ResponseItem::Reasoning requires a non-null JSON array for summary.
			cp["summary"] = []any{}
		}
		if wantsEncrypted && hasReasoningText && cfg.SessionStore != nil {
			if _, hasEnc := cp["encrypted_content"]; !hasEnc {
				encToken := dsSaveReasoningItem(cfg.SessionStore, dsCloneMap(item))
				if encToken != "" {
					if cp["id"] == nil || cp["id"] == "" {
						cp["id"] = strings.TrimPrefix(encToken, "r2c_rs_")
					}
					cp["encrypted_content"] = encToken
				}
			}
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
		if inp, _ := cp["input"].(string); inp != "" {
			cp["input"] = toolbridge.SanitizeLeakedDSMLTail(inp)
		}
		if meta != nil {
			if name, _ := cp["name"].(string); name != "" {
				if orig, ok := meta.RenamedFuncs[name]; ok && orig != "" {
					cp["name"] = orig
				}
			}
		}
		return cp
	}

	if iType != "function_call" {
		return cp
	}

	if argsStr, _ := cp["arguments"].(string); argsStr != "" {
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
	if sessStore == nil || tr == nil {
		return
	}
	for _, it := range rawOutputs {
		if it["type"] == "reasoning" {
			dsSaveReasoningItem(sessStore, it)
		}
	}
	if respID == "" {
		return
	}
	history := make([]map[string]any, 0, len(tr.normalizedInputs)+len(rawOutputs))
	history = append(history, tr.normalizedInputs...)
	history = append(history, rawOutputs...)
	sessStore.SaveSession(&toolbridge.SessionSnapshot{
		ResponseID:       respID,
		Instructions:     tr.instructions,
		HistoryItems:     history,
		EffectiveTools:   tr.effectiveTools,
		ToolMeta:         tr.toolMeta,
		AllowedToolNames: tr.allowedToolNames,
	})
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
