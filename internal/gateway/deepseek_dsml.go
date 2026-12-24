package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strings"

	"github.com/lieyan/responses2chat/internal/toolbridge"
)

func dsLogEndpointDSML(logger *log.Logger, prefix string, recoverEnabled, toolChoiceNone bool, allowed map[string]bool, rawText string, recoveredNames []string) {
	if logger == nil || !strings.Contains(rawText, "DSML") {
		return
	}
	if len(recoveredNames) > 0 {
		logger.Printf("%s: status=recovered count=%d tools=[%s]", prefix, len(recoveredNames), strings.Join(recoveredNames, ","))
		return
	}
	diag := toolbridge.DiagnoseDSML(rawText, allowed, nil)
	logger.Printf("%s: status=LEAKED recover_enabled=%t tc_none=%t allowed_count=%d allowed=%s reason=%s unallowed=%s tags=%d invokes=[%s] tag_ascii=%s",
		prefix, recoverEnabled, toolChoiceNone, len(allowed), dsSummarizeAllowedTools(allowed),
		diag.Reason, logField(diag.UnallowedName), diag.TagsMatched, strings.Join(diag.InvokeNames, ","), diag.TagSample)
}

func dsRewriteChatNonStreamResponse(
	raw []byte,
	origModel string,
	restoreModel bool,
	allowedTools map[string]bool,
	toolChoiceNone bool,
	logger *log.Logger,
) []byte {
	obj, err := decodeJSONObject(bytes.NewReader(raw))
	if err != nil {
		return raw
	}
	changed := false
	if restoreModel && origModel != "" {
		if _, ok := obj["model"]; ok {
			obj["model"] = origModel
			changed = true
		}
	}
	recoverEnabled := !toolChoiceNone && len(allowedTools) > 0
	var rawTextDiag strings.Builder
	var recoveredNames []string
	if choices, ok := obj["choices"].([]any); ok && len(choices) > 0 {
		for _, rawChoice := range choices {
			choice, ok := rawChoice.(map[string]any)
			if !ok || choice == nil {
				continue
			}
			msg, ok := choice["message"].(map[string]any)
			if !ok || msg == nil {
				continue
			}
			content, ok := msg["content"].(string)
			if !ok || content == "" {
				continue
			}
			if rawTextDiag.Len() < maxDSMLDiagTextBytes {
				rawTextDiag.WriteString(content)
			}
			if !recoverEnabled {
				continue
			}
			clean, calls := toolbridge.ExtractDSML(content, allowedTools, nil)
			if len(calls) == 0 {
				continue
			}
			changed = true
			if clean == "" {
				msg["content"] = nil
			} else {
				msg["content"] = clean
			}
			existing, _ := msg["tool_calls"].([]any)
			for _, c := range calls {
				recoveredNames = append(recoveredNames, c.Name)
				existing = append(existing, map[string]any{
					"id":   newID("call"),
					"type": "function",
					"function": map[string]any{
						"name":      c.Name,
						"arguments": c.Arguments,
					},
				})
			}
			msg["tool_calls"] = existing
			if fr, _ := choice["finish_reason"].(string); fr == "" || fr == "stop" {
				choice["finish_reason"] = "tool_calls"
			}
		}
	}
	dsLogEndpointDSML(logger, "deepseek_chat_dsml", recoverEnabled, toolChoiceNone, allowedTools, rawTextDiag.String(), recoveredNames)
	if !changed {
		return raw
	}
	out, err := marshalJSONNoEscape(obj)
	if err != nil {
		return raw
	}
	return out
}

func streamRewriteDeepSeekChat(
	w http.ResponseWriter,
	upstreamBody io.Reader,
	origModel string,
	restoreModel bool,
	allowedTools map[string]bool,
	toolChoiceNone bool,
	maxEventBytes int64,
	logger *log.Logger,
) error {
	flusher, _ := w.(http.Flusher)
	reader := newSSEFrameReader(upstreamBody, maxEventBytes)

	recoverDSML := !toolChoiceNone && len(allowedTools) > 0
	var filter *toolbridge.DSMLStreamFilter
	if recoverDSML {
		filter = toolbridge.NewDSMLStreamFilter(allowedTools, nil)
	}
	filterFinished := false
	nextToolIdx := 0
	var rawTextDiag strings.Builder
	var recoveredNames []string
	defer func() {
		dsLogEndpointDSML(logger, "deepseek_chat_dsml", recoverDSML, toolChoiceNone, allowedTools, rawTextDiag.String(), recoveredNames)
	}()

	var lastID string
	var lastCreated any
	var lastModel string

	emitSyntheticChunk := func(delta map[string]any, finishReason any) error {
		model := lastModel
		if restoreModel && origModel != "" {
			model = origModel
		}
		chunk := map[string]any{
			"id":      lastID,
			"object":  "chat.completion.chunk",
			"created": lastCreated,
			"model":   model,
			"choices": []any{
				map[string]any{
					"index":         0,
					"delta":         delta,
					"finish_reason": finishReason,
				},
			},
		}
		b, err := marshalJSONNoEscape(chunk)
		if err != nil {
			return err
		}
		return writeSSEFrame(w, flusher, sseFrame{Data: string(b)})
	}

	flushFilter := func(emitFinishIfRecovered bool) (bool, error) {
		if !recoverDSML || filterFinished {
			return false, nil
		}
		filterFinished = true
		tail, calls := filter.Finish()
		if tail != "" {
			if err := emitSyntheticChunk(map[string]any{"content": tail}, nil); err != nil {
				return false, err
			}
		}
		if len(calls) > 0 {
			tc := make([]any, 0, len(calls))
			for _, c := range calls {
				recoveredNames = append(recoveredNames, c.Name)
				tc = append(tc, map[string]any{
					"index": nextToolIdx,
					"id":    newID("call"),
					"type":  "function",
					"function": map[string]any{
						"name":      c.Name,
						"arguments": c.Arguments,
					},
				})
				nextToolIdx++
			}
			if err := emitSyntheticChunk(map[string]any{"tool_calls": tc}, nil); err != nil {
				return false, err
			}
			if emitFinishIfRecovered {
				if err := emitSyntheticChunk(map[string]any{}, "tool_calls"); err != nil {
					return false, err
				}
			}
			return true, nil
		}
		return false, nil
	}

	for {
		ev, err := reader.Next()
		if err != nil {
			if err == io.EOF {
				_, _ = flushFilter(true)
				return nil
			}
			return err
		}

		trimmed := strings.TrimSpace(ev.Data)
		if trimmed == "" {
			if writeErr := writeSSEFrame(w, flusher, ev); writeErr != nil {
				return writeErr
			}
			continue
		}
		if trimmed == "[DONE]" {
			if _, fErr := flushFilter(true); fErr != nil {
				return fErr
			}
			if writeErr := writeSSEFrame(w, flusher, ev); writeErr != nil {
				return writeErr
			}
			continue
		}

		if !recoverDSML {
			if obj, jErr := decodeJSONObject(strings.NewReader(trimmed)); jErr == nil {
				if choices, ok := obj["choices"].([]any); ok {
					for _, rawChoice := range choices {
						if choice, ok := rawChoice.(map[string]any); ok {
							if delta, ok := choice["delta"].(map[string]any); ok {
								if content, ok := delta["content"].(string); ok && content != "" && rawTextDiag.Len() < maxDSMLDiagTextBytes {
									rawTextDiag.WriteString(content)
								}
							}
						}
					}
				}
			}
			if restoreModel && origModel != "" {
				ev.Data = string(dsRewriteTopLevelModel([]byte(trimmed), origModel))
			}
			if writeErr := writeSSEFrame(w, flusher, ev); writeErr != nil {
				return writeErr
			}
			continue
		}

		obj, jErr := decodeJSONObject(strings.NewReader(trimmed))
		if jErr != nil {
			if writeErr := writeSSEFrame(w, flusher, ev); writeErr != nil {
				return writeErr
			}
			continue
		}
		if id, _ := obj["id"].(string); id != "" {
			lastID = id
		}
		if cr, ok := obj["created"]; ok && cr != nil {
			lastCreated = cr
		}
		if m, _ := obj["model"].(string); m != "" {
			lastModel = m
		}
		if restoreModel && origModel != "" {
			if _, ok := obj["model"]; ok {
				obj["model"] = origModel
			}
		}

		suppressChunk := false
		if choices, ok := obj["choices"].([]any); ok && len(choices) > 0 {
			for _, rawChoice := range choices {
				choice, ok := rawChoice.(map[string]any)
				if !ok || choice == nil {
					continue
				}
				if idx, ok := dsIntVal(choice["index"]); ok && idx != 0 {
					continue
				}
				delta, _ := choice["delta"].(map[string]any)
				if delta != nil {
					if rawTCs, ok := delta["tool_calls"].([]any); ok {
						for _, rtc := range rawTCs {
							if tcm, ok := rtc.(map[string]any); ok {
								if ti, ok := dsIntVal(tcm["index"]); ok && ti+1 > nextToolIdx {
									nextToolIdx = ti + 1
								}
							}
						}
					}
					if content, ok := delta["content"].(string); ok && content != "" {
						if rawTextDiag.Len() < maxDSMLDiagTextBytes {
							rawTextDiag.WriteString(content)
						}
						safe := filter.Feed(content)
						if safe == "" {
							delete(delta, "content")
							if len(delta) == 0 && choice["finish_reason"] == nil && obj["usage"] == nil {
								suppressChunk = true
							}
						} else {
							delta["content"] = safe
						}
					}
				}
				if fr, ok := choice["finish_reason"].(string); ok && fr != "" {
					recovered, fErr := flushFilter(false)
					if fErr != nil {
						return fErr
					}
					if recovered && fr == "stop" {
						choice["finish_reason"] = "tool_calls"
					}
				}
			}
		}

		if suppressChunk {
			continue
		}
		b, mErr := marshalJSONNoEscape(obj)
		if mErr != nil {
			return mErr
		}
		ev.Data = string(b)
		if writeErr := writeSSEFrame(w, flusher, ev); writeErr != nil {
			return writeErr
		}
	}
}

func dsRewriteMessagesNonStreamResponse(
	raw []byte,
	origModel string,
	restoreModel bool,
	allowedTools map[string]bool,
	toolChoiceNone bool,
	logger *log.Logger,
) []byte {
	obj, err := decodeJSONObject(bytes.NewReader(raw))
	if err != nil {
		return raw
	}
	changed := false
	if restoreModel && origModel != "" {
		if _, ok := obj["model"]; ok {
			obj["model"] = origModel
			changed = true
		}
	}
	recoverEnabled := !toolChoiceNone && len(allowedTools) > 0
	var rawTextDiag strings.Builder
	var recoveredNames []string
	if rawContent, ok := obj["content"].([]any); ok && len(rawContent) > 0 {
		outContent := make([]any, 0, len(rawContent))
		recoveredAny := false
		for _, el := range rawContent {
			blk, ok := el.(map[string]any)
			if !ok || blk == nil || blk["type"] != "text" {
				outContent = append(outContent, el)
				continue
			}
			text, _ := blk["text"].(string)
			if text != "" && rawTextDiag.Len() < maxDSMLDiagTextBytes {
				rawTextDiag.WriteString(text)
			}
			if !recoverEnabled {
				outContent = append(outContent, el)
				continue
			}
			clean, calls := toolbridge.ExtractDSML(text, allowedTools, nil)
			if len(calls) == 0 {
				outContent = append(outContent, el)
				continue
			}
			recoveredAny = true
			changed = true
			if clean != "" {
				blk["text"] = clean
				outContent = append(outContent, blk)
			}
			for _, c := range calls {
				recoveredNames = append(recoveredNames, c.Name)
				outContent = append(outContent, map[string]any{
					"type":  "tool_use",
					"id":    newID("toolu"),
					"name":  c.Name,
					"input": dsParseJSONObjOrEmpty(c.Arguments),
				})
			}
		}
		if recoveredAny {
			obj["content"] = outContent
			if sr, _ := obj["stop_reason"].(string); sr == "" || sr == "end_turn" {
				obj["stop_reason"] = "tool_use"
			}
		}
	}
	dsLogEndpointDSML(logger, "deepseek_messages_dsml", recoverEnabled, toolChoiceNone, allowedTools, rawTextDiag.String(), recoveredNames)
	if !changed {
		return raw
	}
	out, err := marshalJSONNoEscape(obj)
	if err != nil {
		return raw
	}
	return out
}

func dsParseJSONObjOrEmpty(raw string) map[string]any {
	var m map[string]any
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&m); err == nil && m != nil {
		return m
	}
	return map[string]any{}
}

type dsAnthropicTextBlock struct {
	upIdx       int
	downIdx     int
	hasDownIdx  bool
	startObj    map[string]any
	started     bool
	filter      *toolbridge.DSMLStreamFilter
	emittedText bool
}

func streamRewriteDeepSeekMessages(
	w http.ResponseWriter,
	upstreamBody io.Reader,
	origModel string,
	restoreModel bool,
	allowedTools map[string]bool,
	toolChoiceNone bool,
	maxEventBytes int64,
	logger *log.Logger,
) error {
	flusher, _ := w.(http.Flusher)
	reader := newSSEFrameReader(upstreamBody, maxEventBytes)

	recoverDSML := !toolChoiceNone && len(allowedTools) > 0
	nextBlockIdx := 0
	upToDownIdx := make(map[int]int)
	activeTextBlocks := make(map[int]*dsAnthropicTextBlock)
	sawRecoveredDSML := false
	var rawTextDiag strings.Builder
	var recoveredNames []string
	defer func() {
		dsLogEndpointDSML(logger, "deepseek_messages_dsml", recoverDSML, toolChoiceNone, allowedTools, rawTextDiag.String(), recoveredNames)
	}()

	allocBlockIdx := func() int {
		idx := nextBlockIdx
		nextBlockIdx++
		return idx
	}

	emitJSON := func(eventName string, payload map[string]any) error {
		b, err := marshalJSONNoEscape(payload)
		if err != nil {
			return err
		}
		if eventName == "" {
			eventName, _ = payload["type"].(string)
		}
		return writeSSEFrame(w, flusher, sseFrame{Event: eventName, Data: string(b)})
	}

	ensureTextBlockStarted := func(tb *dsAnthropicTextBlock) error {
		if tb.started {
			return nil
		}
		if !tb.hasDownIdx {
			tb.downIdx = allocBlockIdx()
			tb.hasDownIdx = true
			upToDownIdx[tb.upIdx] = tb.downIdx
		}
		tb.startObj["index"] = tb.downIdx
		tb.started = true
		return emitJSON("content_block_start", tb.startObj)
	}

	for {
		ev, err := reader.Next()
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}

		trimmed := strings.TrimSpace(ev.Data)
		if trimmed == "" {
			if writeErr := writeSSEFrame(w, flusher, ev); writeErr != nil {
				return writeErr
			}
			continue
		}

		obj, jErr := decodeJSONObject(strings.NewReader(trimmed))
		if jErr != nil {
			if writeErr := writeSSEFrame(w, flusher, ev); writeErr != nil {
				return writeErr
			}
			continue
		}

		evType, _ := obj["type"].(string)
		if evType == "" {
			evType = ev.Event
		}

		switch evType {
		case "message_start":
			if restoreModel && origModel != "" {
				if msg, ok := obj["message"].(map[string]any); ok {
					msg["model"] = origModel
				}
			}
			if err := emitJSON(ev.Event, obj); err != nil {
				return err
			}

		case "content_block_start":
			upIdx, hasUpIdx := dsIntVal(obj["index"])
			if recoverDSML && hasUpIdx {
				if cb, ok := obj["content_block"].(map[string]any); ok && cb["type"] == "text" {
					tb := &dsAnthropicTextBlock{
						upIdx:    upIdx,
						startObj: obj,
						filter:   toolbridge.NewDSMLStreamFilter(allowedTools, nil),
					}
					if initText, _ := cb["text"].(string); initText != "" {
						cb["text"] = ""
						if safe := tb.filter.Feed(initText); safe != "" {
							cb["text"] = safe
							tb.emittedText = true
							if err := ensureTextBlockStarted(tb); err != nil {
								return err
							}
						}
					}
					activeTextBlocks[upIdx] = tb
					continue
				}
			}
			if hasUpIdx {
				downIdx := allocBlockIdx()
				upToDownIdx[upIdx] = downIdx
				obj["index"] = downIdx
			}
			if err := emitJSON(ev.Event, obj); err != nil {
				return err
			}

		case "content_block_delta":
			upIdx, hasUpIdx := dsIntVal(obj["index"])
			if delta, ok := obj["delta"].(map[string]any); ok && delta["type"] == "text_delta" {
				if text, _ := delta["text"].(string); text != "" && rawTextDiag.Len() < maxDSMLDiagTextBytes {
					rawTextDiag.WriteString(text)
				}
			}
			if recoverDSML && hasUpIdx {
				if tb, ok := activeTextBlocks[upIdx]; ok {
					if delta, ok := obj["delta"].(map[string]any); ok && delta["type"] == "text_delta" {
						text, _ := delta["text"].(string)
						safe := tb.filter.Feed(text)
						if safe != "" {
							if err := ensureTextBlockStarted(tb); err != nil {
								return err
							}
							tb.emittedText = true
							obj["index"] = tb.downIdx
							delta["text"] = safe
							if err := emitJSON(ev.Event, obj); err != nil {
								return err
							}
						}
						continue
					}
				}
			}
			if hasUpIdx {
				if mapped, found := upToDownIdx[upIdx]; found {
					obj["index"] = mapped
				}
			}
			if err := emitJSON(ev.Event, obj); err != nil {
				return err
			}

		case "content_block_stop":
			upIdx, hasUpIdx := dsIntVal(obj["index"])
			if recoverDSML && hasUpIdx {
				if tb, ok := activeTextBlocks[upIdx]; ok {
					delete(activeTextBlocks, upIdx)
					tail, calls := tb.filter.Finish()
					if tail != "" {
						if err := ensureTextBlockStarted(tb); err != nil {
							return err
						}
						tb.emittedText = true
						if err := emitJSON("content_block_delta", map[string]any{
							"type":  "content_block_delta",
							"index": tb.downIdx,
							"delta": map[string]any{"type": "text_delta", "text": tail},
						}); err != nil {
							return err
						}
					}
					if tb.started || len(calls) == 0 {
						if err := ensureTextBlockStarted(tb); err != nil {
							return err
						}
						obj["index"] = tb.downIdx
						if err := emitJSON(ev.Event, obj); err != nil {
							return err
						}
					}
					for _, c := range calls {
						sawRecoveredDSML = true
						recoveredNames = append(recoveredNames, c.Name)
						tuIdx := allocBlockIdx()
						if err := emitJSON("content_block_start", map[string]any{
							"type":  "content_block_start",
							"index": tuIdx,
							"content_block": map[string]any{
								"type":  "tool_use",
								"id":    newID("toolu"),
								"name":  c.Name,
								"input": map[string]any{},
							},
						}); err != nil {
							return err
						}
						if err := emitJSON("content_block_delta", map[string]any{
							"type":  "content_block_delta",
							"index": tuIdx,
							"delta": map[string]any{
								"type":         "input_json_delta",
								"partial_json": c.Arguments,
							},
						}); err != nil {
							return err
						}
						if err := emitJSON("content_block_stop", map[string]any{
							"type":  "content_block_stop",
							"index": tuIdx,
						}); err != nil {
							return err
						}
					}
					continue
				}
			}
			if hasUpIdx {
				if mapped, found := upToDownIdx[upIdx]; found {
					obj["index"] = mapped
				}
			}
			if err := emitJSON(ev.Event, obj); err != nil {
				return err
			}

		case "message_delta":
			if sawRecoveredDSML {
				if delta, ok := obj["delta"].(map[string]any); ok {
					if sr, _ := delta["stop_reason"].(string); sr == "" || sr == "end_turn" {
						delta["stop_reason"] = "tool_use"
					}
				}
			}
			if err := emitJSON(ev.Event, obj); err != nil {
				return err
			}

		default:
			if err := emitJSON(ev.Event, obj); err != nil {
				return err
			}
		}
	}
}
