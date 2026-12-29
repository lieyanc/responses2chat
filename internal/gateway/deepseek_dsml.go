package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/lieyan/responses2chat/internal/toolbridge"
)

// dsRelayTools keeps structured call translation independent of the optional
// text recovery used by the Chat and Messages relays.
type dsRelayTools struct {
	allowed map[string]bool
	none    bool
	meta    *toolbridge.ToolMeta
}

func newDSRelayTools(disableDSML bool) dsRelayTools {
	meta := toolbridge.NewToolMeta()
	meta.DisableDSML = disableDSML
	return dsRelayTools{allowed: make(map[string]bool), meta: meta}
}

func (t dsRelayTools) restrictTo(name string) {
	declared := t.allowed[name]
	clear(t.allowed)
	if declared {
		t.allowed[name] = true
	}
}

func (t dsRelayTools) recoverDSML() bool {
	return (t.meta == nil || !t.meta.DisableDSML) && !t.none && len(t.allowed) > 0
}

func (t dsRelayTools) logDSML(logger *log.Logger, prefix, rawText string, recoveredNames []string) {
	if logger == nil || (t.meta != nil && t.meta.DisableDSML) || !strings.Contains(rawText, "DSML") {
		return
	}
	if len(recoveredNames) > 0 {
		logger.Printf("%s: status=recovered count=%d tools=[%s]", prefix, len(recoveredNames), strings.Join(recoveredNames, ","))
		return
	}
	diag := toolbridge.DiagnoseDSML(rawText, t.allowed, t.meta)
	logger.Printf("%s: status=LEAKED recover_enabled=%t tc_none=%t allowed_count=%d allowed=%s reason=%s unallowed=%s tags=%d invokes=[%s] tag_ascii=%s",
		prefix, t.recoverDSML(), t.none, len(t.allowed), dsSummarizeAllowedTools(t.allowed),
		diag.Reason, logField(diag.UnallowedName), diag.TagsMatched, strings.Join(diag.InvokeNames, ","), diag.TagSample)
}

func (t dsRelayTools) restoreChatCall(call map[string]any) bool {
	fn, ok := object(call["function"])
	if !ok || !t.meta.WrappedCustomTools[stringValue(fn["name"])] {
		return false
	}
	call["type"] = "custom"
	call["custom"] = map[string]any{"name": fn["name"], "input": t.meta.CustomInput(stringValue(fn["arguments"]))}
	delete(call, "function")
	return true
}

func (t dsRelayTools) recoveredChatCall(c toolbridge.DSMLCall) map[string]any {
	call := map[string]any{
		"id": newID("call"), "type": "function",
		"function": map[string]any{"name": c.Name, "arguments": c.Arguments},
	}
	t.restoreChatCall(call)
	return call
}

func dsRewriteChatNonStreamResponse(
	raw []byte,
	origModel string,
	restoreModel bool,
	tools dsRelayTools,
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
	recoverEnabled := tools.recoverDSML()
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
			existing, _ := msg["tool_calls"].([]any)
			for _, rawCall := range existing {
				call, _ := object(rawCall)
				if tools.restoreChatCall(call) {
					changed = true
				}
			}
			content, ok := msg["content"].(string)
			if !ok || content == "" {
				continue
			}
			if !tools.meta.DisableDSML && rawTextDiag.Len() < maxDSMLDiagTextBytes {
				rawTextDiag.WriteString(content)
			}
			if !recoverEnabled {
				continue
			}
			clean, calls := toolbridge.ExtractDSML(content, tools.allowed, tools.meta)
			if len(calls) == 0 {
				continue
			}
			changed = true
			if clean == "" {
				msg["content"] = nil
			} else {
				msg["content"] = clean
			}
			for _, c := range calls {
				recoveredNames = append(recoveredNames, c.Name)
				existing = append(existing, tools.recoveredChatCall(c))
			}
			msg["tool_calls"] = existing
			if fr, _ := choice["finish_reason"].(string); fr == "" || fr == "stop" {
				choice["finish_reason"] = "tool_calls"
			}
		}
	}
	tools.logDSML(logger, "deepseek_chat_dsml", rawTextDiag.String(), recoveredNames)
	if !changed {
		return raw
	}
	out, err := marshalJSONNoEscape(obj)
	if err != nil {
		return raw
	}
	return out
}

type dsPendingChatCall struct {
	call map[string]any
	name string
	args strings.Builder
}

type dsChatChoiceStream struct {
	filter      *toolbridge.DSMLStreamFilter
	nextToolIdx int
	pending     map[int]*dsPendingChatCall
}

// Buffer only calls that could be wrapped custom tools. Their name and
// JSON-escaped input can both be split across chunks.
func (s *dsChatChoiceStream) toolDeltas(tools dsRelayTools, raw []any) []any {
	out := raw[:0]
	for i, value := range raw {
		call, ok := object(value)
		idx, hasIdx := dsIntVal(call["index"])
		if !hasIdx {
			idx = i
		}
		s.nextToolIdx = max(s.nextToolIdx, idx+1)
		if !ok || len(tools.meta.WrappedCustomTools) == 0 || call["type"] == "custom" {
			out = append(out, value)
			continue
		}
		fn, _ := object(call["function"])
		name := stringValue(fn["name"])
		p, seen := s.pending[idx]
		if !seen {
			p = &dsPendingChatCall{call: call}
			s.pending[idx] = p
		}
		if p == nil { // already identified as an ordinary function
			out = append(out, value)
			continue
		}
		p.name += name
		p.args.WriteString(stringValue(fn["arguments"]))
		if id := stringValue(call["id"]); id != "" {
			p.call["id"] = id
		}
		possibleCustom := false
		for custom := range tools.meta.WrappedCustomTools {
			if strings.HasPrefix(custom, p.name) {
				possibleCustom = true
				break
			}
		}
		if !possibleCustom {
			s.pending[idx] = nil
			out = append(out, p.complete(tools))
		}
	}
	return out
}

func (p *dsPendingChatCall) complete(tools dsRelayTools) map[string]any {
	p.call["type"] = "function"
	p.call["function"] = map[string]any{"name": p.name, "arguments": p.args.String()}
	tools.restoreChatCall(p.call)
	return p.call
}

func (s *dsChatChoiceStream) finish(tools dsRelayTools, delta map[string]any, names *[]string) bool {
	calls, _ := delta["tool_calls"].([]any)
	for _, idx := range slices.Sorted(maps.Keys(s.pending)) {
		if p := s.pending[idx]; p != nil {
			calls = append(calls, p.complete(tools))
		}
	}
	if s.filter != nil {
		tail, recovered := s.filter.Finish()
		if tail != "" {
			delta["content"] = stringValue(delta["content"]) + tail
		}
		for _, c := range recovered {
			*names = append(*names, c.Name)
			call := tools.recoveredChatCall(c)
			call["index"] = s.nextToolIdx
			s.nextToolIdx++
			calls = append(calls, call)
		}
	}
	if len(calls) > 0 {
		delta["tool_calls"] = calls
		return true
	}
	return false
}

func streamRewriteDeepSeekChat(
	w http.ResponseWriter,
	upstreamBody io.Reader,
	origModel string,
	restoreModel bool,
	tools dsRelayTools,
	maxEventBytes int64,
	logger *log.Logger,
) error {
	flusher, _ := w.(http.Flusher)
	reader := newSSEFrameReader(upstreamBody, maxEventBytes)
	active := make(map[int]*dsChatChoiceStream)
	last := map[string]any{"object": "chat.completion.chunk"}
	var rawTextDiag strings.Builder
	var recoveredNames []string
	defer func() {
		tools.logDSML(logger, "deepseek_chat_dsml", rawTextDiag.String(), recoveredNames)
	}()

	// Some providers finish with [DONE] or EOF without a finish_reason.
	flush := func() error {
		var choices []any
		for _, idx := range slices.Sorted(maps.Keys(active)) {
			delta := map[string]any{}
			choice := map[string]any{"index": idx, "delta": delta, "finish_reason": nil}
			if active[idx].finish(tools, delta, &recoveredNames) {
				choice["finish_reason"] = "tool_calls"
			}
			if len(delta) != 0 {
				choices = append(choices, choice)
			}
		}
		clear(active)
		if len(choices) == 0 {
			return nil
		}
		last["choices"] = choices
		b, err := marshalJSONNoEscape(last)
		if err != nil {
			return err
		}
		return writeSSEFrame(w, flusher, sseFrame{Data: string(b)})
	}

	for {
		ev, err := reader.Next()
		if err == io.EOF {
			return flush()
		}
		if err != nil {
			return err
		}
		trimmed := strings.TrimSpace(ev.Data)
		if trimmed == "[DONE]" {
			if err := flush(); err != nil {
				return err
			}
		}
		obj, err := decodeJSONObject(strings.NewReader(trimmed))
		if err != nil {
			if err := writeSSEFrame(w, flusher, ev); err != nil {
				return err
			}
			continue
		}
		if _, ok := obj["model"]; ok && restoreModel && origModel != "" {
			obj["model"] = origModel
		}
		for _, field := range []string{"id", "created", "model"} {
			if obj[field] != nil {
				last[field] = obj[field]
			}
		}
		choices, _ := obj["choices"].([]any)
		for i, raw := range choices {
			choice, ok := object(raw)
			if !ok {
				continue
			}
			idx, ok := dsIntVal(choice["index"])
			if !ok {
				idx = i
			}
			delta, _ := object(choice["delta"])
			content := stringValue(delta["content"])
			if !tools.meta.DisableDSML && rawTextDiag.Len() < maxDSMLDiagTextBytes {
				rawTextDiag.WriteString(content)
			}
			if !tools.recoverDSML() && len(tools.meta.WrappedCustomTools) == 0 {
				continue
			}
			s := active[idx]
			if s == nil {
				s = &dsChatChoiceStream{pending: make(map[int]*dsPendingChatCall)}
				if tools.recoverDSML() {
					s.filter = toolbridge.NewDSMLStreamFilter(tools.allowed, tools.meta)
				}
				active[idx] = s
			}
			if calls, ok := delta["tool_calls"].([]any); ok {
				if out := s.toolDeltas(tools, calls); len(out) > 0 {
					delta["tool_calls"] = out
				} else {
					delete(delta, "tool_calls")
				}
			}
			if content != "" && s.filter != nil {
				if safe := s.filter.Feed(content); safe != "" {
					delta["content"] = safe
				} else {
					delete(delta, "content")
				}
			}
			if fr := stringValue(choice["finish_reason"]); fr != "" {
				if delta == nil {
					delta = map[string]any{}
					choice["delta"] = delta
				}
				if s.finish(tools, delta, &recoveredNames) && fr == "stop" {
					choice["finish_reason"] = "tool_calls"
				}
				delete(active, idx)
			}
		}
		b, err := marshalJSONNoEscape(obj)
		if err != nil {
			return err
		}
		ev.Data = string(b)
		if err := writeSSEFrame(w, flusher, ev); err != nil {
			return err
		}
	}
}

func dsRewriteMessagesNonStreamResponse(
	raw []byte,
	origModel string,
	restoreModel bool,
	tools dsRelayTools,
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
	recoverEnabled := tools.recoverDSML()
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
			if text != "" && !tools.meta.DisableDSML && rawTextDiag.Len() < maxDSMLDiagTextBytes {
				rawTextDiag.WriteString(text)
			}
			if !recoverEnabled {
				outContent = append(outContent, el)
				continue
			}
			clean, calls := toolbridge.ExtractDSML(text, tools.allowed, tools.meta)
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
	tools.logDSML(logger, "deepseek_messages_dsml", rawTextDiag.String(), recoveredNames)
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
	tools dsRelayTools,
	maxEventBytes int64,
	logger *log.Logger,
) error {
	flusher, _ := w.(http.Flusher)
	reader := newSSEFrameReader(upstreamBody, maxEventBytes)

	recoverDSML := tools.recoverDSML()
	nextBlockIdx := 0
	upToDownIdx := make(map[int]int)
	activeTextBlocks := make(map[int]*dsAnthropicTextBlock)
	sawRecoveredDSML := false
	var rawTextDiag strings.Builder
	var recoveredNames []string
	defer func() {
		tools.logDSML(logger, "deepseek_messages_dsml", rawTextDiag.String(), recoveredNames)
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
						filter:   toolbridge.NewDSMLStreamFilter(tools.allowed, tools.meta),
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
				if text, _ := delta["text"].(string); text != "" && !tools.meta.DisableDSML && rawTextDiag.Len() < maxDSMLDiagTextBytes {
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
