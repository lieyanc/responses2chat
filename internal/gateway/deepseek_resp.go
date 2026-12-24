package gateway

import (
	"bytes"
	"io"
	"net/http"
	"strings"

	"github.com/lieyan/responses2chat/internal/toolbridge"
)

func transformDeepSeekNonStreamResponse(
	rawBody []byte,
	tr *dsTransformedRequest,
	cfg DeepSeekConfig,
) ([]byte, error) {
	respObj, err := decodeJSONObject(bytes.NewReader(rawBody))
	if err != nil {
		return rawBody, nil
	}

	rawRespID, _ := respObj["id"].(string)
	rawOutputs := dsExtractOutputMaps(respObj["output"])
	dsSaveTurnToStore(cfg.SessionStore, rawRespID, tr, rawOutputs)

	dsRewriteResponseObject(respObj, tr, cfg)

	out, err := marshalJSONNoEscape(respObj)
	if err != nil {
		return rawBody, err
	}
	return out, nil
}

type dsActiveStreamItem struct {
	kind            toolbridge.CallKind
	origName        string
	namespace       string
	itemID          string
	outputIndex     any
	extractor       *toolbridge.JSONInputExtractor
	emittedAnyDelta bool
	argsBuf         strings.Builder
}

func streamRewriteDeepSeekResponses(
	w http.ResponseWriter,
	upstreamBody io.Reader,
	tr *dsTransformedRequest,
	cfg DeepSeekConfig,
	maxEventBytes int64,
) error {
	flusher, _ := w.(http.Flusher)
	reader := newSSEFrameReader(upstreamBody, maxEventBytes)

	activeItems := make(map[string]*dsActiveStreamItem)
	var rawCompletedOutputs []map[string]any
	var capturedRespID string
	savedSession := false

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
		case "response.created", "response.in_progress", "response.incomplete", "response.failed":
			if respObj, ok := payload["response"].(map[string]any); ok {
				if id, _ := respObj["id"].(string); id != "" {
					capturedRespID = id
				}
				dsRewriteResponseObject(respObj, tr, cfg)
			}
			if err := dsWriteJSONSSE(w, flusher, ev.Event, payload); err != nil {
				return err
			}

		case "response.completed":
			if respObj, ok := payload["response"].(map[string]any); ok {
				if id, _ := respObj["id"].(string); id != "" {
					capturedRespID = id
				}
				rawOut := dsExtractOutputMaps(respObj["output"])
				if len(rawOut) == 0 && len(rawCompletedOutputs) > 0 {
					rawOut = rawCompletedOutputs
				}
				dsSaveTurnToStore(cfg.SessionStore, capturedRespID, tr, rawOut)
				savedSession = true
				dsRewriteResponseObject(respObj, tr, cfg)
			}
			if err := dsWriteJSONSSE(w, flusher, ev.Event, payload); err != nil {
				return err
			}

		case "response.output_item.added":
			if item, ok := payload["item"].(map[string]any); ok && item != nil {
				if item["type"] == "function_call" && tr.toolMeta != nil {
					name, _ := item["name"].(string)
					kind, origName, ns := tr.toolMeta.ClassifyFunctionCall(name)
					if kind != toolbridge.CallKindNative {
						itemID, _ := item["id"].(string)
						tracker := &dsActiveStreamItem{
							kind:        kind,
							origName:    origName,
							namespace:   ns,
							itemID:      itemID,
							outputIndex: payload["output_index"],
						}
						if kind == toolbridge.CallKindWrappedCustom {
							tracker.extractor = &toolbridge.JSONInputExtractor{}
						}
						if itemID != "" {
							activeItems[itemID] = tracker
						}
						switch kind {
						case toolbridge.CallKindWrappedCustom:
							item["type"] = "custom_tool_call"
							item["name"] = origName
							if ns != "" {
								item["namespace"] = ns
							}
							delete(item, "arguments")
							item["input"] = ""
							if err := dsWriteJSONSSE(w, flusher, ev.Event, payload); err != nil {
								return err
							}
							continue
						case toolbridge.CallKindNamespaceFunc:
							item["name"] = origName
							if ns != "" {
								item["namespace"] = ns
							}
							if err := dsWriteJSONSSE(w, flusher, ev.Event, payload); err != nil {
								return err
							}
							continue
						case toolbridge.CallKindBuiltinApplyPatch, toolbridge.CallKindLocalShell, toolbridge.CallKindShell:
							// Defer emitting structured call item until arguments JSON completes.
							continue
						}
					}
				}
				if cfg.MirrorReasoningToSummary && item["type"] == "reasoning" {
					if _, hasSummary := item["summary"]; !hasSummary {
						item["summary"] = []any{}
					}
				}
			}
			if err := dsWriteJSONSSE(w, flusher, ev.Event, payload); err != nil {
				return err
			}

		case "response.function_call_arguments.delta":
			itemID, _ := payload["item_id"].(string)
			delta, _ := payload["delta"].(string)
			if tracker, ok := activeItems[itemID]; ok {
				switch tracker.kind {
				case toolbridge.CallKindWrappedCustom:
					tracker.argsBuf.WriteString(delta)
					if extracted := tracker.extractor.Feed(delta); extracted != "" {
						tracker.emittedAnyDelta = true
						customEv := map[string]any{
							"type":         "response.custom_tool_call_input.delta",
							"item_id":      itemID,
							"output_index": payload["output_index"],
							"delta":        extracted,
						}
						if seq, ok := payload["sequence_number"]; ok {
							customEv["sequence_number"] = seq
						}
						if err := dsWriteJSONSSE(w, flusher, "response.custom_tool_call_input.delta", customEv); err != nil {
							return err
						}
					}
					continue
				case toolbridge.CallKindBuiltinApplyPatch, toolbridge.CallKindLocalShell, toolbridge.CallKindShell:
					tracker.argsBuf.WriteString(delta)
					continue
				}
			}
			if err := dsWriteJSONSSE(w, flusher, ev.Event, payload); err != nil {
				return err
			}

		case "response.function_call_arguments.done":
			itemID, _ := payload["item_id"].(string)
			fullArgs, _ := payload["arguments"].(string)
			if tracker, ok := activeItems[itemID]; ok {
				if fullArgs == "" {
					fullArgs = tracker.argsBuf.String()
				}
				switch tracker.kind {
				case toolbridge.CallKindWrappedCustom:
					rawInput := toolbridge.ExtractWrappedCustomInput(fullArgs)
					if !tracker.emittedAnyDelta && rawInput != "" {
						deltaEv := map[string]any{
							"type":         "response.custom_tool_call_input.delta",
							"item_id":      itemID,
							"output_index": payload["output_index"],
							"delta":        rawInput,
						}
						if err := dsWriteJSONSSE(w, flusher, "response.custom_tool_call_input.delta", deltaEv); err != nil {
							return err
						}
					}
					doneEv := map[string]any{
						"type":         "response.custom_tool_call_input.done",
						"item_id":      itemID,
						"output_index": payload["output_index"],
						"input":        rawInput,
					}
					if seq, ok := payload["sequence_number"]; ok {
						doneEv["sequence_number"] = seq
					}
					if err := dsWriteJSONSSE(w, flusher, "response.custom_tool_call_input.done", doneEv); err != nil {
						return err
					}
					continue
				case toolbridge.CallKindBuiltinApplyPatch, toolbridge.CallKindLocalShell, toolbridge.CallKindShell:
					if tracker.argsBuf.Len() == 0 && fullArgs != "" {
						tracker.argsBuf.WriteString(fullArgs)
					}
					continue
				}
			}
			if err := dsWriteJSONSSE(w, flusher, ev.Event, payload); err != nil {
				return err
			}

		case "response.output_item.done":
			if item, ok := payload["item"].(map[string]any); ok && item != nil {
				rawItem := dsCloneMap(item)
				rawCompletedOutputs = append(rawCompletedOutputs, rawItem)
				if rawItem["type"] == "reasoning" {
					if rid, _ := rawItem["id"].(string); rid != "" && cfg.SessionStore != nil {
						cfg.SessionStore.SaveReasoning(rid, rawItem)
					}
				}

				itemID, _ := item["id"].(string)
				tracker := activeItems[itemID]
				delete(activeItems, itemID)

				if tracker != nil && tracker.argsBuf.Len() > 0 {
					if argsStr, _ := item["arguments"].(string); argsStr == "" {
						item["arguments"] = tracker.argsBuf.String()
					}
				}

				rewritten := dsRewriteOutputItem(item, tr.toolMeta, cfg)
				if tracker != nil && (tracker.kind == toolbridge.CallKindBuiltinApplyPatch ||
					tracker.kind == toolbridge.CallKindLocalShell ||
					tracker.kind == toolbridge.CallKindShell) {
					addedItem := dsCloneMap(rewritten)
					addedItem["status"] = "in_progress"
					addedEv := map[string]any{
						"type":         "response.output_item.added",
						"output_index": payload["output_index"],
						"item":         addedItem,
					}
					if err := dsWriteJSONSSE(w, flusher, "response.output_item.added", addedEv); err != nil {
						return err
					}
				}
				payload["item"] = rewritten
			}
			if err := dsWriteJSONSSE(w, flusher, ev.Event, payload); err != nil {
				return err
			}

		case "response.reasoning_text.delta":
			if err := dsWriteJSONSSE(w, flusher, ev.Event, payload); err != nil {
				return err
			}
			if cfg.MirrorReasoningToSummary {
				mirror := map[string]any{
					"type":          "response.reasoning_summary_text.delta",
					"item_id":       payload["item_id"],
					"output_index":  payload["output_index"],
					"summary_index": 0,
					"delta":         payload["delta"],
				}
				if err := dsWriteJSONSSE(w, flusher, "response.reasoning_summary_text.delta", mirror); err != nil {
					return err
				}
			}

		case "response.reasoning_text.done":
			if err := dsWriteJSONSSE(w, flusher, ev.Event, payload); err != nil {
				return err
			}
			if cfg.MirrorReasoningToSummary {
				mirror := map[string]any{
					"type":          "response.reasoning_summary_text.done",
					"item_id":       payload["item_id"],
					"output_index":  payload["output_index"],
					"summary_index": 0,
					"text":          payload["text"],
				}
				if err := dsWriteJSONSSE(w, flusher, "response.reasoning_summary_text.done", mirror); err != nil {
					return err
				}
			}

		default:
			if err := dsWriteJSONSSE(w, flusher, ev.Event, payload); err != nil {
				return err
			}
		}
	}

	if !savedSession && capturedRespID != "" && len(rawCompletedOutputs) > 0 {
		dsSaveTurnToStore(cfg.SessionStore, capturedRespID, tr, rawCompletedOutputs)
	}
	return nil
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
				rewritten = append(rewritten, dsRewriteOutputItem(m, tr.toolMeta, cfg))
			} else {
				rewritten = append(rewritten, el)
			}
		}
		respObj["output"] = rewritten
	}
}

func dsRewriteOutputItem(item map[string]any, meta *toolbridge.ToolMeta, cfg DeepSeekConfig) map[string]any {
	if item == nil {
		return nil
	}
	cp := dsCloneMap(item)
	iType, _ := cp["type"].(string)

	if iType == "reasoning" && cfg.MirrorReasoningToSummary {
		if rawContent, ok := cp["content"].([]any); ok && len(rawContent) > 0 {
			var texts []string
			for _, p := range rawContent {
				if pm, ok := p.(map[string]any); ok {
					if t, _ := pm["text"].(string); t != "" {
						texts = append(texts, t)
					}
				}
			}
			if len(texts) > 0 {
				cp["summary"] = []any{
					map[string]any{"type": "summary_text", "text": strings.Join(texts, "\n")},
				}
			}
		}
		return cp
	}

	if iType != "function_call" || meta == nil {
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
			if rid, _ := it["id"].(string); rid != "" {
				sessStore.SaveReasoning(rid, it)
			}
		}
	}
	if respID == "" {
		return
	}
	history := make([]map[string]any, 0, len(tr.normalizedInputs)+len(rawOutputs))
	history = append(history, tr.normalizedInputs...)
	history = append(history, rawOutputs...)
	sessStore.SaveSession(&toolbridge.SessionSnapshot{
		ResponseID:   respID,
		Instructions: tr.instructions,
		HistoryItems: history,
		ToolMeta:     tr.toolMeta,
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
