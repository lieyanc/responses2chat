package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lieyan/responses2chat/internal/toolbridge"
)

// DeepSeekRootURL normalizes a configured base URL (either https://api.deepseek.com
// or https://api.deepseek.com/v1) to the DeepSeek origin root so /responses,
// /v1/chat/completions, and /anthropic/v1/messages resolve consistently.
func DeepSeekRootURL(base string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(base), "/")
	return strings.TrimSuffix(trimmed, "/v1")
}

func (h *Handler) handleDeepSeekResponses(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, h.maxBodySize)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "request body is too large", "invalid_request_error", nil)
			return
		}
		writeAPIError(w, http.StatusBadRequest, "failed to read request body", "invalid_request_error", nil)
		return
	}

	rawReq, err := decodeJSONObject(bytes.NewReader(body))
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid JSON request: "+err.Error(), "invalid_request_error", nil)
		return
	}

	flags := dsTransformFlags{}

	tr, err := transformDeepSeekResponsesRequest(rawReq, h.deepseek, flags, h.logger)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, err.Error(), "invalid_request_error", nil)
		return
	}
	if tr.rawToolCount == 0 && tr.addToolItemCount == 0 {
		h.logger.Printf("deepseek_responses: requested=%s target=%s stream=%t raw_tools=0[] sent_tools=%d%s allowed=%d%s tool_choice=%s->%s tc_none=%t recover_dsml=%t prev_resp=%s raw_keys=%s",
			logField(tr.originalModel), logField(stringValue(tr.payload["model"])), tr.stream,
			tr.sentToolCount, tr.sentToolSum, len(tr.allowedToolNames), dsSummarizeAllowedTools(tr.allowedToolNames),
			tr.rawToolChoice, tr.sentToolChoice, tr.toolChoiceNone, tr.relayTools().recoverDSML(), tr.prevRespStatus, tr.rawTopKeys)
	} else if tr.addToolItemCount > 0 {
		h.logger.Printf("deepseek_responses: requested=%s target=%s stream=%t raw_tools=%d%s add_tools=%d%s sent_tools=%d%s allowed=%d%s tool_choice=%s->%s tc_none=%t recover_dsml=%t prev_resp=%s",
			logField(tr.originalModel), logField(stringValue(tr.payload["model"])), tr.stream,
			tr.rawToolCount, tr.rawToolSummary, tr.addToolCount, tr.addToolSummary, tr.sentToolCount, tr.sentToolSum,
			len(tr.allowedToolNames), dsSummarizeAllowedTools(tr.allowedToolNames),
			tr.rawToolChoice, tr.sentToolChoice, tr.toolChoiceNone, tr.relayTools().recoverDSML(), tr.prevRespStatus)
	} else {
		h.logger.Printf("deepseek_responses: requested=%s target=%s stream=%t raw_tools=%d%s sent_tools=%d%s allowed=%d%s tool_choice=%s->%s tc_none=%t recover_dsml=%t prev_resp=%s",
			logField(tr.originalModel), logField(stringValue(tr.payload["model"])), tr.stream,
			tr.rawToolCount, tr.rawToolSummary, tr.sentToolCount, tr.sentToolSum,
			len(tr.allowedToolNames), dsSummarizeAllowedTools(tr.allowedToolNames),
			tr.rawToolChoice, tr.sentToolChoice, tr.toolChoiceNone, tr.relayTools().recoverDSML(), tr.prevRespStatus)
	}

	upstreamCtx := r.Context()
	if !tr.stream {
		var cancel context.CancelFunc
		upstreamCtx, cancel = context.WithTimeout(upstreamCtx, defaultBufferedUpstreamTimeout)
		defer cancel()
	}

	endpoint := h.deepseekURL + "/responses"
	sendUpstream := func(payload map[string]any) (*http.Response, error) {
		encoded, err := encodeJSONLimited(payload, h.maxBodySize)
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(upstreamCtx, http.MethodPost, endpoint, bytes.NewReader(encoded))
		if err != nil {
			return nil, err
		}
		copyEndToEndHeaders(req.Header, r.Header)
		stripRewrittenRequestHeaders(req.Header)
		req.Header.Set("Content-Type", "application/json")
		if tr.stream {
			req.Header.Set("Accept", "text/event-stream")
		} else {
			req.Header.Set("Accept", "application/json")
		}
		return h.doDeepSeekUpstream(req)
	}

	upstreamResp, err := sendUpstream(tr.payload)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		if errors.Is(err, errBodyTooLarge) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "converted request body is too large", "invalid_request_error", nil)
			return
		}
		h.logger.Printf("deepseek upstream request failed: %v", err)
		writeAPIError(w, http.StatusBadGateway, "upstream request failed", "upstream_error", nil)
		return
	}

	// Transparent conflict/schema downgrade retry (up to 3 incremental steps)
	// before writing any status or SSE bytes to the downstream caller.
	for attempt := 0; attempt < 3 &&
		(upstreamResp.StatusCode == http.StatusBadRequest || upstreamResp.StatusCode == http.StatusUnprocessableEntity) &&
		h.deepseek.ConflictStrategy != "never_wrap"; attempt++ {

		errBody, readErr := readLimited(upstreamResp.Body, minInt64(h.maxUpstreamBodySize, maxUpstreamErrorBodySize))
		_ = upstreamResp.Body.Close()

		retryFlags, shouldRetry := dsComputeDowngradeFlags(flags, tr, string(errBody))
		if readErr != nil || !shouldRetry {
			copyEndToEndHeaders(w.Header(), upstreamResp.Header)
			stripRewrittenResponseHeaders(w.Header())
			if errors.Is(readErr, errBodyTooLarge) {
				writeAPIError(w, http.StatusBadGateway, "upstream error response is too large", "upstream_error", "response_too_large")
				return
			}
			writeProxiedError(w, upstreamResp.StatusCode, errBody, upstreamResp.Status)
			return
		}

		h.logger.Printf("deepseek_responses: retrying (attempt=%d status=%d wrap_apply_patch=%t disable_tool_search=%t strip_strict=%t strip_custom_desc=%t disable_read_url=%t plain_web_search=%t disable_web_search=%t strip_images=%t)",
			attempt+1, upstreamResp.StatusCode, retryFlags.wrapApplyPatch, retryFlags.disableToolSearch, retryFlags.stripStrict, retryFlags.stripCustomDesc, retryFlags.disableReadURL, retryFlags.fallbackPlainWebSearch, retryFlags.disableWebSearch, retryFlags.stripImages)

		retryTR, rErr := transformDeepSeekResponsesRequest(rawReq, h.deepseek, retryFlags, h.logger)
		if rErr != nil {
			copyEndToEndHeaders(w.Header(), upstreamResp.Header)
			stripRewrittenResponseHeaders(w.Header())
			writeProxiedError(w, upstreamResp.StatusCode, errBody, upstreamResp.Status)
			return
		}
		retryResp, dErr := sendUpstream(retryTR.payload)
		if dErr != nil {
			if r.Context().Err() != nil {
				return
			}
			h.logger.Printf("deepseek upstream retry failed: %v", dErr)
			writeAPIError(w, http.StatusBadGateway, "upstream request failed", "upstream_error", nil)
			return
		}
		flags = retryFlags
		tr = retryTR
		upstreamResp = retryResp
	}
	defer upstreamResp.Body.Close()

	copyEndToEndHeaders(w.Header(), upstreamResp.Header)
	stripRewrittenResponseHeaders(w.Header())
	if upstreamResp.StatusCode >= 300 && upstreamResp.StatusCode < 400 {
		w.Header().Del("Location")
		writeAPIError(w, http.StatusBadGateway, "upstream redirects are not allowed", "upstream_error", "redirect_not_allowed")
		return
	}
	if upstreamResp.StatusCode < 200 || upstreamResp.StatusCode >= 300 {
		h.proxyError(w, upstreamResp)
		return
	}

	ct := strings.ToLower(upstreamResp.Header.Get("Content-Type"))
	if tr.stream || strings.Contains(ct, "text/event-stream") {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache, no-transform")
		w.WriteHeader(upstreamResp.StatusCode)
		if err := streamRewriteDeepSeekResponses(w, upstreamResp.Body, tr, h.deepseek, h.maxUpstreamBodySize, h.logger); err != nil && r.Context().Err() == nil {
			h.logger.Printf("deepseek_responses stream relay failed: %s", logField(err.Error()))
		}
		return
	}

	respBody, err := readLimited(upstreamResp.Body, h.maxUpstreamBodySize)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeAPIError(w, http.StatusBadGateway, "upstream response is too large", "upstream_error", "response_too_large")
			return
		}
		writeAPIError(w, http.StatusBadGateway, "failed to read upstream response", "upstream_error", nil)
		return
	}

	rewritten, err := transformDeepSeekNonStreamResponse(respBody, tr, h.deepseek, h.logger)
	if err != nil {
		rewritten = respBody
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(upstreamResp.StatusCode)
	_, _ = w.Write(rewritten)
}

func (h *Handler) handleDeepSeekChatCompletions(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, h.maxBodySize)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "request body is too large", "invalid_request_error", nil)
			return
		}
		writeAPIError(w, http.StatusBadRequest, "failed to read request body", "invalid_request_error", nil)
		return
	}
	rawReq, err := decodeJSONObject(bytes.NewReader(body))
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid JSON request: "+err.Error(), "invalid_request_error", nil)
		return
	}

	origModel, _ := rawReq["model"].(string)
	stream, _ := rawReq["stream"].(bool)
	sanitized, hasStrict, tools, err := h.transformDeepSeekChatRequest(rawReq, false)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, err.Error(), "invalid_request_error", nil)
		return
	}
	rawChatToolCount, rawChatToolSum := dsSummarizeTools(rawReq["tools"])
	h.logger.Printf("deepseek_chat: requested=%s target=%s stream=%t raw_tools=%d%s allowed=%d%s tc_none=%t",
		logField(origModel), logField(stringValue(sanitized["model"])), stream,
		rawChatToolCount, rawChatToolSum, len(tools.allowed), dsSummarizeAllowedTools(tools.allowed), tools.none)

	upstreamCtx := r.Context()
	if !stream {
		var cancel context.CancelFunc
		upstreamCtx, cancel = context.WithTimeout(upstreamCtx, defaultBufferedUpstreamTimeout)
		defer cancel()
	}

	endpoint := h.deepseekURL + "/v1/chat/completions"
	send := func(payload map[string]any) (*http.Response, error) {
		encoded, err := encodeJSONLimited(payload, h.maxBodySize)
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(upstreamCtx, http.MethodPost, endpoint, bytes.NewReader(encoded))
		if err != nil {
			return nil, err
		}
		copyEndToEndHeaders(req.Header, r.Header)
		stripRewrittenRequestHeaders(req.Header)
		req.Header.Set("Content-Type", "application/json")
		if stream {
			req.Header.Set("Accept", "text/event-stream")
		} else {
			req.Header.Set("Accept", "application/json")
		}
		return h.doDeepSeekUpstream(req)
	}

	resp, err := send(sanitized)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		if errors.Is(err, errBodyTooLarge) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "converted request body is too large", "invalid_request_error", nil)
			return
		}
		writeAPIError(w, http.StatusBadGateway, "upstream request failed", "upstream_error", nil)
		return
	}

	if hasStrict && (resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnprocessableEntity) {
		errBody, readErr := readLimited(resp.Body, minInt64(h.maxUpstreamBodySize, maxUpstreamErrorBodySize))
		_ = resp.Body.Close()
		lower := strings.ToLower(string(errBody))
		if readErr == nil && (strings.Contains(lower, "strict") || strings.Contains(lower, "schema")) {
			retryReq, _, retryTools, err := h.transformDeepSeekChatRequest(rawReq, true)
			if err != nil {
				writeAPIError(w, http.StatusBadRequest, err.Error(), "invalid_request_error", nil)
				return
			}
			retryResp, rErr := send(retryReq)
			if rErr != nil {
				if r.Context().Err() != nil {
					return
				}
				writeAPIError(w, http.StatusBadGateway, "upstream request failed", "upstream_error", nil)
				return
			}
			tools = retryTools
			resp = retryResp
		} else {
			copyEndToEndHeaders(w.Header(), resp.Header)
			stripRewrittenResponseHeaders(w.Header())
			if errors.Is(readErr, errBodyTooLarge) {
				writeAPIError(w, http.StatusBadGateway, "upstream error response is too large", "upstream_error", "response_too_large")
				return
			}
			writeProxiedError(w, resp.StatusCode, errBody, resp.Status)
			return
		}
	}
	defer resp.Body.Close()

	copyEndToEndHeaders(w.Header(), resp.Header)
	stripRewrittenResponseHeaders(w.Header())
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		w.Header().Del("Location")
		writeAPIError(w, http.StatusBadGateway, "upstream redirects are not allowed", "upstream_error", "redirect_not_allowed")
		return
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		h.proxyError(w, resp)
		return
	}

	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if stream || strings.Contains(ct, "text/event-stream") {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache, no-transform")
		w.WriteHeader(resp.StatusCode)
		if err := streamRewriteDeepSeekChat(w, resp.Body, origModel, h.deepseek.RestoreResponseModel, tools, h.maxUpstreamBodySize, h.logger); err != nil && r.Context().Err() == nil {
			h.logger.Printf("deepseek_chat stream relay failed: %s", logField(err.Error()))
		}
		return
	}

	respBytes, err := readLimited(resp.Body, h.maxUpstreamBodySize)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeAPIError(w, http.StatusBadGateway, "upstream response is too large", "upstream_error", "response_too_large")
			return
		}
		writeAPIError(w, http.StatusBadGateway, "failed to read upstream response", "upstream_error", nil)
		return
	}
	respBytes = dsRewriteChatNonStreamResponse(respBytes, origModel, h.deepseek.RestoreResponseModel, tools, h.logger)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBytes)
}

func (h *Handler) handleDeepSeekMessages(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, h.maxBodySize)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeAnthropicAPIError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "request body is too large")
			return
		}
		writeAnthropicAPIError(w, http.StatusBadRequest, "invalid_request_error", "failed to read request body")
		return
	}
	rawReq, err := decodeJSONObject(bytes.NewReader(body))
	if err != nil {
		writeAnthropicAPIError(w, http.StatusBadRequest, "invalid_request_error", "invalid JSON request: "+err.Error())
		return
	}

	origModel, _ := rawReq["model"].(string)
	stream, _ := rawReq["stream"].(bool)
	sanitized, tools := h.transformDeepSeekMessagesRequest(rawReq)
	rawMsgToolCount, rawMsgToolSum := dsSummarizeTools(rawReq["tools"])
	h.logger.Printf("deepseek_messages: requested=%s target=%s stream=%t raw_tools=%d%s allowed=%d%s tc_none=%t",
		logField(origModel), logField(stringValue(sanitized["model"])), stream,
		rawMsgToolCount, rawMsgToolSum, len(tools.allowed), dsSummarizeAllowedTools(tools.allowed), tools.none)

	encoded, err := encodeJSONLimited(sanitized, h.maxBodySize)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeAnthropicAPIError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "converted request body is too large")
			return
		}
		writeAnthropicAPIError(w, http.StatusInternalServerError, "api_error", "failed to encode upstream request")
		return
	}

	upstreamCtx := r.Context()
	if !stream {
		var cancel context.CancelFunc
		upstreamCtx, cancel = context.WithTimeout(upstreamCtx, defaultBufferedUpstreamTimeout)
		defer cancel()
	}

	endpoint := h.deepseekURL + "/anthropic/v1/messages"
	upReq, err := http.NewRequestWithContext(upstreamCtx, http.MethodPost, endpoint, bytes.NewReader(encoded))
	if err != nil {
		writeAnthropicAPIError(w, http.StatusInternalServerError, "api_error", "failed to build upstream request")
		return
	}
	copyEndToEndHeaders(upReq.Header, r.Header)
	stripRewrittenRequestHeaders(upReq.Header)
	upReq.Header.Set("Content-Type", "application/json")
	if upReq.Header.Get("anthropic-version") == "" {
		upReq.Header.Set("anthropic-version", "2023-06-01")
	}
	// Bridge Authorization: Bearer <-> x-api-key so both OpenAI and Anthropic New API channels work.
	if upReq.Header.Get("x-api-key") == "" {
		if auth := strings.TrimSpace(upReq.Header.Get("Authorization")); len(auth) >= 7 && strings.EqualFold(auth[:7], "Bearer ") {
			upReq.Header.Set("x-api-key", strings.TrimSpace(auth[7:]))
		}
	} else if upReq.Header.Get("Authorization") == "" {
		upReq.Header.Set("Authorization", "Bearer "+strings.TrimSpace(upReq.Header.Get("x-api-key")))
	}
	if stream {
		upReq.Header.Set("Accept", "text/event-stream")
	} else {
		upReq.Header.Set("Accept", "application/json")
	}

	resp, err := h.doDeepSeekUpstream(upReq)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		writeAnthropicAPIError(w, http.StatusBadGateway, "api_error", "upstream request failed")
		return
	}
	defer resp.Body.Close()

	copyEndToEndHeaders(w.Header(), resp.Header)
	stripRewrittenResponseHeaders(w.Header())
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		w.Header().Del("Location")
		writeAnthropicAPIError(w, http.StatusBadGateway, "api_error", "upstream redirects are not allowed")
		return
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		h.proxyError(w, resp)
		return
	}

	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if stream || strings.Contains(ct, "text/event-stream") {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache, no-transform")
		w.WriteHeader(resp.StatusCode)
		if err := streamRewriteDeepSeekMessages(w, resp.Body, origModel, h.deepseek.RestoreResponseModel, tools, h.maxUpstreamBodySize, h.logger); err != nil && r.Context().Err() == nil {
			h.logger.Printf("deepseek_messages stream relay failed: %s", logField(err.Error()))
		}
		return
	}

	respBytes, err := readLimited(resp.Body, h.maxUpstreamBodySize)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeAnthropicAPIError(w, http.StatusBadGateway, "api_error", "upstream response is too large")
			return
		}
		writeAnthropicAPIError(w, http.StatusBadGateway, "api_error", "failed to read upstream response")
		return
	}
	respBytes = dsRewriteMessagesNonStreamResponse(respBytes, origModel, h.deepseek.RestoreResponseModel, tools, h.logger)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBytes)
}

func (h *Handler) handleDeepSeekModels(w http.ResponseWriter) {
	now := time.Now().Unix()
	seen := map[string]bool{}
	ids := []string{
		h.deepseek.TargetModel,
		"deepseek-flash",
		"deepseek-v4-pro",
		"gpt-5",
		"gpt-5-codex",
		"gpt-5.1-codex",
		"gpt-5.2-codex",
		"gpt-5.3-codex",
		"gpt-5.4",
	}
	for k := range h.deepseek.ModelMap {
		ids = append(ids, k)
	}
	data := make([]map[string]any, 0, len(ids))
	for _, id := range ids {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		data = append(data, map[string]any{
			"id":       id,
			"object":   "model",
			"created":  now,
			"owned_by": "responses2chat",
		})
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(map[string]any{"object": "list", "data": data})
}

var dsUnsupportedChatFields = []string{
	"store",
	"metadata",
	"service_tier",
	"prompt_cache_key",
	"prompt_cache_retention",
	"safety_identifier",
	"verbosity",
	"prediction",
	"audio",
	"modalities",
	"web_search_options",
}

func (h *Handler) transformDeepSeekChatRequest(raw map[string]any, stripStrict bool) (map[string]any, bool, dsRelayTools, error) {
	req := dsCloneMap(raw)
	origModel, _ := req["model"].(string)
	req["model"] = h.deepseek.resolveTargetModel(origModel)

	if mct, ok := req["max_completion_tokens"]; ok {
		if _, hasMT := req["max_tokens"]; !hasMT {
			req["max_tokens"] = mct
		}
		delete(req, "max_completion_tokens")
	}
	if eff, ok := req["reasoning_effort"].(string); ok && eff != "" {
		req["reasoning_effort"] = dsMapEffort(eff)
	} else if h.deepseek.DefaultReasoningEffort != "" {
		if _, hasThinking := req["thinking"]; !hasThinking {
			req["reasoning_effort"] = dsMapEffort(h.deepseek.DefaultReasoningEffort)
		}
	}

	tools := newDSRelayTools(h.deepseek.DisableDSML)
	if msgs, ok := req["messages"].([]any); ok {
		for _, el := range msgs {
			m, ok := el.(map[string]any)
			if !ok {
				continue
			}
			role, _ := m["role"].(string)
			if role == "developer" {
				m["role"] = "system"
			}
			if role == "assistant" {
				// History uses the client's custom call shape, even after the tool
				// is removed from the active set.
				calls, _ := m["tool_calls"].([]any)
				for _, rawCall := range calls {
					call, _ := object(rawCall)
					if call["type"] == "custom" {
						custom, _ := object(call["custom"])
						call["type"] = "function"
						call["function"] = map[string]any{
							"name":      custom["name"],
							"arguments": dsStringifyAny(map[string]any{"input": custom["input"]}),
						}
						delete(call, "custom")
					}
				}
				if parts, ok := m["content"].([]any); ok {
					filtered := make([]any, 0, len(parts))
					hadImg := false
					for _, p := range parts {
						pm, ok := p.(map[string]any)
						if !ok {
							continue
						}
						pt, _ := pm["type"].(string)
						if pt == "image_url" || pt == "input_image" || pt == "image" {
							hadImg = true
							continue
						}
						filtered = append(filtered, pm)
					}
					if len(filtered) == 0 && hadImg {
						m["content"] = "[image omitted]"
					} else {
						m["content"] = filtered
					}
				}
			}
		}
	}

	wantsWebSearch := false
	if _, hasWSO := req["web_search_options"]; hasWSO {
		wantsWebSearch = true
	}

	hasStrict := false
	addedWS := false
	addedReadURL := false
	if rawTools, ok := req["tools"].([]any); ok {
		outTools := make([]any, 0, len(rawTools)+2)
		for _, el := range rawTools {
			t, ok := el.(map[string]any)
			if !ok {
				continue
			}
			tType, _ := t["type"].(string)
			switch tType {
			case "function":
				if fn, ok := t["function"].(map[string]any); ok {
					if name, _ := fn["name"].(string); name != "" {
						tools.allowed[name] = true
					}
					if _, hasParams := fn["parameters"]; !hasParams {
						fn["parameters"] = map[string]any{"type": "object", "properties": map[string]any{}}
					}
					if stripStrict {
						delete(fn, "strict")
					} else if s, ok := fn["strict"].(bool); ok && s {
						hasStrict = true
					}
				}
				outTools = append(outTools, t)
			case "custom":
				customDef, _ := t["custom"].(map[string]any)
				name, _ := customDef["name"].(string)
				if name == "" {
					name, _ = t["name"].(string)
				}
				srcForDesc := customDef
				if srcForDesc == nil {
					srcForDesc = t
				}
				if name != "" {
					tools.meta.WrappedCustomTools[name] = true
					tools.allowed[name] = true
					outTools = append(outTools, map[string]any{
						"type": "function",
						"function": map[string]any{
							"name":        name,
							"description": toolbridge.WrappedCustomDescription(name, srcForDesc),
							"parameters":  toolbridge.WrappedCustomParameters(),
						},
					})
				}
			case "web_search", "web_search_preview", "web_search_preview_2025_03_11", "deepseek_web_search":
				wantsWebSearch = true
			case "deepseek_read_url":
				if !addedReadURL {
					addedReadURL = true
					outTools = append(outTools, map[string]any{"type": "deepseek_read_url"})
				}
			}
		}
		if wantsWebSearch && !addedWS {
			addedWS = true
			if h.deepseek.MapWebSearch {
				outTools = append(outTools, map[string]any{"type": "deepseek_web_search"})
				if h.deepseek.EnableReadURL && !addedReadURL {
					addedReadURL = true
					outTools = append(outTools, map[string]any{"type": "deepseek_read_url"})
				}
			} else {
				outTools = append(outTools, map[string]any{"type": "web_search"})
			}
		}
		if len(outTools) == 0 {
			delete(req, "tools")
			delete(req, "tool_choice")
		} else {
			req["tools"] = outTools
		}
	} else if wantsWebSearch && h.deepseek.MapWebSearch {
		ws := []any{map[string]any{"type": "deepseek_web_search"}}
		if h.deepseek.EnableReadURL {
			ws = append(ws, map[string]any{"type": "deepseek_read_url"})
		}
		req["tools"] = ws
	}

	tools.none = req["tool_choice"] == "none"
	if tc, ok := object(req["tool_choice"]); ok {
		switch tc["type"] {
		case "web_search", "deepseek_web_search", "deepseek_read_url":
			req["tool_choice"] = "auto"
			clear(tools.allowed)
		case "custom":
			name := toolName(tc)
			if !tools.meta.WrappedCustomTools[name] {
				return nil, false, tools, errors.New("tool_choice names an undefined custom tool")
			}
			req["tool_choice"] = chatFunctionChoice(name)
			tools.restrictTo(name)
		case "function":
			tools.restrictTo(toolName(tc))
		case "allowed_tools":
			subset, _ := object(tc["allowed_tools"])
			if err := dsRestrictTools(req, subset, tools.meta, tools.allowed); err != nil {
				return nil, false, tools, err
			}
		}
	}

	for _, f := range dsUnsupportedChatFields {
		delete(req, f)
	}
	return req, hasStrict, tools, nil
}

func (h *Handler) transformDeepSeekMessagesRequest(raw map[string]any) (map[string]any, dsRelayTools) {
	req := dsCloneMap(raw)
	origModel, _ := req["model"].(string)
	req["model"] = h.deepseek.resolveTargetModel(origModel)

	tools := newDSRelayTools(h.deepseek.DisableDSML)
	if rawTools, ok := req["tools"].([]any); ok && len(rawTools) > 0 {
		outTools := make([]any, 0, len(rawTools)+1)
		addedWS := false
		addedRead := false
		for _, el := range rawTools {
			t, ok := el.(map[string]any)
			if !ok {
				continue
			}
			tType, _ := t["type"].(string)
			tName, _ := t["name"].(string)
			if strings.HasPrefix(tType, "web_search") || tType == "deepseek_web_search" || tName == "deepseek_web_search" {
				if !addedWS {
					addedWS = true
					if h.deepseek.MapWebSearch || tType == "deepseek_web_search" {
						outTools = append(outTools, map[string]any{"type": "deepseek_web_search", "name": "deepseek_web_search"})
						if h.deepseek.EnableReadURL && !addedRead {
							addedRead = true
							outTools = append(outTools, map[string]any{"type": "deepseek_read_url", "name": "deepseek_read_url"})
						}
					} else {
						outTools = append(outTools, t)
					}
				}
				continue
			}
			if tType == "deepseek_read_url" || tName == "deepseek_read_url" {
				if !addedRead {
					addedRead = true
					outTools = append(outTools, map[string]any{"type": "deepseek_read_url", "name": "deepseek_read_url"})
				}
				continue
			}
			if tName != "" {
				tools.allowed[tName] = true
			}
			outTools = append(outTools, t)
		}
		req["tools"] = outTools
	}

	if tc, ok := req["tool_choice"].(map[string]any); ok {
		if tType, _ := tc["type"].(string); tType == "none" {
			tools.none = true
		} else if name, _ := tc["name"].(string); name == "deepseek_web_search" || name == "deepseek_read_url" || strings.HasPrefix(name, "web_search") {
			req["tool_choice"] = map[string]any{"type": "auto"}
			clear(tools.allowed)
		} else if tType == "tool" {
			tools.restrictTo(name)
		}
	}
	return req, tools
}

func dsComputeDowngradeFlags(curr dsTransformFlags, tr *dsTransformedRequest, errBody string) (dsTransformFlags, bool) {
	lower := strings.ToLower(errBody)
	next := curr
	changed := false

	if tr.hasNativeCustom && !curr.wrapApplyPatch {
		if (tr.hasWebSearch && (strings.Contains(lower, "custom") || strings.Contains(lower, "web_search") || strings.Contains(lower, "apply_patch") || strings.Contains(lower, "not supported") || strings.Contains(lower, "together"))) ||
			strings.Contains(lower, "custom") {
			next.wrapApplyPatch = true
			changed = true
		}
	}
	if tr.hasToolSearch && !curr.disableToolSearch {
		if strings.Contains(lower, "tool_search") || strings.Contains(lower, "defer_loading") || strings.Contains(lower, "execution") ||
			(tr.hasWebSearch && (strings.Contains(lower, "not supported") || strings.Contains(lower, "together"))) {
			next.disableToolSearch = true
			changed = true
		}
	}
	if tr.hasStrictTools && !curr.stripStrict {
		if strings.Contains(lower, "strict") || strings.Contains(lower, "schema") || strings.Contains(lower, "additionalproperties") {
			next.stripStrict = true
			changed = true
		}
	}
	if tr.hasImages && !curr.stripImages {
		if strings.Contains(lower, "image") || strings.Contains(lower, "multimodal") || strings.Contains(lower, "vision") {
			next.stripImages = true
			changed = true
		}
	}
	if tr.hasReadURL && !curr.disableReadURL {
		if strings.Contains(lower, "deepseek_read_url") || strings.Contains(lower, "read_url") {
			next.disableReadURL = true
			changed = true
		}
	}
	if !changed && tr.hasDeepSeekWebSearch && !curr.fallbackPlainWebSearch {
		if strings.Contains(lower, "deepseek_web_search") && (strings.Contains(lower, "not supported") || strings.Contains(lower, "unsupported") || strings.Contains(lower, "invalid")) {
			next.fallbackPlainWebSearch = true
			next.disableReadURL = true
			changed = true
		}
	}
	if !changed && tr.hasWebSearch && !curr.disableWebSearch {
		if strings.Contains(lower, "web_search") || strings.Contains(lower, "deepseek_web_search") || strings.Contains(lower, "read_url") {
			next.disableWebSearch = true
			next.disableReadURL = true
			changed = true
		}
	}
	if !changed && tr.hasNativeCustom && !curr.stripCustomDesc {
		next.stripCustomDesc = true
		changed = true
	}
	return next, changed
}

func writeAnthropicAPIError(w http.ResponseWriter, status int, errType, message string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(map[string]any{
		"type": "error",
		"error": map[string]any{
			"type":    errType,
			"message": message,
		},
	})
}
