package toolbridge

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// Fullwidth vertical line (U+FF5C) used in DeepSeek DSML special tokens.
	fullwidthPipe = '｜'

	// maxDSMLCaptureBytes bounds buffered DSML capture per block so an
	// unclosed pathological stream cannot grow memory unboundedly.
	maxDSMLCaptureBytes = 16 << 20
)

func isDSMLPipe(r rune) bool {
	switch r {
	case '|', '｜', '│', '┃', '∣', '❘', 'ǀ', '‖', '¦', '￨', '︱', '⼁':
		return true
	default:
		return false
	}
}

// DSMLCall represents a single tool invocation recovered from leaked DeepSeek
// DSML markup (e.g. `<｜｜DSML｜｜ calls><｜｜DSML｜｜ invoke name="exec">...`).
type DSMLCall struct {
	Name      string // Canonical declared tool name (matching upstream tool list)
	Arguments string // Valid JSON object string (never HTML-escaped)
	RawBody   string // Raw body inside <invoke> when no <parameter> tags were present
}

var (
	// Matches any DSML opening or closing tag with 1+ ASCII, fullwidth, or
	// Unicode vertical-bar pipes (allowing spaces between pipes, around DSML,
	// and before the tag name).
	reDSMLTag = regexp.MustCompile(`<\s*(/?)\s*(?:[|｜│┃∣❘ǀ‖¦￨︱⼁]\s*)+DSML(?:\s*[|｜│┃∣❘ǀ‖¦￨︱⼁])+\s*([a-zA-Z_][a-zA-Z0-9_]*)([^>]*?)(/?)\s*>`)

	// Matches key="value" or key='value' attributes inside DSML tags.
	reDSMLAttr = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_-]*)\s*=\s*(?:"([^"]*)"|'([^']*)')`)
)

// ResolveAllowedToolName checks whether rawName refers to a declared tool in
// allowed (including namespace separators like `ns::tool` or `ns.tool`, or a
// unique bare sub-tool name mapped through ToolMeta). Returns ("", false) when
// allowed is empty.
func ResolveAllowedToolName(rawName string, allowed map[string]bool, meta *ToolMeta) (string, bool) {
	name := strings.TrimSpace(rawName)
	if name == "" || len(allowed) == 0 {
		return "", false
	}
	if allowed[name] {
		return name, true
	}
	if meta != nil {
		if sanitized, ok := meta.SanitizedByOrig[name]; ok && allowed[sanitized] {
			return sanitized, true
		}
	}
	for _, sep := range []string{"::", ".", "/"} {
		if ns, sub, ok := strings.Cut(name, sep); ok && ns != "" && sub != "" {
			if NormalizeToolNamespace(ns) == "" {
				if allowed[sub] {
					return sub, true
				}
				if meta != nil {
					if sanitized, ok := meta.SanitizedByOrig[sub]; ok && allowed[sanitized] {
						return sanitized, true
					}
				}
				continue
			}
			if meta != nil {
				if flat, found := meta.FlatByNamespaceKey[NSKey(ns, sub)]; found && allowed[flat] {
					return flat, true
				}
			}
		}
	}
	if strings.HasPrefix(name, DefaultFunctionNamespace+"__") {
		sub := strings.TrimPrefix(name, DefaultFunctionNamespace+"__")
		if sub != "" {
			if allowed[sub] {
				return sub, true
			}
			if meta != nil {
				if sanitized, ok := meta.SanitizedByOrig[sub]; ok && allowed[sanitized] {
					return sanitized, true
				}
			}
		}
	}
	if meta != nil {
		// Fallback: unique bare sub-tool name declared inside a namespace.
		var uniqueFlat string
		matches := 0
		for flat, target := range meta.NamespaceByFlat {
			if target.Name == name && allowed[flat] {
				uniqueFlat = flat
				matches++
			}
		}
		if matches == 1 {
			return uniqueFlat, true
		}
	}
	return "", false
}

// ExtractDSML scans text for leaked DeepSeek DSML tool-call blocks, returning
// the cleaned prose text and all valid recovered tool invocations.
//
// Only blocks whose invocations all resolve to declared tools in allowed are
// extracted; any non-matching or malformed DSML-like text is left untouched so
// prose/documentation mentioning DSML is never corrupted.
func ExtractDSML(text string, allowed map[string]bool, meta *ToolMeta) (string, []DSMLCall) {
	if text == "" || len(allowed) == 0 || !strings.Contains(text, "DSML") {
		return text, nil
	}
	f := NewDSMLStreamFilter(allowed, meta)
	var clean strings.Builder
	clean.WriteString(f.Feed(text))
	tail, calls := f.Finish()
	clean.WriteString(tail)
	if len(calls) == 0 {
		return text, nil
	}
	return clean.String(), calls
}

// parseDSMLBlock parses a single captured DSML block (either wrapped in
// calls/tool_calls/function_calls or a bare invoke block). It returns the
// recovered calls only when at least one complete invocation is parsed AND
// every invocation resolves to a declared tool in allowed.
func parseDSMLBlock(block string, allowed map[string]bool, meta *ToolMeta) ([]DSMLCall, bool) {
	if len(allowed) == 0 {
		return nil, false
	}
	tags := reDSMLTag.FindAllStringSubmatchIndex(block, -1)
	if len(tags) == 0 {
		return nil, false
	}

	var calls []DSMLCall
	inInvoke := false
	invokeName := ""
	invokeStart := 0
	var params []dsmlParam
	inParam := false
	paramName := ""
	paramStringAttr := ""
	paramValStart := 0

	finalizeInvoke := func(invokeEnd int) bool {
		canonical, ok := ResolveAllowedToolName(invokeName, allowed, meta)
		if !ok {
			return false
		}
		var rawBody string
		var argsJSON string
		if len(params) > 0 {
			argsJSON = encodeDSMLParams(params, canonical, meta)
		} else {
			rawBody = block[invokeStart:invokeEnd]
			trimmedBody := strings.TrimSpace(rawBody)
			if trimmedBody != "" && isCustomTool(canonical, meta) {
				argsJSON = marshalNoEscapeString(map[string]string{"input": rawBody})
			} else if trimmedBody != "" && strings.HasPrefix(trimmedBody, "{") && json.Valid([]byte(trimmedBody)) {
				argsJSON = trimmedBody
			} else {
				argsJSON = "{}"
			}
		}
		calls = append(calls, DSMLCall{
			Name:      canonical,
			Arguments: argsJSON,
			RawBody:   rawBody,
		})
		return true
	}

	for _, loc := range tags {
		tagStart, tagEnd := loc[0], loc[1]
		isClose := block[loc[2]:loc[3]] == "/"
		tagName := strings.ToLower(block[loc[4]:loc[5]])
		attrsRaw := block[loc[6]:loc[7]]
		isSelfClose := block[loc[8]:loc[9]] == "/"

		switch tagName {
		case "calls", "tool_calls", "function_calls", "call", "tool_call", "function_call":
			// Outer wrapper tags; nothing to do unless inside an unclosed invoke/param.
			continue

		case "invoke":
			if !isClose {
				if inInvoke {
					// Previous invoke was unclosed; abort as malformed.
					return nil, false
				}
				attrs := parseDSMLAttrs(attrsRaw)
				invokeName = attrs["name"]
				if invokeName == "" {
					return nil, false
				}
				params = nil
				inParam = false
				if isSelfClose {
					invokeStart = tagEnd
					if !finalizeInvoke(tagEnd) {
						return nil, false
					}
					invokeName = ""
					continue
				}
				inInvoke = true
				invokeStart = tagEnd
			} else {
				if !inInvoke || inParam {
					return nil, false
				}
				if !finalizeInvoke(tagStart) {
					return nil, false
				}
				inInvoke = false
				invokeName = ""
				params = nil
			}

		case "parameter":
			if !inInvoke {
				continue
			}
			if !isClose {
				if inParam {
					return nil, false
				}
				attrs := parseDSMLAttrs(attrsRaw)
				paramName = attrs["name"]
				if paramName == "" {
					return nil, false
				}
				paramStringAttr = strings.ToLower(strings.TrimSpace(attrs["string"]))
				if isSelfClose {
					params = append(params, dsmlParam{
						name:       paramName,
						stringAttr: paramStringAttr,
						value:      "",
					})
					paramName = ""
					continue
				}
				inParam = true
				paramValStart = tagEnd
			} else {
				if !inParam {
					return nil, false
				}
				params = append(params, dsmlParam{
					name:       paramName,
					stringAttr: paramStringAttr,
					value:      block[paramValStart:tagStart],
				})
				inParam = false
				paramName = ""
				paramStringAttr = ""
			}
		}
	}

	if inInvoke || inParam || len(calls) == 0 {
		return nil, false
	}
	return calls, true
}

type dsmlParam struct {
	name       string
	stringAttr string // "true", "false", or ""
	value      string
}

func isCustomTool(name string, meta *ToolMeta) bool {
	if meta == nil {
		return false
	}
	if meta.WrappedCustomTools[name] || meta.NativeCustomTools[name] {
		return true
	}
	if ns, ok := meta.NamespaceByFlat[name]; ok && ns.IsCustom {
		return true
	}
	return false
}

func parseDSMLAttrs(raw string) map[string]string {
	matches := reDSMLAttr.FindAllStringSubmatch(raw, -1)
	attrs := make(map[string]string, len(matches))
	for _, m := range matches {
		key := strings.ToLower(m[1])
		val := m[2]
		if val == "" && m[3] != "" {
			val = m[3]
		}
		attrs[key] = val
	}
	return attrs
}

func encodeDSMLParams(params []dsmlParam, toolName string, meta *ToolMeta) string {
	obj := make(map[string]any, len(params))
	customTool := isCustomTool(toolName, meta)

	for _, p := range params {
		switch p.stringAttr {
		case "true":
			obj[p.name] = p.value
		case "false":
			trimmed := strings.TrimSpace(p.value)
			if trimmed != "" && json.Valid([]byte(trimmed)) {
				obj[p.name] = json.RawMessage(trimmed)
			} else {
				obj[p.name] = p.value
			}
		default:
			// string attribute omitted: keep string for wrapped custom tool's
			// input payload; otherwise preserve valid structured/primitive JSON.
			if customTool && p.name == "input" {
				obj[p.name] = p.value
				continue
			}
			trimmed := strings.TrimSpace(p.value)
			if looksLikeNonStringJSON(trimmed) && json.Valid([]byte(trimmed)) {
				obj[p.name] = json.RawMessage(trimmed)
			} else {
				obj[p.name] = p.value
			}
		}
	}
	return marshalNoEscapeString(obj)
}

func looksLikeNonStringJSON(s string) bool {
	if s == "" {
		return false
	}
	switch s[0] {
	case '{', '[', '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return true
	}
	return s == "true" || s == "false" || s == "null"
}

func marshalNoEscapeString(v any) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "{}"
	}
	return string(bytes.TrimSuffix(buf.Bytes(), []byte{'\n'}))
}

type dsmlStreamMode int

const (
	dsmlModeNormal dsmlStreamMode = iota
	dsmlModeCaptureWrapper
	dsmlModeCaptureInvoke
)

// DSMLStreamFilter incrementally inspects streamed assistant text for leaked
// DeepSeek DSML tool-call blocks. Normal prose is flushed immediately; only
// trailing whitespace and short `<...DSML...` candidate prefixes are held.
// Confirmed valid DSML blocks matching allowed tools are extracted into
// RecoveredCalls without leaking raw markup to downstream clients.
type DSMLStreamFilter struct {
	allowed map[string]bool
	meta    *ToolMeta

	mode           dsmlStreamMode
	wrapperTag     string // "calls", "tool_calls", or "function_calls"
	pendingWS      strings.Builder
	pendingTag     strings.Builder
	dsmlBuf        strings.Builder
	emittedAnyText bool
	justClosedDSML bool
	recovered      []DSMLCall
}

// NewDSMLStreamFilter constructs a streaming DSML recovery filter.
func NewDSMLStreamFilter(allowed map[string]bool, meta *ToolMeta) *DSMLStreamFilter {
	return &DSMLStreamFilter{
		allowed: allowed,
		meta:    meta,
	}
}

// HasRecovered reports whether at least one valid DSML tool call was extracted.
func (f *DSMLStreamFilter) HasRecovered() bool {
	return len(f.recovered) > 0
}

// RecoveredCalls returns all tool calls extracted so far.
func (f *DSMLStreamFilter) RecoveredCalls() []DSMLCall {
	return f.recovered
}

// Feed consumes the next streamed text delta and returns safe prose text that
// can be emitted downstream immediately.
func (f *DSMLStreamFilter) Feed(chunk string) string {
	if chunk == "" {
		return ""
	}
	if len(f.allowed) == 0 {
		f.emittedAnyText = true
		return chunk
	}

	var out strings.Builder
	f.process(chunk, &out)
	if out.Len() > 0 {
		f.emittedAnyText = true
	}
	return out.String()
}

// Finish flushes any remaining buffered state at end of text/stream and returns
// any final prose tail along with all recovered DSML tool calls.
func (f *DSMLStreamFilter) Finish() (string, []DSMLCall) {
	var out strings.Builder

	switch f.mode {
	case dsmlModeCaptureWrapper, dsmlModeCaptureInvoke:
		block := f.dsmlBuf.String()
		f.dsmlBuf.Reset()
		f.mode = dsmlModeNormal
		f.wrapperTag = ""
		if calls, ok := parseDSMLBlock(block, f.allowed, f.meta); ok {
			f.recovered = append(f.recovered, calls...)
			f.pendingWS.Reset()
		} else {
			out.WriteString(f.pendingWS.String())
			f.pendingWS.Reset()
			out.WriteString(block)
		}

	case dsmlModeNormal:
		if f.pendingTag.Len() > 0 {
			tag := f.pendingTag.String()
			f.pendingTag.Reset()
			// Drop stray closing wrapper tag if we already recovered bare invokes.
			if len(f.recovered) > 0 && isDSMLClosingWrapperTag(tag) {
				f.pendingWS.Reset()
			} else {
				out.WriteString(f.pendingWS.String())
				f.pendingWS.Reset()
				out.WriteString(tag)
			}
		}
		if f.pendingWS.Len() > 0 {
			// If DSML calls were recovered and only trailing whitespace remains,
			// drop the separator whitespace instead of leaving dangling newlines.
			if len(f.recovered) == 0 {
				out.WriteString(f.pendingWS.String())
			}
			f.pendingWS.Reset()
		}
	}

	if out.Len() > 0 {
		f.emittedAnyText = true
	}
	return out.String(), f.recovered
}

func (f *DSMLStreamFilter) process(s string, out *strings.Builder) {
	for len(s) > 0 {
		switch f.mode {
		case dsmlModeNormal:
			if f.pendingTag.Len() > 0 {
				// Advance pendingTag one rune/byte at a time until decided.
				r, size := utf8.DecodeRuneInString(s)
				if r == utf8.RuneError && size == 1 {
					// Raw byte fallback
					f.pendingTag.WriteByte(s[0])
					s = s[1:]
				} else {
					f.pendingTag.WriteString(s[:size])
					s = s[size:]
				}
				candidate := f.pendingTag.String()
				kind, tagName := matchDSMLTagPrefix(candidate, len(f.recovered) > 0)
				switch kind {
				case dsmlPrefixPartial:
					continue
				case dsmlPrefixNoMatch:
					// Not a DSML tag; flush pendingWS + candidate except if a
					// new '<' appears inside candidate after index 0.
					f.pendingTag.Reset()
					out.WriteString(f.pendingWS.String())
					f.pendingWS.Reset()
					if nextLT := strings.IndexByte(candidate[1:], '<'); nextLT >= 0 {
						split := 1 + nextLT
						out.WriteString(candidate[:split])
						s = candidate[split:] + s
					} else {
						out.WriteString(candidate)
					}
				case dsmlPrefixConfirmedWrapper:
					f.pendingTag.Reset()
					f.mode = dsmlModeCaptureWrapper
					f.wrapperTag = tagName
					f.dsmlBuf.Reset()
					f.dsmlBuf.WriteString(candidate)
				case dsmlPrefixConfirmedInvoke:
					f.pendingTag.Reset()
					f.mode = dsmlModeCaptureInvoke
					f.wrapperTag = "invoke"
					f.dsmlBuf.Reset()
					f.dsmlBuf.WriteString(candidate)
				case dsmlPrefixStrayCloseWrapper:
					// Stray </...DSML...calls> immediately after bare invokes.
					f.pendingTag.Reset()
					f.pendingWS.Reset()
				}
				continue
			}

			// No pendingTag: scan up to the next '<'.
			ltIdx := strings.IndexByte(s, '<')
			if ltIdx < 0 {
				f.emitTextHoldingTrailingWS(s, out)
				return
			}
			if ltIdx > 0 {
				f.emitTextHoldingTrailingWS(s[:ltIdx], out)
				s = s[ltIdx:]
			}
			// Now s[0] == '<': start pendingTag.
			f.pendingTag.WriteByte('<')
			s = s[1:]

		case dsmlModeCaptureWrapper, dsmlModeCaptureInvoke:
			f.dsmlBuf.WriteString(s)
			s = ""
			bufStr := f.dsmlBuf.String()
			if len(bufStr) > maxDSMLCaptureBytes {
				// Safety cap exceeded: abort capture and emit verbatim.
				f.dsmlBuf.Reset()
				f.mode = dsmlModeNormal
				f.wrapperTag = ""
				out.WriteString(f.pendingWS.String())
				f.pendingWS.Reset()
				out.WriteString(bufStr)
				return
			}

			endIdx := findClosingDSMLTagEnd(bufStr, f.wrapperTag)
			if endIdx < 0 {
				return
			}
			block := bufStr[:endIdx]
			remainder := bufStr[endIdx:]
			f.dsmlBuf.Reset()
			f.mode = dsmlModeNormal
			f.wrapperTag = ""

			if calls, ok := parseDSMLBlock(block, f.allowed, f.meta); ok {
				f.recovered = append(f.recovered, calls...)
				f.pendingWS.Reset()
				f.justClosedDSML = true
			} else {
				out.WriteString(f.pendingWS.String())
				f.pendingWS.Reset()
				out.WriteString(block)
				f.justClosedDSML = false
			}
			s = remainder
		}
	}
}

func (f *DSMLStreamFilter) emitTextHoldingTrailingWS(s string, out *strings.Builder) {
	if s == "" {
		return
	}
	if f.justClosedDSML && !f.emittedAnyText && out.Len() == 0 {
		s = strings.TrimLeft(s, "\r\n")
		if s == "" {
			return
		}
	}
	trimmedEnd := len(s)
	for trimmedEnd > 0 {
		c := s[trimmedEnd-1]
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			trimmedEnd--
		} else {
			break
		}
	}
	if trimmedEnd == 0 {
		// Entire segment is whitespace; hold in pendingWS (up to 64 bytes so
		// intentional large whitespace blocks still stream).
		if f.pendingWS.Len()+len(s) > 64 {
			out.WriteString(f.pendingWS.String())
			f.pendingWS.Reset()
			out.WriteString(s)
			f.justClosedDSML = false
			return
		}
		f.pendingWS.WriteString(s)
		return
	}
	// Non-whitespace content arrived: flush previously held whitespace + head.
	if f.pendingWS.Len() > 0 {
		if f.emittedAnyText || out.Len() > 0 || !f.justClosedDSML {
			out.WriteString(f.pendingWS.String())
		}
		f.pendingWS.Reset()
	}
	f.justClosedDSML = false
	out.WriteString(s[:trimmedEnd])
	if trimmedEnd < len(s) {
		f.pendingWS.WriteString(s[trimmedEnd:])
	}
}

type dsmlPrefixResult int

const (
	dsmlPrefixNoMatch dsmlPrefixResult = iota
	dsmlPrefixPartial
	dsmlPrefixConfirmedWrapper
	dsmlPrefixConfirmedInvoke
	dsmlPrefixStrayCloseWrapper
)

// matchDSMLTagPrefix checks whether candidate (which starts with '<') is a
// prefix of or complete match for a DSML opener tag:
//   - Wrapper: < [｜|]+ DSML [｜|]+ (calls|tool_calls|function_calls) >
//   - Bare invoke: < [｜|]+ DSML [｜|]+ invoke (<ws>|/|>)
//   - Optional stray closing wrapper (only when allowCloseWrapper is true):
//     </ [｜|]+ DSML [｜|]+ (calls|tool_calls|function_calls) >
func matchDSMLTagPrefix(candidate string, allowCloseWrapper bool) (dsmlPrefixResult, string) {
	if candidate == "" || candidate[0] != '<' {
		return dsmlPrefixNoMatch, ""
	}
	i := 1
	skipSpaces := func(max int) bool {
		n := 0
		for i < len(candidate) && (candidate[i] == ' ' || candidate[i] == '\t') {
			i++
			n++
			if n > max {
				return false
			}
		}
		return true
	}

	if !skipSpaces(4) {
		return dsmlPrefixNoMatch, ""
	}
	if i >= len(candidate) {
		return dsmlPrefixPartial, ""
	}

	isClose := false
	if candidate[i] == '/' {
		if !allowCloseWrapper {
			return dsmlPrefixNoMatch, ""
		}
		isClose = true
		i++
		if !skipSpaces(4) {
			return dsmlPrefixNoMatch, ""
		}
		if i >= len(candidate) {
			return dsmlPrefixPartial, ""
		}
	}

	// Left pipe sequence: 1+ ASCII '|' or fullwidth '｜' (U+FF5C), allowing
	// optional single spaces between pipes (e.g. `< | | DSML | | calls>`).
	leftPipes := 0
	for i < len(candidate) {
		if candidate[i] == ' ' || candidate[i] == '\t' {
			if leftPipes > 0 {
				// Could be space between pipes or before DSML; peek ahead.
				i++
				continue
			}
			break
		}
		if !utf8.FullRuneInString(candidate[i:]) {
			return dsmlPrefixPartial, ""
		}
		r, sz := utf8.DecodeRuneInString(candidate[i:])
		if isDSMLPipe(r) {
			leftPipes++
			i += sz
			if leftPipes > 8 {
				return dsmlPrefixNoMatch, ""
			}
			continue
		}
		break
	}
	if leftPipes == 0 {
		return dsmlPrefixNoMatch, ""
	}
	if i >= len(candidate) {
		return dsmlPrefixPartial, ""
	}

	// Literal "DSML"
	const dsmlLit = "DSML"
	rem := candidate[i:]
	if len(rem) < len(dsmlLit) {
		if strings.HasPrefix(dsmlLit, rem) {
			return dsmlPrefixPartial, ""
		}
		return dsmlPrefixNoMatch, ""
	}
	if !strings.HasPrefix(rem, dsmlLit) {
		return dsmlPrefixNoMatch, ""
	}
	i += len(dsmlLit)

	if !skipSpaces(4) {
		return dsmlPrefixNoMatch, ""
	}
	if i >= len(candidate) {
		return dsmlPrefixPartial, ""
	}

	// Right pipe sequence: 1+ '|' or '｜'.
	rightPipes := 0
	for i < len(candidate) {
		if candidate[i] == ' ' || candidate[i] == '\t' {
			if rightPipes > 0 {
				i++
				continue
			}
			break
		}
		if !utf8.FullRuneInString(candidate[i:]) {
			return dsmlPrefixPartial, ""
		}
		r, sz := utf8.DecodeRuneInString(candidate[i:])
		if isDSMLPipe(r) {
			rightPipes++
			i += sz
			if rightPipes > 8 {
				return dsmlPrefixNoMatch, ""
			}
			continue
		}
		break
	}
	if rightPipes == 0 {
		return dsmlPrefixNoMatch, ""
	}
	if i >= len(candidate) {
		return dsmlPrefixPartial, ""
	}

	// Tag name: calls | tool_calls | function_calls | call | tool_call | function_call | invoke
	// Check longer names first so "calls" / "tool_calls" / "function_calls" are not prematurely
	// rejected against their singular prefixes when streaming incrementally.
	tagRem := candidate[i:]
	lowerRem := strings.ToLower(tagRem)

	wrapperNames := []string{"function_calls", "function_call", "tool_calls", "tool_call", "calls", "call"}
	matchedPartialWrapper := false
	for _, wn := range wrapperNames {
		if len(lowerRem) < len(wn) {
			if strings.HasPrefix(wn, lowerRem) {
				matchedPartialWrapper = true
			}
			continue
		}
		if strings.HasPrefix(lowerRem, wn) {
			after := tagRem[len(wn):]
			// If lowerRem is a strict prefix of a longer wrapper (e.g. "call" vs "calls"),
			// wait for the next character to decide unless '>' or whitespace already arrived.
			if after == "" {
				matchedPartialWrapper = true
				continue
			}
			trimmedAfter := strings.TrimLeft(after, " \t\r\n")
			if trimmedAfter == "" {
				if len(after) > 4 {
					return dsmlPrefixNoMatch, ""
				}
				return dsmlPrefixPartial, ""
			}
			if trimmedAfter[0] == '>' {
				if isClose {
					return dsmlPrefixStrayCloseWrapper, wn
				}
				return dsmlPrefixConfirmedWrapper, wn
			}
		}
	}
	if matchedPartialWrapper {
		return dsmlPrefixPartial, ""
	}

	if !isClose {
		const inv = "invoke"
		if len(lowerRem) < len(inv) {
			if strings.HasPrefix(inv, lowerRem) {
				return dsmlPrefixPartial, ""
			}
			return dsmlPrefixNoMatch, ""
		}
		if strings.HasPrefix(lowerRem, inv) {
			after := tagRem[len(inv):]
			if after == "" {
				return dsmlPrefixPartial, ""
			}
			switch after[0] {
			case ' ', '\t', '\r', '\n', '/', '>':
				return dsmlPrefixConfirmedInvoke, inv
			default:
				return dsmlPrefixNoMatch, ""
			}
		}
	}

	return dsmlPrefixNoMatch, ""
}

var reTrailingDSMLClose = regexp.MustCompile(`(?:\s*<\s*/\s*(?:[|｜│┃∣❘ǀ‖¦￨︱⼁]\s*)+DSML(?:\s*[|｜│┃∣❘ǀ‖¦￨︱⼁])+\s*(?:parameter|invoke|calls|tool_calls|function_calls|call|tool_call|function_call)\s*>)+\s*$`)

// DSMLDiagnostic summarizes why DSML-containing text did or did not parse into
// recovered tool calls. All fields are safe for server logs (no parameter body
// or user payload is included).
type DSMLDiagnostic struct {
	Reason        string
	TagsMatched   int
	InvokeNames   []string
	UnallowedName string
	TagSample     string // ASCII-escaped opening DSML tag snippet (bounded)
}

// DiagnoseDSML inspects raw text containing "DSML" to explain why recovery
// failed or succeeded, without exposing parameter bodies.
func DiagnoseDSML(text string, allowed map[string]bool, meta *ToolMeta) DSMLDiagnostic {
	if !strings.Contains(text, "DSML") {
		return DSMLDiagnostic{Reason: "no_dsml"}
	}
	diag := DSMLDiagnostic{
		TagSample: extractDSMLTagSample(text),
	}
	matches := reDSMLTag.FindAllStringSubmatchIndex(text, -1)
	diag.TagsMatched = len(matches)
	if len(matches) == 0 {
		diag.Reason = "no_tags_matched"
		return diag
	}
	seenInv := make(map[string]bool)
	for _, loc := range matches {
		isClose := text[loc[2]:loc[3]] == "/"
		tagName := strings.ToLower(text[loc[4]:loc[5]])
		if !isClose && tagName == "invoke" {
			attrs := parseDSMLAttrs(text[loc[6]:loc[7]])
			if name := strings.TrimSpace(attrs["name"]); name != "" && !seenInv[name] {
				seenInv[name] = true
				diag.InvokeNames = append(diag.InvokeNames, name)
			}
		}
	}
	if len(allowed) == 0 {
		diag.Reason = "empty_allowed_tools"
		return diag
	}
	for _, inv := range diag.InvokeNames {
		if _, ok := ResolveAllowedToolName(inv, allowed, meta); !ok {
			diag.Reason = "unallowed_tool"
			diag.UnallowedName = inv
			return diag
		}
	}
	if _, calls := ExtractDSML(text, allowed, meta); len(calls) > 0 {
		diag.Reason = "extractable"
		return diag
	}
	if len(diag.InvokeNames) == 0 {
		diag.Reason = "no_invoke_tags"
		return diag
	}
	diag.Reason = "malformed_or_unclosed_block"
	return diag
}

func extractDSMLTagSample(text string) string {
	idx := strings.Index(text, "DSML")
	if idx < 0 {
		return ""
	}
	start := idx
	for back := 0; start > 0 && back < 24; back++ {
		start--
		if text[start] == '<' {
			break
		}
	}
	end := idx + 4
	for fwd := 0; end < len(text) && fwd < 64; fwd++ {
		if text[end] == '>' {
			end++
			break
		}
		if text[end] == '\n' || text[end] == '\r' {
			break
		}
		end++
	}
	// Ensure we don't slice mid-rune.
	for start > 0 && !utf8.RuneStart(text[start]) {
		start--
	}
	for end < len(text) && !utf8.RuneStart(text[end]) {
		end++
	}
	return strconv.QuoteToASCII(text[start:end])
}

// SanitizeLeakedDSMLTail strips stray trailing DSML closing tags that an
// upstream parser occasionally leaves glued to the end of a tool argument or
// custom tool input payload.
func SanitizeLeakedDSMLTail(s string) string {
	if s == "" || !strings.Contains(s, "DSML") {
		return s
	}
	return reTrailingDSMLClose.ReplaceAllString(s, "")
}

// RepairFunctionCallArguments cleans leaked DSML fragments inside an upstream
// function_call arguments string when the arguments are not valid JSON.
func RepairFunctionCallArguments(args string) string {
	if args == "" || !strings.Contains(args, "DSML") {
		return args
	}
	trimmed := strings.TrimSpace(args)
	if json.Valid([]byte(trimmed)) {
		return args
	}
	cleaned := strings.TrimSpace(SanitizeLeakedDSMLTail(trimmed))
	if cleaned != "" && json.Valid([]byte(cleaned)) {
		return cleaned
	}
	// If upstream dumped raw <...DSML...parameter> tags directly into arguments,
	// parse the parameter tags into a JSON object.
	synthetic := "<｜DSML｜ calls><｜DSML｜ invoke name=\"_repair\">" + cleaned + "</｜DSML｜ invoke></｜DSML｜ calls>"
	if calls, ok := parseDSMLBlock(synthetic, map[string]bool{"_repair": true}, nil); ok && len(calls) == 1 && calls[0].Arguments != "{}" {
		return calls[0].Arguments
	}
	return args
}

func isDSMLClosingWrapperTag(s string) bool {
	res, _ := matchDSMLTagPrefix(s, true)
	return res == dsmlPrefixStrayCloseWrapper
}

// findClosingDSMLTagEnd returns the byte index immediately after the matching
// closing DSML tag (e.g. `</｜｜DSML｜｜ calls>` or `</｜｜DSML｜｜ invoke>`, or
// self-closing `<｜｜DSML｜｜ invoke .../>` for bare invoke), ignoring any tags
// that appear inside an open `<...parameter>...</...parameter>` body, or -1 if
// not yet present.
func findClosingDSMLTagEnd(buf, tagName string) int {
	matches := reDSMLTag.FindAllStringSubmatchIndex(buf, -1)
	inParam := false
	for _, loc := range matches {
		isClose := buf[loc[2]:loc[3]] == "/"
		name := strings.ToLower(buf[loc[4]:loc[5]])
		isSelfClose := buf[loc[8]:loc[9]] == "/"

		if name == "parameter" {
			if !isClose && !isSelfClose {
				inParam = true
			} else if isClose {
				inParam = false
			}
			continue
		}
		if inParam {
			continue
		}
		if tagName == "invoke" && !isClose && isSelfClose && name == "invoke" {
			return loc[1]
		}
		if isClose && strings.EqualFold(name, tagName) {
			return loc[1]
		}
	}
	return -1
}
