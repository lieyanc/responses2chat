package toolbridge

import (
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf16"
)

// JSONInputExtractor incrementally extracts and unescapes the string value of
// the top-level `"input"` JSON property from streamed function_call argument
// chunks (e.g. `{"input": "*** Begin Patch\n..."}`). It handles arbitrary chunk
// splits including escape sequences and UTF-16 surrogate pairs.
type JSONInputExtractor struct {
	state int

	keyBuf     strings.Builder
	keyEscaped bool

	valEscaped bool
	inUnicode  bool
	uniBuf     [4]byte
	uniLen     int
	pendingSur rune

	skipDepth  int
	skipString bool
	skipEscape bool

	done bool
}

const (
	extWaitObj = iota
	extWaitKeyOrEnd
	extInKey
	extWaitColon
	extWaitValStart
	extInInputString
	extSkipVal
	extDone
)

// Feed consumes the next JSON fragment and returns newly decoded characters
// belonging to the `"input"` string value.
func (e *JSONInputExtractor) Feed(chunk string) string {
	if e.done || chunk == "" {
		return ""
	}
	var out strings.Builder
	for i := 0; i < len(chunk); i++ {
		c := chunk[i]
		switch e.state {
		case extWaitObj:
			if c == '{' {
				e.state = extWaitKeyOrEnd
			}
		case extWaitKeyOrEnd:
			if c == '"' {
				e.keyBuf.Reset()
				e.keyEscaped = false
				e.state = extInKey
			} else if c == '}' {
				e.state = extDone
				e.done = true
			}
		case extInKey:
			if e.keyEscaped {
				e.keyBuf.WriteByte(c)
				e.keyEscaped = false
			} else if c == '\\' {
				e.keyEscaped = true
			} else if c == '"' {
				e.state = extWaitColon
			} else {
				e.keyBuf.WriteByte(c)
			}
		case extWaitColon:
			if c == ':' {
				e.state = extWaitValStart
			}
		case extWaitValStart:
			if isJSONSpace(c) {
				continue
			}
			if e.keyBuf.String() == "input" && c == '"' {
				e.state = extInInputString
				continue
			}
			e.state = extSkipVal
			e.skipDepth = 0
			e.skipString = false
			e.skipEscape = false
			e.feedSkipByte(c)
		case extInInputString:
			if e.inUnicode {
				e.uniBuf[e.uniLen] = c
				e.uniLen++
				if e.uniLen == 4 {
					e.inUnicode = false
					e.uniLen = 0
					if v, err := strconv.ParseUint(string(e.uniBuf[:]), 16, 16); err == nil {
						r := rune(v)
						if e.pendingSur != 0 {
							if utf16.IsSurrogate(r) {
								out.WriteRune(utf16.DecodeRune(e.pendingSur, r))
							} else {
								out.WriteRune(e.pendingSur)
								out.WriteRune(r)
							}
							e.pendingSur = 0
						} else if utf16.IsSurrogate(r) {
							e.pendingSur = r
						} else {
							out.WriteRune(r)
						}
					}
				}
				continue
			}
			if e.valEscaped {
				e.valEscaped = false
				if e.pendingSur != 0 && c != 'u' {
					out.WriteRune(e.pendingSur)
					e.pendingSur = 0
				}
				switch c {
				case '"', '\\', '/':
					out.WriteByte(c)
				case 'b':
					out.WriteByte('\b')
				case 'f':
					out.WriteByte('\f')
				case 'n':
					out.WriteByte('\n')
				case 'r':
					out.WriteByte('\r')
				case 't':
					out.WriteByte('\t')
				case 'u':
					e.inUnicode = true
					e.uniLen = 0
				default:
					out.WriteByte(c)
				}
				continue
			}
			if c == '\\' {
				e.valEscaped = true
			} else if c == '"' {
				if e.pendingSur != 0 {
					out.WriteRune(e.pendingSur)
					e.pendingSur = 0
				}
				e.state = extDone
				e.done = true
			} else {
				if e.pendingSur != 0 {
					out.WriteRune(e.pendingSur)
					e.pendingSur = 0
				}
				out.WriteByte(c)
			}
		case extSkipVal:
			e.feedSkipByte(c)
		case extDone:
			return out.String()
		}
	}
	return out.String()
}

func (e *JSONInputExtractor) feedSkipByte(c byte) {
	if e.skipString {
		if e.skipEscape {
			e.skipEscape = false
			return
		}
		if c == '\\' {
			e.skipEscape = true
		} else if c == '"' {
			e.skipString = false
		}
		return
	}
	switch c {
	case '"':
		e.skipString = true
	case '{', '[':
		e.skipDepth++
	case '}', ']':
		if e.skipDepth > 0 {
			e.skipDepth--
		} else if c == '}' {
			e.state = extDone
			e.done = true
		}
	case ',':
		if e.skipDepth == 0 {
			e.state = extWaitKeyOrEnd
		}
	}
}

func isJSONSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}

// ExtractWrappedCustomInput parses the JSON object produced by a bridged
// custom tool function call (`{"input": "..."}`) and returns the raw freeform
// payload string. It also handles nested `{"arguments": {"input": "..."}}`
// wrappers, single-key string wrappers (`{"code": "..."}`), truncated JSON
// strings, and stray trailing DSML closing tags.
func ExtractWrappedCustomInput(argsJSON string) string {
	return SanitizeLeakedDSMLTail(UnwrapCustomInput(SanitizeLeakedDSMLTail(argsJSON)))
}

// UnwrapCustomInput decodes the function wrapper without interpreting any
// markup inside the payload.
func UnwrapCustomInput(argsJSON string) string {
	if extracted, ok := extractCustomInputFromJSON(argsJSON); ok {
		return extracted
	}
	// Fallback for truncated JSON like `{"input":"const x = 1;...`
	if strings.HasPrefix(strings.TrimSpace(argsJSON), "{") {
		var ext JSONInputExtractor
		if partial := ext.Feed(argsJSON); partial != "" {
			return partial
		}
	}
	return argsJSON
}

func extractCustomInputFromJSON(raw string) (string, bool) {
	var obj map[string]any
	if err := json.Unmarshal([]byte(raw), &obj); err != nil || obj == nil {
		return "", false
	}
	return extractCustomInputFromMap(obj, 0)
}

func extractCustomInputFromMap(obj map[string]any, depth int) (string, bool) {
	if obj == nil || depth > 2 {
		return "", false
	}
	if v, ok := obj["input"]; ok {
		if s, ok := v.(string); ok {
			return s, true
		}
		if b, err := json.Marshal(v); err == nil {
			return string(b), true
		}
	}
	// Handle nested {"arguments": {"input": "..."}} or {"args": {"input": "..."}}
	for _, wrapperKey := range []string{"arguments", "args"} {
		if nested, ok := obj[wrapperKey]; ok {
			switch nv := nested.(type) {
			case map[string]any:
				if s, ok := extractCustomInputFromMap(nv, depth+1); ok {
					return s, true
				}
			case string:
				if s, ok := extractCustomInputFromJSON(nv); ok {
					return s, true
				}
			}
		}
	}
	if len(obj) == 1 {
		for _, v := range obj {
			if s, ok := v.(string); ok {
				return s, true
			}
		}
	}
	return "", false
}
