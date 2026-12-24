package gateway

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// sseFrame holds a single parsed Server-Sent Events frame.
type sseFrame struct {
	Event string
	Data  string
	ID    string
	Retry string
}

// sseFrameReader reads SSE frames via bufio.Reader without bufio.Scanner's
// 64 KiB token limit while enforcing maxEventBytes per frame.
type sseFrameReader struct {
	br            *bufio.Reader
	maxEventBytes int64
}

func newSSEFrameReader(r io.Reader, maxEventBytes int64) *sseFrameReader {
	if maxEventBytes <= 0 {
		maxEventBytes = defaultMaxUpstreamBodySize
	}
	return &sseFrameReader{
		br:            bufio.NewReaderSize(r, 64<<10),
		maxEventBytes: maxEventBytes,
	}
}

func (r *sseFrameReader) Next() (sseFrame, error) {
	var ev sseFrame
	var dataLines []string
	var frameBytes int64
	hasContent := false

	for {
		lineBytes, err := r.br.ReadBytes('\n')
		if len(lineBytes) > 0 {
			frameBytes += int64(len(lineBytes))
			if frameBytes > r.maxEventBytes {
				return sseFrame{}, fmt.Errorf("upstream SSE event exceeds %d bytes", r.maxEventBytes)
			}
			line := string(bytes.TrimRight(lineBytes, "\r\n"))
			if line == "" {
				if hasContent {
					ev.Data = strings.Join(dataLines, "\n")
					return ev, nil
				}
				if err != nil {
					return sseFrame{}, err
				}
				continue
			}
			if strings.HasPrefix(line, ":") {
				if err != nil {
					if hasContent {
						ev.Data = strings.Join(dataLines, "\n")
						return ev, nil
					}
					return sseFrame{}, err
				}
				continue
			}

			field, value, found := strings.Cut(line, ":")
			if found && strings.HasPrefix(value, " ") {
				value = value[1:]
			}
			switch field {
			case "event":
				ev.Event = value
				hasContent = true
			case "data":
				dataLines = append(dataLines, value)
				hasContent = true
			case "id":
				ev.ID = value
				hasContent = true
			case "retry":
				ev.Retry = value
				hasContent = true
			}
		}

		if err != nil {
			if err == io.EOF && hasContent {
				ev.Data = strings.Join(dataLines, "\n")
				return ev, nil
			}
			return sseFrame{}, err
		}
	}
}

func writeSSEFrame(w http.ResponseWriter, flusher http.Flusher, ev sseFrame) error {
	var buf bytes.Buffer
	if ev.Event != "" {
		buf.WriteString("event: ")
		buf.WriteString(ev.Event)
		buf.WriteByte('\n')
	}
	if ev.ID != "" {
		buf.WriteString("id: ")
		buf.WriteString(ev.ID)
		buf.WriteByte('\n')
	}
	if ev.Retry != "" {
		buf.WriteString("retry: ")
		buf.WriteString(ev.Retry)
		buf.WriteByte('\n')
	}
	for _, line := range strings.Split(ev.Data, "\n") {
		buf.WriteString("data: ")
		buf.WriteString(line)
		buf.WriteByte('\n')
	}
	buf.WriteByte('\n')

	if _, err := w.Write(buf.Bytes()); err != nil {
		return err
	}
	if flusher != nil {
		flusher.Flush()
	}
	return nil
}

func marshalJSONNoEscape(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte{'\n'}), nil
}
