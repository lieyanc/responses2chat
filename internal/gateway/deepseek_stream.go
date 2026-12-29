package gateway

import (
	"maps"
	"slices"
	"strings"

	"github.com/lieyan/responses2chat/internal/toolbridge"
)

// Reserve positions in the order items are emitted, not the order they finish.
// The client and the next turn must observe the same calls in the same order.
type dsStreamOutput struct {
	raw, rewritten map[string]any
}

type dsStreamOutputs struct {
	items     []dsStreamOutput
	byUpIndex map[int]int
	byID      map[string]int
	doneIDs   map[string]bool
	doneAt    map[int]string
}

func newDSStreamOutputs() *dsStreamOutputs {
	return &dsStreamOutputs{
		byUpIndex: make(map[int]int), byID: make(map[string]int),
		doneIDs: make(map[string]bool), doneAt: make(map[int]string),
	}
}

func (o *dsStreamOutputs) alloc() int {
	idx := len(o.items)
	o.items = append(o.items, dsStreamOutput{})
	return idx
}

func (o *dsStreamOutputs) resolve(id string, up int, hasUp bool) int {
	if idx, ok := o.byID[id]; ok {
		return idx
	}
	idx, ok := o.byUpIndex[up]
	if !hasUp || !ok || o.items[idx].raw != nil {
		idx = o.alloc()
		if hasUp {
			o.byUpIndex[up] = idx
		}
	}
	if id != "" {
		o.byID[id] = idx
	}
	return idx
}

// A pure DSML message can yield several tool items and no message. Remember
// its upstream identity as well so terminal snapshots never recover it twice.
func (o *dsStreamOutputs) markDone(id string, up int, hasUp bool) bool {
	if id != "" && o.doneIDs[id] {
		return false
	}
	if hasUp {
		if prior, seen := o.doneAt[up]; seen && (id == "" || prior == "" || id == prior) {
			return false
		}
		o.doneAt[up] = id
	}
	if id != "" {
		o.doneIDs[id] = true
	}
	return true
}

func (o *dsStreamOutputs) lists() (raw, rewritten []map[string]any) {
	for _, item := range o.items {
		if item.raw != nil {
			raw = append(raw, item.raw)
			rewritten = append(rewritten, item.rewritten)
		}
	}
	return
}

// Each content_index has its own filter. A markup-only part is invisible,
// so downstream content indices are assigned only when a part is emitted.
type dsActiveStreamMessage struct {
	itemID        string
	synthesizedID bool
	upOutIdx      int
	hasUpOutIdx   bool
	downOutIdx    int
	addedPayload  map[string]any
	itemEmitted   bool
	parts         map[int]*dsStreamPart
	content       []any
	emitter       *dsStreamEmitter
	outputs       *dsStreamOutputs
	tr            *dsTransformedRequest
}

type dsStreamPart struct {
	msg                               *dsActiveStreamMessage
	downIdx                           int
	added                             map[string]any
	part                              map[string]any
	filter                            *toolbridge.DSMLStreamFilter
	text                              strings.Builder
	calls                             []toolbridge.DSMLCall
	fed, finished, textDone, partDone bool
}

func (m *dsActiveStreamMessage) start() error {
	if m.itemEmitted {
		return nil
	}
	m.downOutIdx = m.outputs.resolve(m.itemID, m.upOutIdx, m.hasUpOutIdx)
	added := m.addedPayload
	if added == nil {
		added = map[string]any{
			"item": map[string]any{
				"id": m.itemID, "type": "message", "status": "in_progress",
				"role": "assistant", "content": []any{},
			},
		}
	}
	added["output_index"] = m.downOutIdx
	m.itemEmitted = true
	return m.emitter.emit("response.output_item.added", added)
}

func (m *dsActiveStreamMessage) part(idx int, data map[string]any) *dsStreamPart {
	p := m.parts[idx]
	if p == nil {
		p = &dsStreamPart{msg: m, downIdx: -1, part: make(map[string]any)}
		m.parts[idx] = p
	}
	if anns, _ := data["annotations"].([]any); len(anns) == 0 && p.part["annotations"] != nil {
		data = maps.Clone(data)
		delete(data, "annotations")
	}
	maps.Copy(p.part, data)
	if p.part["type"] == nil {
		p.part["type"] = "output_text"
	}
	return p
}

func (p *dsStreamPart) isText() bool {
	return p.part["type"] == "output_text" || p.part["type"] == "text"
}

func (p *dsStreamPart) emit(kind string, event map[string]any) error {
	event["output_index"] = p.msg.downOutIdx
	event["content_index"] = p.downIdx
	event["item_id"] = p.msg.itemID
	return p.msg.emitter.emit(kind, event)
}

func (p *dsStreamPart) start() error {
	if p.downIdx >= 0 {
		return nil
	}
	if err := p.msg.start(); err != nil {
		return err
	}
	p.downIdx = len(p.msg.content)
	p.msg.content = append(p.msg.content, p.part)
	added := p.added
	if added == nil {
		added = map[string]any{}
	}
	part := maps.Clone(p.part)
	if p.isText() {
		part["text"] = ""
		if part["annotations"] == nil {
			part["annotations"] = []any{}
		}
	}
	added["part"] = part
	return p.emit("response.content_part.added", added)
}

func (p *dsStreamPart) write(s string, event map[string]any) error {
	if s == "" {
		return nil
	}
	if err := p.start(); err != nil {
		return err
	}
	p.text.WriteString(s)
	if event == nil {
		event = map[string]any{}
	}
	event["delta"] = s
	return p.emit("response.output_text.delta", event)
}

func (p *dsStreamPart) feed(delta string, event map[string]any) error {
	if delta == "" || p.finished {
		return nil
	}
	if p.filter == nil {
		p.filter = toolbridge.NewDSMLStreamFilter(p.msg.tr.allowedToolNames, p.msg.tr.toolMeta)
	}
	p.fed = true
	return p.write(p.filter.Feed(delta), event)
}

// A full text or part snapshot can be the only source of text. Once deltas
// have been processed, never feed the same text back into the filter.
func (p *dsStreamPart) finishText(fallback string, event map[string]any) error {
	if !p.finished {
		if !p.fed {
			if err := p.feed(fallback, nil); err != nil {
				return err
			}
		}
		p.finished = true
		if p.filter != nil {
			tail, calls := p.filter.Finish()
			p.calls = calls
			p.filter = nil
			if err := p.write(tail, nil); err != nil {
				return err
			}
		}
	}
	p.part["text"] = p.text.String()
	anns, _ := p.part["annotations"].([]any)
	if p.downIdx < 0 && len(p.calls) > 0 && len(anns) == 0 {
		return nil
	}
	if p.textDone {
		return nil
	}
	if err := p.start(); err != nil {
		return err
	}
	p.textDone = true
	if event == nil {
		event = map[string]any{}
	}
	event["text"] = p.text.String()
	return p.emit("response.output_text.done", event)
}

func (p *dsStreamPart) finish(event map[string]any) error {
	if p.isText() {
		if err := p.finishText(stringValue(p.part["text"]), nil); err != nil {
			return err
		}
		if p.downIdx < 0 {
			return nil
		}
		if p.part["annotations"] == nil {
			p.part["annotations"] = []any{}
		}
	} else if err := p.start(); err != nil {
		return err
	}
	if p.partDone {
		return nil
	}
	p.partDone = true
	if event == nil {
		event = map[string]any{}
	}
	event["part"] = p.part
	return p.emit("response.content_part.done", event)
}

func (m *dsActiveStreamMessage) handle(kind string, event map[string]any) error {
	idx, _ := dsIntVal(event["content_index"])
	part, _ := object(event["part"])
	p := m.part(idx, part)
	switch kind {
	case "response.content_part.added":
		p.added = event
		if !p.isText() {
			return p.start()
		}
		return p.feed(stringValue(part["text"]), nil)
	case "response.output_text.delta":
		return p.feed(stringValue(event["delta"]), event)
	case "response.output_text.done":
		return p.finishText(stringValue(event["text"]), event)
	case "response.content_part.done":
		return p.finish(event)
	default:
		if err := p.start(); err != nil {
			return err
		}
		if kind == "response.output_text.annotation.added" && event["annotation"] != nil {
			anns, _ := p.part["annotations"].([]any)
			p.part["annotations"] = append(anns, event["annotation"])
		}
		return p.emit(kind, event)
	}
}

func (m *dsActiveStreamMessage) finish(item map[string]any) ([]toolbridge.DSMLCall, error) {
	switch content := item["content"].(type) {
	case []any:
		for idx, raw := range content {
			if part, ok := object(raw); ok {
				m.part(idx, part)
			}
		}
	case string:
		if content != "" && len(m.parts) <= 1 {
			m.part(0, map[string]any{"text": content})
		}
	}
	var calls []toolbridge.DSMLCall
	for _, idx := range slices.Sorted(maps.Keys(m.parts)) {
		p := m.parts[idx]
		if err := p.finish(nil); err != nil {
			return nil, err
		}
		calls = append(calls, p.calls...)
	}
	if len(calls) > 0 && item["phase"] == "final_answer" {
		item["phase"] = "commentary"
	}
	if len(m.parts) > 0 {
		item["content"] = m.content
	}
	item["id"] = m.itemID
	if len(calls) == 0 || len(m.content) > 0 {
		if err := m.start(); err != nil {
			return nil, err
		}
	}
	return calls, nil
}
