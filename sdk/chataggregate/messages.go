package chataggregate

import (
	"bytes"
	"maps"
	"strings"

	"github.com/MoeForge/moego/ojson"
)

// Messages collects one native Anthropic Messages stream. A message_delta
// may contain final usage but only message_stop proves a clean end.
type Messages struct {
	remaining int64
	message   object
	blocks    map[int]*messageBlock
	done      bool
	err       error
}

type messageBlock struct {
	*record
	input  strings.Builder
	closed bool
}

func NewMessages(limit int64) *Messages {
	if limit <= 0 {
		limit = 64 << 20
	}
	return &Messages{remaining: limit, blocks: make(map[int]*messageBlock)}
}

func (m *Messages) Done() bool { return m.done || m.err != nil }

// MessagesProgressKind ignores pings, signatures, metadata and cumulative usage.
func MessagesProgressKind(data []byte) string {
	event, _ := decode(data)
	return messagesProgress(event)
}

func messagesProgress(event object) string {
	if event["type"] != "content_block_delta" || event["error"] != nil {
		return ""
	}
	d, _ := event["delta"].(object)
	switch d["type"] {
	case "text_delta":
		if strings.TrimSpace(str(d["text"])) != "" {
			return "text"
		}
	case "thinking_delta":
		if strings.TrimSpace(str(d["thinking"])) != "" {
			return "reasoning"
		}
	case "input_json_delta":
		if strings.TrimSpace(str(d["partial_json"])) != "" {
			return "tool"
		}
	}
	return ""
}

func (m *Messages) Add(data []byte) (bool, error) {
	if m.Done() {
		return false, m.err
	}
	if int64(len(data)) > m.remaining {
		m.err = ErrTooLarge
		return false, m.err
	}
	m.remaining -= int64(len(data))
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return false, nil
	}
	event, err := decode(data)
	switch {
	case bytes.Equal(data, []byte("[DONE]")):
		m.err = ErrTruncated
	case err != nil:
		m.err = err
	case event["type"] == "error" || event["error"] != nil:
		m.err = &UpstreamError{Data: bytes.Clone(data)}
	default:
		m.err = m.consume(event)
	}
	return m.err == nil && messagesProgress(event) != "", m.err
}

func (m *Messages) consume(event object) error {
	typ := str(event["type"])
	if typ == "ping" {
		return nil
	}
	if typ == "message_start" {
		msg, ok := event["message"].(object)
		if !ok || m.message != nil {
			return ErrInvalid
		}
		if parts, ok := msg["content"].([]any); msg["content"] != nil && (!ok || len(parts) > 0) {
			return ErrInvalid
		}
		if _, ok := msg["usage"].(object); !ok && msg["usage"] != nil {
			return ErrInvalid
		}
		if msg["type"] == nil {
			msg["type"] = "message"
		}
		if msg["role"] == nil {
			msg["role"] = "assistant"
		}
		m.message = msg
		return nil
	}
	if m.message == nil {
		return ErrInvalid
	}
	switch typ {
	case "message_delta":
		d, ok := event["delta"].(object)
		if !ok {
			return ErrInvalid
		}
		for k, v := range d {
			switch k {
			case "stop_reason", "stop_sequence", "stop_details", "container", "context_management":
				m.message[k] = v
			default:
				return ErrInvalid
			}
		}
		// Usage is cumulative. Keep input/cache fields absent from later events.
		if event["usage"] != nil {
			next, ok := event["usage"].(object)
			if !ok {
				return ErrInvalid
			}
			usage, _ := m.message["usage"].(object)
			if usage == nil {
				usage = object{}
				m.message["usage"] = usage
			}
			maps.Copy(usage, next)
		}
		return nil
	case "message_stop":
		if str(m.message["stop_reason"]) == "" {
			return ErrTruncated
		}
		for i := range len(m.blocks) {
			if b := m.blocks[i]; b == nil || !b.closed {
				return ErrTruncated
			}
		}
		m.done = true
		return nil
	case "content_block_start", "content_block_delta", "content_block_stop":
		return m.consumeBlock(typ, event)
	default:
		return ErrInvalid
	}
}

func (m *Messages) consumeBlock(typ string, event object) error {
	i, err := index(event["index"], -1)
	if err != nil || i < 0 {
		return ErrInvalid
	}
	b := m.blocks[i]
	if typ == "content_block_start" {
		block, ok := event["content_block"].(object)
		if !ok || b != nil {
			return ErrInvalid
		}
		switch block["type"] {
		case "text", "thinking", "redacted_thinking":
		case "tool_use":
			if str(block["id"]) == "" || str(block["name"]) == "" {
				return ErrInvalid
			}
			if _, ok := block["input"].(object); !ok && block["input"] != nil {
				return ErrInvalid
			}
		default:
			// Do not silently reinterpret provider-hosted tools or exotic blocks.
			return ErrInvalid
		}
		b = &messageBlock{record: newRecord()}
		b.fields = block
		m.blocks[i] = b
		return nil
	}
	if b == nil || b.closed {
		return ErrInvalid
	}
	if typ == "content_block_stop" {
		if b.fields["type"] == "tool_use" {
			if b.input.Len() > 0 {
				args, err := decode([]byte(b.input.String()))
				if err != nil {
					return err
				}
				b.fields["input"] = args
			} else if b.fields["input"] == nil {
				b.fields["input"] = object{}
			}
		}
		b.closed = true
		return nil
	}
	d, _ := event["delta"].(object)
	kind := str(b.fields["type"])
	switch {
	case kind == "text" && d["type"] == "citations_delta":
		citation, ok := d["citation"].(object)
		if !ok {
			return ErrInvalid
		}
		mergeField(b.fields, "citations", []any{citation})
	case kind == "tool_use" && d["type"] == "input_json_delta":
		fragment, ok := d["partial_json"].(string)
		initial, _ := b.fields["input"].(object)
		if !ok || len(initial) > 0 {
			return ErrInvalid
		}
		b.input.WriteString(fragment)
	case kind == "text" && d["type"] == "text_delta",
		kind == "thinking" && (d["type"] == "thinking_delta" || d["type"] == "signature_delta"):
		k := strings.TrimSuffix(str(d["type"]), "_delta")
		s, ok := d[k].(string)
		if !ok {
			return ErrInvalid
		}
		b.append(k, s)
	default:
		return ErrInvalid
	}
	return nil
}

func (m *Messages) Result() ([]byte, error) {
	if m.err != nil {
		return nil, m.err
	}
	if !m.done {
		return nil, ErrTruncated
	}
	content := make([]object, len(m.blocks))
	for i, b := range m.blocks {
		content[i] = b.result()
	}
	m.message["content"] = content
	doc := ojson.NewDocString("{}")
	for key, value := range m.message {
		if err := doc.Set(ojson.Escape(key), value); err != nil {
			return nil, ErrInvalid
		}
	}
	return doc.Bytes(), nil
}
