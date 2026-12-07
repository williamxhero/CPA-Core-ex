package auth

import (
	"bytes"
	"encoding/json"
	"strings"
)

type midstreamTextContinueStripper struct {
	remaining string
}

func newMidstreamTextContinueStripper(snap MidstreamForwardedSnapshot) *midstreamTextContinueStripper {
	if snap.AssistantPlainText == "" {
		return nil
	}
	return &midstreamTextContinueStripper{remaining: snap.AssistantPlainText}
}

func (s *midstreamTextContinueStripper) StripPayload(payload []byte) []byte {
	if s == nil || len(payload) == 0 || s.remaining == "" && !s.hasRemaining() {
		return payload
	}
	lines := bytes.Split(payload, []byte("\n"))
	var out bytes.Buffer
	changed := false
	blank := false
	for i, rawLine := range lines {
		if i > 0 {
			if !blank {
				out.WriteByte('\n')
			}
		}
		trimmed := bytes.TrimSpace(rawLine)
		if len(trimmed) == 0 {
			if !blank {
				out.Write(rawLine)
			}
			continue
		}
		data := trimmed
		prefix := ""
		if bytes.HasPrefix(trimmed, []byte("data:")) {
			prefix = "data: "
			data = bytes.TrimSpace(bytes.TrimPrefix(trimmed, []byte("data:")))
		}
		stripped, ok := s.stripSSEData(data)
		if !ok {
			out.Write(rawLine)
			blank = false
			continue
		}
		changed = true
		if len(stripped) == 0 {
			blank = true
			continue
		}
		blank = false
		if prefix != "" {
			out.WriteString(prefix)
		}
		out.Write(stripped)
	}
	if !changed {
		return payload
	}
	result := out.Bytes()
	if len(bytes.TrimSpace(result)) == 0 {
		return nil
	}
	return result
}

func (s *midstreamTextContinueStripper) hasRemaining() bool {
	return s != nil && s.remaining != ""
}

func (s *midstreamTextContinueStripper) stripSSEData(data []byte) ([]byte, bool) {
	if len(data) == 0 {
		return data, false
	}
	if data[0] != '{' {
		stripped := consumeForwardedPrefix(&s.remaining, string(data))
		if stripped == string(data) {
			return data, false
		}
		if stripped == "" {
			return nil, true
		}
		return []byte(stripped), true
	}
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil {
		return data, false
	}
	changed := false
	if choices, ok := obj["choices"].([]any); ok {
		for _, item := range choices {
			choice, ok := item.(map[string]any)
			if !ok {
				continue
			}
			delta, ok := choice["delta"].(map[string]any)
			if !ok {
				continue
			}
			content, ok := delta["content"].(string)
			if !ok || content == "" {
				continue
			}
			stripped := consumeForwardedPrefix(&s.remaining, content)
			if stripped != content {
				changed = true
			}
			if stripped == "" {
				delete(delta, "content")
			} else {
				delta["content"] = stripped
			}
		}
	}
	if eventType, ok := obj["type"].(string); ok {
		switch strings.ToLower(strings.TrimSpace(eventType)) {
		case "response.output_text.delta", "response.refusal.delta":
			if delta, ok := obj["delta"].(string); ok && delta != "" {
				stripped := consumeForwardedPrefix(&s.remaining, delta)
				if stripped != delta {
					changed = true
				}
				if stripped == "" {
					delete(obj, "delta")
				} else {
					obj["delta"] = stripped
				}
			}
		case "content_block_delta":
			delta, _ := obj["delta"].(map[string]any)
			if deltaType, _ := delta["type"].(string); deltaType == "text_delta" {
				if text, _ := delta["text"].(string); text != "" {
					stripped := consumeForwardedPrefix(&s.remaining, text)
					if stripped != text {
						changed = true
					}
					if stripped == "" {
						delete(delta, "text")
					} else {
						delta["text"] = stripped
					}
				}
			}
		}
	}
	if !changed {
		return data, false
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return data, false
	}
	if !midstreamJSONChunkVisible(out) {
		return nil, true
	}
	return out, true
}

func midstreamJSONChunkVisible(data []byte) bool {
	if len(bytes.TrimSpace(data)) == 0 {
		return false
	}
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil || len(obj) == 0 {
		return len(bytes.TrimSpace(data)) > 0
	}
	if choices, ok := obj["choices"].([]any); ok {
		for _, item := range choices {
			choice, ok := item.(map[string]any)
			if !ok {
				continue
			}
			delta, ok := choice["delta"].(map[string]any)
			if !ok || len(delta) == 0 {
				continue
			}
			if content, ok := delta["content"].(string); ok && content != "" {
				return true
			}
			if len(delta) > 0 {
				return true
			}
		}
		return false
	}
	if eventType, ok := obj["type"].(string); ok {
		switch strings.ToLower(strings.TrimSpace(eventType)) {
		case "response.output_text.delta", "response.refusal.delta":
			if delta, ok := obj["delta"].(string); ok && delta != "" {
				return true
			}
			return false
		case "content_block_delta":
			delta, _ := obj["delta"].(map[string]any)
			if text, _ := delta["text"].(string); text != "" {
				return true
			}
		}
	}
	return len(obj) > 0
}

func consumeForwardedPrefix(remaining *string, chunk string) string {
	if remaining == nil || *remaining == "" || chunk == "" {
		return chunk
	}
	rem := *remaining
	if strings.HasPrefix(rem, chunk) {
		*remaining = rem[len(chunk):]
		return ""
	}
	if strings.HasPrefix(chunk, rem) {
		*remaining = ""
		return chunk[len(rem):]
	}
	max := len(rem)
	if len(chunk) < max {
		max = len(chunk)
	}
	for n := max; n > 0; n-- {
		if rem[len(rem)-n:] == chunk[:n] {
			*remaining = rem[:len(rem)-n]
			return chunk[n:]
		}
	}
	*remaining = ""
	return chunk
}