package auth

import (
	"bytes"
	"strconv"
	"strings"

	"github.com/MoeForge/moego/ojson"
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
	if s == nil || len(payload) == 0 || !s.hasRemaining() {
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
	if !ojson.ValidBytes(data) {
		return data, false
	}
	doc := ojson.NewDoc(bytes.Clone(data))
	changed := false
	if choices := doc.Get("choices"); choices.IsArray() {
		for i, item := range choices.Array() {
			if !item.IsObject() {
				continue
			}
			content := item.Get("delta.content")
			text, ok := ojsonString(content)
			if !ok || text == "" {
				continue
			}
			stripped := consumeForwardedPrefix(&s.remaining, text)
			if stripped == text {
				continue
			}
			changed = true
			path := "choices." + strconv.Itoa(i) + ".delta.content"
			var err error
			if stripped == "" {
				err = doc.Delete(path)
			} else {
				err = doc.Set(path, stripped)
			}
			if err != nil {
				return data, false
			}
		}
	}
	if eventType, ok := ojsonString(doc.Get("type")); ok {
		switch strings.ToLower(strings.TrimSpace(eventType)) {
		case "response.output_text.delta", "response.refusal.delta":
			delta := doc.Get("delta")
			text, ok := ojsonString(delta)
			if ok && text != "" {
				stripped := consumeForwardedPrefix(&s.remaining, text)
				if stripped != text {
					changed = true
					var err error
					if stripped == "" {
						err = doc.Delete("delta")
					} else {
						err = doc.Set("delta", stripped)
					}
					if err != nil {
						return data, false
					}
				}
			}
		case "content_block_delta":
			if deltaType, ok := ojsonString(doc.Get("delta.type")); ok && deltaType == "text_delta" {
				textValue := doc.Get("delta.text")
				text, ok := ojsonString(textValue)
				if ok && text != "" {
					stripped := consumeForwardedPrefix(&s.remaining, text)
					if stripped != text {
						changed = true
						var err error
						if stripped == "" {
							err = doc.Delete("delta.text")
						} else {
							err = doc.Set("delta.text", stripped)
						}
						if err != nil {
							return data, false
						}
					}
				}
			}
		}
	}
	if !changed {
		return data, false
	}
	if !midstreamDocVisible(doc) {
		return nil, true
	}
	return doc.Bytes(), true
}

func midstreamDocVisible(doc *ojson.Doc) bool {
	if doc == nil {
		return false
	}
	root := ojson.ParseBytes(doc.Bytes())
	if !root.IsObject() || !ojsonObjectHasMember(root) {
		return false
	}
	if choices := root.Get("choices"); choices.IsArray() {
		for _, item := range choices.Array() {
			delta := item.Get("delta")
			if delta.IsObject() && ojsonObjectHasMember(delta) {
				return true
			}
		}
		return false
	}
	if eventType, ok := ojsonString(root.Get("type")); ok {
		switch strings.ToLower(strings.TrimSpace(eventType)) {
		case "response.output_text.delta", "response.refusal.delta":
			delta := root.Get("delta")
			text, ok := ojsonString(delta)
			return ok && text != ""
		case "content_block_delta":
			text, ok := ojsonString(root.Get("delta.text"))
			return ok && text != ""
		}
	}
	return true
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
