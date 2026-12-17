package helps

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/chataggregate"
)

// Gemini has no [DONE] marker. A clean EOF must follow the finish reason
// for every observed candidate. Keep reading for cumulative usage snapshots.
type geminiEnvelope = map[string]any
type geminiCandidate struct {
	fields  geminiEnvelope
	parts   []geminiEnvelope
	text    strings.Builder
	thought bool
	pending bool
}
type geminiCollector struct {
	envelope   geminiEnvelope
	candidates map[int]*geminiCandidate
}

func newGeminiCollector() *geminiCollector {
	return &geminiCollector{envelope: geminiEnvelope{}, candidates: map[int]*geminiCandidate{}}
}
func (c *geminiCollector) Done() bool { return false }

func geminiProgress(data []byte) string {
	for _, candidate := range ojson.GetBytesNoCopy(data, "candidates").Array() {
		for _, part := range candidate.Get("content.parts").Array() {
			if strings.TrimSpace(part.Get("text").String()) == "" {
				continue
			}
			if part.Get("thought").Bool() {
				return "reasoning"
			}
			return "text"
		}
	}
	return ""
}

func (c *geminiCandidate) flush() {
	if !c.pending {
		return
	}
	part := geminiEnvelope{"text": c.text.String()}
	if c.thought {
		part["thought"] = true
	}
	c.parts = append(c.parts, part)
	c.text.Reset()
	c.pending = false
}
func (c *geminiCandidate) add(part geminiEnvelope) error {
	text, hasText := part["text"].(string)
	if !hasText && part["thoughtSignature"] == nil {
		return chataggregate.ErrInvalid
	}
	// Preserve signed and annotated part boundaries, including empty text.
	thought, _ := part["thought"].(bool)
	if !hasText || len(part) > 1 && !(len(part) == 2 && thought) {
		c.flush()
		c.parts = append(c.parts, part)
		return nil
	}
	if thought != c.thought {
		c.flush()
	}
	c.thought = thought
	c.pending = true
	c.text.WriteString(text)
	return nil
}

func (c *geminiCollector) Add(data []byte) (bool, error) {
	var event geminiEnvelope
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	err := d.Decode(&event)
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return false, chataggregate.ErrTruncated
	}
	if err != nil || event == nil || len(bytes.TrimSpace(data[d.InputOffset():])) > 0 {
		return false, chataggregate.ErrInvalid
	}
	if event["error"] != nil {
		return false, &chataggregate.UpstreamError{Data: bytes.Clone(data)}
	}
	raw := event["candidates"]
	delete(event, "candidates")
	if usage, ok := event["usageMetadata"].(geminiEnvelope); ok {
		if prev, ok := c.envelope["usageMetadata"].(geminiEnvelope); ok {
			maps.Copy(prev, usage)
			event["usageMetadata"] = prev
		}
	}
	maps.Copy(c.envelope, event)
	if raw == nil {
		return false, nil
	}
	entries, ok := raw.([]any)
	if !ok {
		return false, chataggregate.ErrInvalid
	}
	for pos, v := range entries {
		fields, ok := v.(geminiEnvelope)
		if !ok {
			return false, chataggregate.ErrInvalid
		}
		index := pos
		if n, has := fields["index"]; has {
			number, ok := n.(json.Number)
			if !ok {
				return false, chataggregate.ErrInvalid
			}
			index, err = strconv.Atoi(number.String())
			if err != nil || index < 0 {
				return false, chataggregate.ErrInvalid
			}
		}
		candidate := c.candidates[index]
		if candidate == nil {
			candidate = &geminiCandidate{fields: geminiEnvelope{"index": index}}
			c.candidates[index] = candidate
		}
		if block, has := fields["content"]; has {
			content, ok := block.(geminiEnvelope)
			if !ok {
				return false, chataggregate.ErrInvalid
			}
			if content["role"] != nil && content["role"] != "model" {
				return false, chataggregate.ErrInvalid
			}
			parts, ok := content["parts"].([]any)
			if !ok && content["parts"] != nil {
				return false, chataggregate.ErrInvalid
			}
			for _, v := range parts {
				part, ok := v.(geminiEnvelope)
				if !ok {
					return false, chataggregate.ErrInvalid
				}
				if err = candidate.add(part); err != nil {
					return false, err
				}
			}
			delete(fields, "content")
		}
		maps.Copy(candidate.fields, fields)
	}
	return geminiProgress(data) != "", nil
}

func (c *geminiCollector) Result() ([]byte, error) {
	out := make([]geminiEnvelope, 0, len(c.candidates))
	for _, i := range slices.Sorted(maps.Keys(c.candidates)) {
		item := c.candidates[i]
		reason, _ := item.fields["finishReason"].(string)
		if reason == "" || reason == "FINISH_REASON_UNSPECIFIED" {
			return nil, chataggregate.ErrTruncated
		}
		item.flush()
		if item.parts != nil {
			item.fields["content"] = geminiEnvelope{"role": "model", "parts": item.parts}
		}
		out = append(out, item.fields)
	}
	if len(out) > 0 {
		c.envelope["candidates"] = out
	} else if feedback, ok := c.envelope["promptFeedback"].(geminiEnvelope); !ok || feedback["blockReason"] == nil {
		return nil, chataggregate.ErrTruncated
	}
	doc := ojson.NewDocString("{}")
	for k, v := range c.envelope {
		if err := doc.Set(ojson.Escape(k), v); err != nil {
			return nil, chataggregate.ErrInvalid
		}
	}
	return doc.Bytes(), nil
}
