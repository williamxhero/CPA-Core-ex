package chataggregate

import "strings"

type item struct {
	*record
	parts         map[string]map[int]*record
	needsSnapshot bool
}

func (it *item) part(list string, i int) *record {
	if it.parts[list] == nil {
		it.parts[list] = make(map[int]*record)
	}
	if it.parts[list][i] == nil {
		it.parts[list][i] = newRecord()
	}
	return it.parts[list][i]
}

// Merge snapshots by part index. A non-empty snapshot replaces text;
// empty placeholders must not erase deltas from an earlier event.
func (it *item) snapshotItem(src object) error {
	if previous, kind := str(it.fields["type"]), str(src["type"]); previous != "" && kind != "" && previous != kind {
		return ErrInvalid
	}
	for _, list := range []string{"content", "summary"} {
		parts, ok := src[list].([]any)
		if !ok {
			continue
		}
		for i, v := range parts {
			part, ok := v.(object)
			if !ok {
				return ErrInvalid
			}
			it.part(list, i).snapshot(part)
		}
	}
	it.snapshot(src)
	return nil
}

func (c *Collector) output(i int, id string) (*item, error) {
	if id != "" {
		if prev, ok := c.ids[id]; ok {
			i = prev
		}
	}
	it := c.items[i]
	if it == nil {
		it = &item{record: newRecord(), parts: make(map[string]map[int]*record)}
		c.items[i] = it
	}
	if id != "" {
		if existing := str(it.fields["id"]); existing != "" && existing != id {
			return nil, ErrInvalid
		}
		it.fields["id"] = id
		c.ids[id] = i
	}
	return it, nil
}

// Each delta and its .done snapshot refer to the same underlying field.
type field struct{ kind, list, part, key string }

var responseFields = map[string]field{
	"response.output_text":             {"message", "content", "output_text", "text"},
	"response.refusal":                 {"message", "content", "refusal", "refusal"},
	"response.reasoning_text":          {"reasoning", "content", "reasoning_text", "text"},
	"response.reasoning_summary_text":  {"reasoning", "summary", "summary_text", "text"},
	"response.function_call_arguments": {"function_call", "", "", "arguments"},
	"response.custom_tool_call_input":  {"custom_tool_call", "", "", "input"},
}

func (c *Collector) addResponse(typ string, event, response object) error {
	switch typ {
	case "response.created", "response.in_progress", "response.completed", "response.incomplete", "response.done":
		terminal := typ != "response.created" && typ != "response.in_progress"
		if response == nil && terminal {
			return ErrInvalid
		}
		for k, v := range response {
			if k != "output" && (v != nil || c.envelope[k] == nil) {
				c.envelope[k] = v
			}
		}
		if !terminal {
			return nil
		}
		if response["status"] == nil {
			c.envelope["status"] = "completed"
			if typ == "response.incomplete" {
				c.envelope["status"] = "incomplete"
			}
		}
		output, ok := response["output"].([]any)
		if !ok && response["output"] != nil {
			return ErrInvalid
		}
		if !ok && len(c.items) == 0 {
			return ErrInvalid
		}
		for pos, raw := range output {
			obj, ok := raw.(object)
			if !ok {
				return ErrInvalid
			}
			// A compact terminal list may omit earlier items. Resolve IDs
			// before using the array position to avoid duplicate output.
			it, err := c.output(pos, str(obj["id"]))
			if err != nil {
				return err
			}
			if err = it.snapshotItem(obj); err != nil {
				return err
			}
			it.needsSnapshot = false
		}
		c.done = true
		return nil
	}
	idx, err := index(event["output_index"], 0)
	if err != nil {
		return err
	}
	if typ == "response.output_item.added" || typ == "response.output_item.done" {
		obj, ok := event["item"].(object)
		if !ok {
			return ErrInvalid
		}
		if event["output_index"] == nil && str(obj["id"]) != "" {
			idx = len(c.items)
		}
		it, err := c.output(idx, str(obj["id"]))
		if err != nil {
			return err
		}
		if typ == "response.output_item.done" {
			it.needsSnapshot = false
		}
		return it.snapshotItem(obj)
	}
	delta := strings.HasSuffix(typ, ".delta")
	f, known := responseFields[strings.TrimSuffix(strings.TrimSuffix(typ, ".delta"), ".done")]
	switch typ {
	case "response.content_part.added", "response.content_part.done":
		f.list = "content"
	case "response.reasoning_summary_part.added", "response.reasoning_summary_part.done":
		f.list = "summary"
	case "response.output_text.annotation.added":
		f = responseFields["response.output_text"]
	default:
		if delta && !known {
			// A provider extension can still be delivered intact if the
			// provider supplies its native item in a later snapshot.
			it, err := c.output(idx, str(event["item_id"]))
			if err != nil {
				return err
			}
			it.needsSnapshot = true
			return nil
		}
		if !known || (!delta && !strings.HasSuffix(typ, ".done")) {
			return nil
		}
	}
	it, err := c.output(idx, str(event["item_id"]))
	if err != nil {
		return err
	}
	dest := it.record
	if f.list != "" {
		pos, err := index(event[f.list+"_index"], 0)
		if err != nil {
			return err
		}
		dest = it.part(f.list, pos)
		if f.part != "" {
			dest.fields["type"] = f.part
		}
	}
	if f.kind == "" {
		part, ok := event["part"].(object)
		if !ok {
			return ErrInvalid
		}
		dest.snapshot(part)
		f.kind = "message"
		if f.list == "summary" || part["type"] == "reasoning_text" {
			f.kind = "reasoning"
		}
	}
	if it.fields["type"] == nil {
		it.fields["type"] = f.kind
	}
	if typ == "response.output_text.annotation.added" {
		mergeField(dest.fields, "annotations", []any{event["annotation"]})
	} else if delta {
		s, ok := event["delta"].(string)
		if !ok {
			return ErrInvalid
		}
		dest.append(f.key, s)
		if event["logprobs"] != nil {
			mergeField(dest.fields, "logprobs", event["logprobs"])
		}
	} else if known {
		for _, key := range []string{f.key, "name", "logprobs"} {
			if v := event[key]; v != nil {
				dest.snapshot(object{key: v})
			}
		}
	}
	return nil
}

func (c *Collector) finishResponse() error {
	if !c.done {
		return ErrTruncated
	}
	out := make([]object, 0, len(c.items))
	for _, i := range keys(c.items) {
		it := c.items[i]
		if it.needsSnapshot || str(it.fields["type"]) == "" {
			return ErrInvalid
		}
		obj := it.result()
		for list, parts := range it.parts {
			values := make([]object, 0, len(parts))
			for _, j := range keys(parts) {
				values = append(values, parts[j].result())
			}
			obj[list] = values
		}
		if obj["type"] == "message" && obj["role"] == nil {
			obj["role"] = "assistant"
		}
		if obj["status"] == "in_progress" {
			obj["status"] = c.envelope["status"]
		}
		out = append(out, obj)
	}
	c.envelope["object"] = "response"
	c.envelope["output"] = out
	return nil
}
