package chataggregate

import "slices"

type choice struct {
	fields   object
	message  *record
	tools    map[int]*tool
	function *record
	audio    *record
}

type tool struct {
	fields   object
	function *record
	custom   *record
}

func (c *Collector) addChat(event object) error {
	if event["choices"] == nil && event["usage"] == nil {
		return nil
	}
	for k, v := range event {
		switch k {
		case "choices", "object", "obfuscation", "type":
			continue
		}
		if v != nil || c.envelope[k] == nil {
			c.envelope[k] = v
		}
	}
	if event["choices"] == nil {
		return nil
	}
	choices, ok := event["choices"].([]any)
	if !ok {
		return ErrInvalid
	}
	for pos, raw := range choices {
		part, ok := raw.(object)
		if !ok {
			return ErrInvalid
		}
		i, err := index(part["index"], pos)
		if err != nil {
			return err
		}
		ch := c.choices[i]
		if ch == nil {
			ch = &choice{fields: object{"index": i}, message: newRecord(), tools: make(map[int]*tool)}
			ch.message.fields["role"] = "assistant"
			ch.message.fields["content"] = nil
			c.choices[i] = ch
		}
		for k, v := range part {
			switch k {
			case "delta", "message":
				if v == nil {
					continue
				}
				delta, ok := v.(object)
				if !ok {
					return ErrInvalid
				}
				if errDelta := ch.add(delta); errDelta != nil {
					return errDelta
				}
			case "logprobs":
				if lp, ok := v.(object); ok {
					prev, _ := ch.fields[k].(object)
					if prev == nil {
						prev = object{}
					}
					for key, value := range lp {
						mergeField(prev, key, value)
					}
					ch.fields[k] = prev
				} else if ch.fields[k] == nil {
					ch.fields[k] = v
				}
			default:
				mergeField(ch.fields, k, v)
			}
		}
	}
	return nil
}

func mergeField(fields object, k string, v any) {
	if values, ok := v.([]any); ok {
		prev, _ := fields[k].([]any)
		if prev == nil {
			fields[k] = values
		} else {
			fields[k] = append(prev, values...)
		}
	} else if v != nil || fields[k] == nil {
		fields[k] = v
	}
}

func mergeDelta(r **record, value any, fragments ...string) error {
	obj, ok := value.(object)
	if !ok {
		return ErrInvalid
	}
	if *r == nil {
		*r = newRecord()
	}
	for k, v := range obj {
		if s, ok := v.(string); ok && slices.Contains(fragments, k) {
			(*r).append(k, s)
		} else {
			mergeField((*r).fields, k, v)
		}
	}
	return nil
}

func (ch *choice) add(delta object) error {
	for k, v := range delta {
		if v == nil {
			continue
		}
		switch k {
		case "tool_calls":
			calls, ok := v.([]any)
			if !ok {
				return ErrInvalid
			}
			for pos, raw := range calls {
				call, ok := raw.(object)
				if !ok {
					return ErrInvalid
				}
				i, err := index(call["index"], pos)
				if err != nil {
					return err
				}
				t := ch.tools[i]
				if t == nil {
					t = &tool{fields: object{}}
					ch.tools[i] = t
				}
				for key, value := range call {
					switch key {
					case "index":
						continue
					case "function":
						err = mergeDelta(&t.function, value, "name", "arguments")
					case "custom":
						err = mergeDelta(&t.custom, value, "name", "input")
					default:
						mergeField(t.fields, key, value)
					}
					if err != nil {
						return err
					}
				}
			}
		case "function_call":
			if err := mergeDelta(&ch.function, v, "name", "arguments"); err != nil {
				return err
			}
		case "audio":
			if err := mergeDelta(&ch.audio, v, "data", "transcript"); err != nil {
				return err
			}
		case "content", "reasoning_content", "reasoning", "reasoning_text", "refusal":
			if s, ok := v.(string); ok {
				if _, array := ch.message.fields[k].([]any); array {
					return ErrInvalid
				}
				ch.message.append(k, s)
			} else if _, ok := v.([]any); ok && ch.message.deltas[k] == nil {
				mergeField(ch.message.fields, k, v)
			} else {
				return ErrInvalid
			}
		default:
			mergeField(ch.message.fields, k, v)
		}
	}
	return nil
}

func (c *Collector) finishChat() error {
	if len(c.choices) == 0 {
		return ErrTruncated
	}
	choices := make([]object, 0, len(c.choices))
	for _, i := range keys(c.choices) {
		ch := c.choices[i]
		if str(ch.fields["finish_reason"]) == "" {
			return ErrTruncated
		}
		message := ch.message.result()
		if ch.function != nil {
			message["function_call"] = ch.function.result()
		}
		if ch.audio != nil {
			message["audio"] = ch.audio.result()
		}
		if len(ch.tools) > 0 {
			calls := make([]object, 0, len(ch.tools))
			for _, idx := range keys(ch.tools) {
				t := ch.tools[idx]
				if t.function != nil {
					t.fields["function"] = t.function.result()
				}
				if t.custom != nil {
					t.fields["custom"] = t.custom.result()
				}
				calls = append(calls, t.fields)
			}
			message["tool_calls"] = calls
		}
		ch.fields["message"] = message
		choices = append(choices, ch.fields)
	}
	c.envelope["object"] = "chat.completion"
	c.envelope["choices"] = choices
	return nil
}
