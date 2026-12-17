package chataggregate

import "strings"

// Progress reports semantic deltas only. Status, snapshots, tool metadata
// and repeated completion events do not extend an idle deadline.
func Progress(responses bool, data []byte) bool {
	return ProgressKind(responses, data) != ""
}

// ProgressKind classifies an SSE data payload as reasoning, text or tool.
// Empty means that no new output was observed.
func ProgressKind(responses bool, data []byte) string {
	event, _ := decode(data)
	return progressKind(responses, event)
}

func progressKind(responses bool, event object) string {
	if event["error"] != nil || event["type"] == "error" {
		return ""
	}
	if responses {
		name, ok := strings.CutSuffix(str(event["type"]), ".delta")
		if !ok || strings.TrimSpace(str(event["delta"])) == "" {
			return ""
		}
		switch responseFields[name].kind {
		case "message":
			return "text"
		case "reasoning":
			return "reasoning"
		case "function_call", "custom_tool_call":
			return "tool"
		}
		return ""
	}
	choices, _ := event["choices"].([]any)
	for _, raw := range choices {
		part, _ := raw.(object)
		d, _ := part["delta"].(object)
		for _, k := range []string{"content", "refusal", "reasoning_content", "reasoning", "reasoning_text", "reasoning_details"} {
			visible := strings.TrimSpace(str(d[k])) != ""
			parts, _ := d[k].([]any)
			for _, raw := range parts {
				obj, _ := raw.(object)
				if strings.TrimSpace(str(obj["text"])) != "" || strings.TrimSpace(str(obj["summary"])) != "" {
					visible = true
					break
				}
			}
			if visible {
				if k == "content" || k == "refusal" {
					return "text"
				}
				return "reasoning"
			}
		}
		legacy, _ := d["function_call"].(object)
		if strings.TrimSpace(str(legacy["arguments"])) != "" {
			return "tool"
		}
		calls, _ := d["tool_calls"].([]any)
		for _, raw := range calls {
			t, _ := raw.(object)
			fn, _ := t["function"].(object)
			custom, _ := t["custom"].(object)
			if strings.TrimSpace(str(fn["arguments"])) != "" || strings.TrimSpace(str(custom["input"])) != "" {
				return "tool"
			}
		}
	}
	return ""
}
