package chataggregate

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
)

func feed(t *testing.T, c *Collector, events ...string) {
	t.Helper()
	for i, event := range events {
		p, err := c.Add([]byte(event))
		if err != nil {
			t.Fatalf("event %d: %v", i, err)
		}
		if p != Progress(c.responses, []byte(event)) {
			t.Fatalf("event %d: inconsistent progress", i)
		}
	}
}

func check(t *testing.T, c *Collector, want map[string]string) {
	t.Helper()
	result, err := c.Result()
	if err != nil || !json.Valid(result) {
		t.Fatalf("result = %s, %v", result, err)
	}
	for path, s := range want {
		if got := ojson.GetBytes(result, path); !got.Exists() || got.String() != s {
			t.Errorf("%s = %q, want %q in %s", path, got.String(), s, result)
		}
	}
}

func TestChatChoicesToolsAndUsageTrailer(t *testing.T) {
	c := New(false, 0)
	feed(t, c,
		`{"id":"c","object":"chat.completion.chunk","model":"m","created":9007199254740993,"choices":[{"index":1,"delta":{"role":"assistant","reasoning_content":"think"}},{"index":0,"delta":{"content":"ho"},"logprobs":{"content":[{"token":"ho"}]}}]}`,
		`{"choices":[{"index":1,"delta":{"reasoning_content":"ing","tool_calls":[{"index":1,"id":"b","type":"function","function":{"name":"get","arguments":"{\"q\":"}},{"index":0,"id":"a","type":"custom","custom":{"name":"other","input":"x"}}]}},{"index":0,"delta":{"content":"ho"},"logprobs":{"content":[{"token":"ho"}]},"finish_reason":"stop"}],"usage":{"total_tokens":5}}`,
		`{"choices":[{"index":1,"delta":{"tool_calls":[{"index":0,"custom":{"input":"y"}},{"index":1,"function":{"name":"City","arguments":"1}"}}]},"finish_reason":"tool_calls"}]}`)
	if c.Done() {
		t.Fatal("finish_reason consumed usage trailer")
	}
	feed(t, c, `{"choices":[],"usage":{"total_tokens":10,"completion_tokens_details":{"reasoning_tokens":4}}}`, "[DONE]")
	if !c.Done() {
		t.Fatal("missing terminal marker")
	}
	check(t, c, map[string]string{
		"object": "chat.completion", "id": "c", "model": "m", "created": "9007199254740993",
		"choices.#": "2", "choices.0.message.content": "hoho", "choices.0.logprobs.content.#": "2",
		"choices.1.message.reasoning_content": "thinking", "choices.1.finish_reason": "tool_calls",
		"choices.1.message.tool_calls.0.id": "a", "choices.1.message.tool_calls.0.custom.input": "xy",
		"choices.1.message.tool_calls.1.function.name": "getCity", "choices.1.message.tool_calls.1.function.arguments": `{"q":1}`,
		"usage.total_tokens": "10", "usage.completion_tokens_details.reasoning_tokens": "4",
	})
	result, _ := c.Result()
	for _, path := range []string{"choices.0.delta", "choices.1.message.tool_calls.0.index"} {
		if ojson.GetBytes(result, path).Exists() {
			t.Fatalf("stream-only field %s leaked", path)
		}
	}
}

func TestChatEOFAndEmptyLength(t *testing.T) {
	c := New(false, 0)
	feed(t, c, `{"choices":[{"delta":{"reasoning":"x"},"finish_reason":"length"}]}`)
	check(t, c, map[string]string{"choices.0.message.content": "", "choices.0.message.reasoning": "x", "choices.0.finish_reason": "length"})
	c = New(false, 0)
	feed(t, c, `{"choices":[{"delta":{"function_call":{"name":"fn","arguments":"{"}}}]}`,
		`{"choices":[{"delta":{"function_call":{"arguments":"}"}},"finish_reason":"function_call"}]}`)
	check(t, c, map[string]string{"choices.0.message.function_call.arguments": "{}", "choices.0.message.function_call.name": "fn"})
}

func TestResponsesMergeTerminalAndSnapshots(t *testing.T) {
	c := New(true, 0)
	feed(t, c,
		`{"type":"response.created","response":{"id":"r","model":"m","status":"in_progress"}}`,
		`{"type":"response.output_item.added","output_index":0,"item":{"id":"rs","type":"reasoning","summary":[],"encrypted_content":"opaque"}}`,
		`{"type":"response.reasoning_summary_text.delta","item_id":"rs","summary_index":0,"delta":"think"}`,
		`{"type":"response.reasoning_summary_text.done","item_id":"rs","summary_index":0,"text":"thinking"}`,
		`{"type":"response.reasoning_text.delta","item_id":"rs","content_index":0,"delta":"detail"}`,
		`{"type":"response.output_text.delta","item_id":"msg","output_index":1,"content_index":1,"delta":"two"}`,
		`{"type":"response.output_text.delta","item_id":"msg","output_index":1,"content_index":0,"delta":"o"}`,
		`{"type":"response.output_text.done","item_id":"msg","output_index":1,"text":"one"}`,
		`{"type":"response.content_part.done","item_id":"msg","output_index":1,"part":{"type":"output_text","text":"one","annotations":[{"type":"url_citation"}]}}`,
		`{"type":"response.output_item.done","output_index":1,"item":{"id":"msg","type":"message","content":[{"type":"output_text","text":"one"}]}}`,
		`{"type":"response.output_item.added","output_index":2,"item":{"id":"f","type":"function_call","call_id":"c","name":"calc","arguments":"","status":"in_progress"}}`,
		`{"type":"response.function_call_arguments.delta","item_id":"f","delta":"{"}`,
		`{"type":"response.function_call_arguments.delta","item_id":"f","delta":"}"}`,
		`{"type":"response.output_item.done","output_index":2,"item":{"id":"f","type":"function_call","arguments":""}}`,
		`{"type":"response.completed","response":{"status":"completed","output":[{"type":"message","id":"msg","content":[{"type":"output_text","text":"final"}]},{"type":"function_call","id":"f","arguments":""}],"usage":{"output_tokens":120,"output_tokens_details":{"reasoning_tokens":90}}}}`)
	if !c.Done() {
		t.Fatal("terminal response did not close the stream")
	}
	check(t, c, map[string]string{
		"id": "r", "model": "m", "status": "completed", "output.#": "3",
		"output.0.summary.0.text": "thinking", "output.0.content.0.text": "detail", "output.0.encrypted_content": "opaque",
		"output.1.content.#": "2", "output.1.content.0.text": "final", "output.1.content.1.text": "two",
		"output.1.content.0.annotations.0.type": "url_citation", "output.1.role": "assistant",
		"output.2.arguments": "{}", "output.2.name": "calc", "output.2.call_id": "c", "output.2.status": "completed",
		"usage.output_tokens": "120", "usage.output_tokens_details.reasoning_tokens": "90",
	})
}

func TestResponsesIncompleteAndFinalOnly(t *testing.T) {
	c := New(true, 0)
	feed(t, c, `{"type":"response.incomplete","response":{"incomplete_details":{"reason":"max_output_tokens"},"output":[]}}`)
	check(t, c, map[string]string{"status": "incomplete", "output.#": "0", "incomplete_details.reason": "max_output_tokens"})
	c = New(true, 0)
	feed(t, c, `{"type":"response.completed","response":{"output":[{"type":"custom_tool_call","input":"x"},{"type":"web_search_call","status":"completed","action":{"query":"example"}}]}}`)
	check(t, c, map[string]string{"output.#": "2", "output.0.input": "x", "output.1.action.query": "example"})
}

func TestErrorClassificationAndBounds(t *testing.T) {
	for _, tc := range []struct {
		name      string
		responses bool
		data      string
		want      error
	}{
		{"empty", false, "", ErrTruncated},
		{"done only", false, "[DONE]", ErrTruncated},
		{"one unfinished", false, `{"choices":[{"index":0,"finish_reason":"stop"},{"index":1,"delta":{"content":"a"}}]}`, io.ErrUnexpectedEOF},
		{"missing terminal", true, `{"type":"response.output_text.done","text":"x"}`, ErrTruncated},
		{"done without response", true, "[DONE]", ErrTruncated},
		{"cut inside event", false, `{"choices":`, ErrTruncated},
		{"invalid", false, `{"choices":]}`, ErrInvalid},
		{"multiple values", false, `{}{}`, ErrInvalid},
		{"negative", true, `{"type":"response.output_text.delta","output_index":-1,"delta":"x"}`, ErrInvalid},
		{"malformed terminal", true, `{"type":"response.completed"}`, ErrInvalid},
		{"empty terminal", true, `{"type":"response.completed","response":{}}`, ErrInvalid},
		{"error", false, `{"error":{"message":"private","code":"insufficient_quota"}}`, ErrUpstream},
		{"response error", true, `{"type":"response.failed","response":{"error":{"message":"private"}}}`, ErrUpstream},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := New(tc.responses, 0)
			data := []byte(tc.data)
			_, err := c.Add(data)
			if err != nil && !errors.Is(err, tc.want) {
				t.Fatalf("Add: %v", err)
			}
			if tc.want == ErrUpstream {
				var up *UpstreamError
				clear(data)
				if !errors.As(err, &up) || !bytes.Equal(up.Data, []byte(tc.data)) || strings.Contains(err.Error(), "private") {
					t.Fatalf("upstream classification: %v", err)
				}
			}
			if result, err := c.Result(); result != nil || !errors.Is(err, tc.want) {
				t.Fatalf("got %s, %v; want %v", result, err, tc.want)
			}
		})
	}
	c := New(false, 3)
	feed(t, c, "{}")
	if _, err := c.Add([]byte("{}")); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("limit: %v", err)
	}
	if _, err := c.Add([]byte("[DONE]")); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("lost error: %v", err)
	}
}

func TestUnknownDeltaRequiresNativeSnapshot(t *testing.T) {
	const delta = `{"type":"response.opaque.delta","item_id":"x","delta":"a"}`
	c := New(true, 0)
	feed(t, c, delta, `{"type":"response.completed","response":{"output":[]}}`)
	if raw, err := c.Result(); raw != nil || !errors.Is(err, ErrInvalid) {
		t.Fatalf("silently lost delta: %s %v", raw, err)
	}
	c = New(true, 0)
	feed(t, c, delta, `{"type":"response.completed","response":{"output":[{"type":"opaque","id":"x","native":"a"}]}}`)
	check(t, c, map[string]string{"output.#": "1", "output.0.native": "a"})
}

func TestSemanticProgress(t *testing.T) {
	for _, tc := range []struct {
		responses  bool
		data, want string
	}{
		{false, `{"choices":[{"delta":{"role":"assistant","content":""}}]}`, ""},
		{false, `{"choices":[{"delta":{"tool_calls":[{"id":"t","function":{"name":"calc"}}]}}]}`, ""},
		{false, `{"choices":[],"usage":{"total_tokens":7}}`, ""},
		{false, `{"choices":[{"delta":{"reasoning_content":"think"}}]}`, "reasoning"},
		{false, `{"choices":[{},{"delta":{"content":" "}}]}`, ""},
		{false, `{"choices":[{},{"delta":{"content":" word"}}]}`, "text"},
		{false, `{"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"{"}}]}}]}`, "tool"},
		{true, `{"type":"response.reasoning_summary_text.delta","delta":"x"}`, "reasoning"},
		{true, `{"type":"response.output_text.delta","delta":"x"}`, "text"},
		{true, `{"type":"response.function_call_arguments.delta","delta":"{}"}`, "tool"},
		{true, `{"type":"response.custom_tool_call_input.delta","delta":"x"}`, "tool"},
		{true, `{"type":"response.output_text.done","text":"already sent"}`, ""},
		{true, `{"type":"response.in_progress","delta":"status"}`, ""},
		{true, `{"type":"response.reasoning_text.delta","delta":""}`, ""},
		{true, `{"type":"keepalive"}`, ""},
		{true, "[DONE]", ""},
		{false, "", ""},
	} {
		if got := ProgressKind(tc.responses, []byte(tc.data)); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.data, got, tc.want)
		}
	}
}
