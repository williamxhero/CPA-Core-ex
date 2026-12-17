package chataggregate

import (
	"errors"
	"testing"

	"github.com/MoeForge/moego/ojson"
)

const (
	messageStart = `{"type":"message_start","message":{"id":"msg_local","type":"message","role":"assistant","model":"minimax","content":[],"stop_reason":null,"usage":{"input_tokens":12,"output_tokens":1,"cache_read_input_tokens":8}}}`
	textStart    = `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`
	toolStart    = `{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t","name":"sum","input":{}}}`
	blockStop    = `{"type":"content_block_stop","index":0}`
	messageEnd   = `{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":10}}`
	messageStop  = `{"type":"message_stop"}`
)

func TestMessagesBlocksUsageAndProgress(t *testing.T) {
	c := NewMessages(0)
	for _, tc := range []struct{ frame, kind string }{
		{messageStart, ""},
		{`{"type":"ping"}`, ""},
		{`{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}`, ""},
		{`{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"think"}}`, "reasoning"},
		{`{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig"}}`, ""},
		{`{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"1"}}`, ""},
		{blockStop, ""},
		{`{"type":"content_block_start","index":1,"content_block":{"type":"redacted_thinking","data":"opaque"}}`, ""},
		{`{"type":"content_block_stop","index":1}`, ""},
		{`{"type":"content_block_start","index":2,"content_block":{"type":"text","text":"a"}}`, ""},
		{`{"type":"content_block_delta","index":2,"delta":{"type":"text_delta","text":""}}`, ""},
		{`{"type":"content_block_delta","index":2,"delta":{"type":"text_delta","text":"b"}}`, "text"},
		{`{"type":"content_block_delta","index":2,"delta":{"type":"citations_delta","citation":{"type":"char_location","start_char_index":3}}}`, ""},
		{`{"type":"content_block_stop","index":2}`, ""},
		{`{"type":"content_block_start","index":3,"content_block":{"type":"tool_use","id":"t","name":"lookup","input":{}}}`, ""},
		{`{"type":"content_block_delta","index":3,"delta":{"type":"input_json_delta","partial_json":"{\"a\":"}}`, "tool"},
		{`{"type":"content_block_delta","index":3,"delta":{"type":"input_json_delta","partial_json":"9007199254740993}"}}`, "tool"},
		{`{"type":"content_block_stop","index":3}`, ""},
		{`{"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":10}}`, ""},
		{messageStop, ""},
	} {
		if c.Done() {
			t.Fatalf("premature completion before %s", tc.frame)
		}
		progress, err := c.Add([]byte(tc.frame))
		if err != nil || progress != (tc.kind != "") || MessagesProgressKind([]byte(tc.frame)) != tc.kind {
			t.Fatalf("frame=%s progress=%v kind=%q err=%v", tc.frame, progress, MessagesProgressKind([]byte(tc.frame)), err)
		}
	}
	if !c.Done() {
		t.Fatal("message_stop not terminal")
	}
	result, err := c.Result()
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{
		"type": "message", "role": "assistant", "model": "minimax", "content.#": "4", "stop_reason": "tool_use",
		"content.0.thinking": "think", "content.0.signature": "sig1", "content.1.data": "opaque", "content.2.text": "ab",
		"content.2.citations.0.start_char_index": "3", "content.3.name": "lookup", "content.3.input.a": "9007199254740993",
		"usage.input_tokens": "12", "usage.output_tokens": "10", "usage.cache_read_input_tokens": "8",
	} {
		if got := ojson.GetBytes(result, path).String(); got != want {
			t.Errorf("%s=%q, want %q", path, got, want)
		}
	}
}

func TestMessagesFailureAndTruncation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		frames []string
		want   error
	}{
		{"no terminal", []string{messageStart, textStart, blockStop, messageEnd}, ErrTruncated},
		{"no stop_reason", []string{messageStart, messageStop}, ErrTruncated},
		{"open block", []string{messageStart, textStart, messageEnd, messageStop}, ErrTruncated},
		{"done marker", []string{messageStart, "[DONE]"}, ErrTruncated},
		{"unknown block", []string{messageStart, `{"type":"content_block_start","index":0,"content_block":{"type":"server_tool_use"}}`}, ErrInvalid},
		{"mismatched delta", []string{messageStart, textStart, `{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"x"}}`}, ErrInvalid},
		{"closed block", []string{messageStart, textStart, blockStop, blockStop}, ErrInvalid},
		{"partial arguments", []string{messageStart, toolStart, `{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{"}}`, blockStop}, ErrTruncated},
		{"nonobject arguments", []string{messageStart, toolStart, `{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"[]"}}`, blockStop}, ErrInvalid},
		{"upstream error", []string{messageStart, `{"type":"error","error":{"type":"overloaded_error","message":"busy"}}`, messageStop}, ErrUpstream},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewMessages(0)
			for _, frame := range tc.frames {
				if _, err := c.Add([]byte(frame)); err != nil && !errors.Is(err, tc.want) {
					t.Fatal(err)
				}
			}
			if raw, err := c.Result(); raw != nil || !errors.Is(err, tc.want) {
				t.Fatalf("result %s, err=%v", raw, err)
			}
		})
	}
	c := NewMessages(int64(len(messageStart)))
	if _, err := c.Add([]byte(messageStart)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Add([]byte(messageEnd)); !errors.Is(err, ErrTooLarge) {
		t.Fatal(err)
	}
}
