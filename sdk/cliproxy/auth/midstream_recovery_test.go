package auth

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func sse(lines ...string) []byte {
	var b strings.Builder
	for _, line := range lines {
		b.WriteString("data: ")
		b.WriteString(line)
		b.WriteString("\n\n")
	}
	return []byte(b.String())
}

func TestClassifyMidstreamForwarded_None(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
	}{
		{"empty", nil},
		{"responses_created_only", sse(`{"type":"response.created","response":{"id":"r1"}}`)},
		{"responses_reasoning_only", sse(`{"type":"response.reasoning_text.delta","delta":"private reasoning"}`)},
		{"responses_reasoning_summary", sse(`{"type":"response.reasoning_summary_text.delta","delta":"summary"}`)},
		{"chat_reasoning_only", sse(`{"choices":[{"index":0,"delta":{"reasoning_content":"think"}}]}`)},
		{"claude_thinking_only", sse(`{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"visible"}}`)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			class, snap := ClassifyMidstreamForwarded(tc.payload)
			if class != MidstreamRecoveryNone {
				t.Fatalf("class = %q, want %q", class, MidstreamRecoveryNone)
			}
			if snap.AssistantPlainText != "" {
				t.Fatalf("unexpected assistant text: %q", snap.AssistantPlainText)
			}
			if got := MidstreamRecoveryObservedMode(class); got != "original_resend" {
				t.Fatalf("observed mode = %q, want original_resend", got)
			}
		})
	}
}

func TestClassifyMidstreamForwarded_TextContinue(t *testing.T) {
	cases := []struct {
		name     string
		payload  []byte
		wantText string
	}{
		{
			name:     "responses_output_text",
			payload:  sse(`{"type":"response.output_text.delta","delta":"Hello "}`, `{"type":"response.output_text.delta","delta":"world"}`),
			wantText: "Hello world",
		},
		{
			name:     "responses_refusal",
			payload:  sse(`{"type":"response.refusal.delta","delta":"cannot"}`),
			wantText: "cannot",
		},
		{
			name:     "chat_completion_content",
			payload:  sse(`{"choices":[{"index":0,"delta":{"content":"partial "}}]}`, `{"choices":[{"index":0,"delta":{"content":"answer"}}]}`),
			wantText: "partial answer",
		},
		{
			name:     "claude_text_delta",
			payload:  sse(`{"type":"content_block_delta","delta":{"type":"text_delta","text":"Hi"}}`),
			wantText: "Hi",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			class, snap := ClassifyMidstreamForwarded(tc.payload)
			if class != MidstreamRecoveryTextContinue {
				t.Fatalf("class = %q, want %q", class, MidstreamRecoveryTextContinue)
			}
			if snap.AssistantPlainText != tc.wantText {
				t.Fatalf("assistant text = %q, want %q", snap.AssistantPlainText, tc.wantText)
			}
			if got := MidstreamRecoveryObservedMode(class); got != "text_continue" {
				t.Fatalf("observed mode = %q, want text_continue", got)
			}
		})
	}
}

func TestClassifyMidstreamForwarded_ToolResend(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
	}{
		{
			name:    "responses_empty_function_preamble",
			payload: sse(`{"type":"response.output_item.done","item":{"type":"function_call","id":"discarded","arguments":""}}`),
		},
		{
			name: "responses_incomplete_function_call",
			payload: sse(
				`{"type":"response.output_item.added","item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","status":"in_progress"}}`,
				`{"type":"response.function_call_arguments.delta","delta":"{\"key\":"}`,
			),
		},
		{
			name: "chat_incomplete_tool_calls",
			payload: sse(
				`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"lookup","arguments":"{\"a\""}}]}}]}`,
			),
		},
		{
			name: "text_then_incomplete_tool_prefers_tool_resend",
			payload: sse(
				`{"type":"response.output_text.delta","delta":"draft "}`,
				`{"type":"response.output_item.added","item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","status":"in_progress"}}`,
			),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			class, snap := ClassifyMidstreamForwarded(tc.payload)
			if class != MidstreamRecoveryToolResend {
				t.Fatalf("class = %q, want %q", class, MidstreamRecoveryToolResend)
			}
			if got := MidstreamRecoveryObservedMode(class); got != "tool_resend" {
				t.Fatalf("observed mode = %q, want tool_resend", got)
			}
			_ = snap
		})
	}
}

func TestClassifyMidstreamForwarded_CompletedToolBlocksReplay(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload []byte
	}{
		{
			name:    "responses_statusless_callable",
			payload: sse(`{"type":"response.output_item.done","item":{"type":"function_call","name":"lookup","call_id":"call_1","arguments":"{}"}}`),
		},
		{
			name: "responses_empty_final_item_after_deltas",
			payload: sse(
				`{"type":"response.output_item.added","item":{"type":"function_call","name":"lookup","call_id":"call_1"}}`,
				`{"type":"response.function_call_arguments.delta","delta":"{}"}`,
				`{"type":"response.output_item.done","item":{"type":"function_call","arguments":""}}`,
			),
		},
		{
			name: "chat_finish_precedes_other_partial_output",
			payload: sse(
				`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"lookup","arguments":"{}"}}]}}]}`,
				`{"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
				`{"choices":[{"index":1,"delta":{"content":"partial"}}]}`,
			),
		},
		{
			name:    "legacy_chat_function_call_finish",
			payload: sse(`{"choices":[{"index":0,"delta":{},"finish_reason":"function_call"}]}`),
		},
		{
			name: "chat_callable_arguments_before_finish",
			payload: sse(
				`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"lookup","arguments":"{\"x\":"}}]}}]}`,
				`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}}]}`,
			),
		},
		{
			name: "responses_completed_output_item",
			payload: sse(
				`{"type":"response.output_item.added","item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","status":"in_progress"}}`,
				`{"type":"response.function_call_arguments.delta","delta":"{}"}`,
				`{"type":"response.output_item.done","item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{}","status":"completed"}}`,
				`{"type":"response.output_item.added","item":{"type":"function_call","id":"fc_2","call_id":"call_2","name":"lookup","status":"in_progress"}}`,
			),
		},
		{
			name:    "responses_done_arguments_before_done_item",
			payload: sse(`{"type":"response.function_call_arguments.done","item_id":"fc_1","arguments":"{}"}`),
		},
		{
			name:    "responses_done_custom_input",
			payload: sse(`{"type":"response.custom_tool_call_input.done","item_id":"tool_1","input":"fixture"}`),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			class, snapshot := ClassifyMidstreamForwarded(tc.payload)
			if class != MidstreamRecoveryReplayUnsafe {
				t.Fatalf("recovery class = %q, want %q", class, MidstreamRecoveryReplayUnsafe)
			}
			if body, err := BuildMidstreamRecoveryUpstreamBody([]byte(`{}`), translator.FormatOpenAI, class, snapshot); len(body) != 0 || !errors.Is(err, errBudgetReplayUnsafe) {
				t.Fatalf("unsafe replay body = %q, error = %v", body, err)
			}
		})
	}
}

func TestBuildMidstreamRecoveryUpstreamBody_ChatCompletions(t *testing.T) {
	original := []byte(`{"model":"gpt-test","stream":true,"messages":[{"role":"user","content":"Say hi"}]}`)

	resent, err := BuildMidstreamRecoveryUpstreamBody(original, translator.FormatOpenAI, MidstreamRecoveryNone, MidstreamForwardedSnapshot{})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(resent, original) {
		t.Fatalf("original_resend body changed:\n%s", resent)
	}

	toolBody, err := BuildMidstreamRecoveryUpstreamBody(original, translator.FormatOpenAI, MidstreamRecoveryToolResend, MidstreamForwardedSnapshot{AssistantPlainText: "ignored"})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(toolBody, original) {
		t.Fatalf("tool_resend body changed:\n%s", toolBody)
	}

	cont, err := BuildMidstreamRecoveryUpstreamBody(original, translator.FormatOpenAI, MidstreamRecoveryTextContinue, MidstreamForwardedSnapshot{AssistantPlainText: "Hello par"})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(cont, original) {
		t.Fatal("continue body identical to original")
	}
	msgs := ojson.GetBytesNoCopy(cont, "messages")
	if msgs.Array()[len(msgs.Array())-2].Get("role").String() != "assistant" {
		t.Fatalf("second-to-last role = %q, want assistant", msgs.Array()[len(msgs.Array())-2].Get("role").String())
	}
	if msgs.Array()[len(msgs.Array())-2].Get("content").String() != "Hello par" {
		t.Fatalf("assistant content = %q", msgs.Array()[len(msgs.Array())-2].Get("content").String())
	}
	last := msgs.Array()[len(msgs.Array())-1]
	if last.Get("role").String() != "user" {
		t.Fatalf("last role = %q, want user", last.Get("role").String())
	}
	if !strings.Contains(strings.ToLower(last.Get("content").String()), "continue") {
		t.Fatalf("continue user content = %q", last.Get("content").String())
	}
	if strings.Contains(strings.ToLower(last.Get("content").String()), "hello par") {
		t.Fatal("continue user message must not repeat assistant text")
	}
}

func TestBuildMidstreamRecoveryUpstreamBody_Responses(t *testing.T) {
	original := []byte(`{"model":"gpt-test","stream":true,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"Say hi"}]}],"previous_response_id":"resp_old"}`)

	resent, err := BuildMidstreamRecoveryUpstreamBody(original, translator.FormatOpenAIResponse, MidstreamRecoveryNone, MidstreamForwardedSnapshot{})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(resent, original) {
		t.Fatalf("original_resend body changed:\n%s", resent)
	}

	cont, err := BuildMidstreamRecoveryUpstreamBody(original, translator.FormatOpenAIResponse, MidstreamRecoveryTextContinue, MidstreamForwardedSnapshot{AssistantPlainText: "Partial"})
	if err != nil {
		t.Fatal(err)
	}
	if ojson.GetBytesNoCopy(cont, "previous_response_id").Exists() {
		t.Fatalf("continue body must drop previous_response_id: %s", cont)
	}
	items := ojson.GetBytesNoCopy(cont, "input").Array()
	if len(items) < 3 {
		t.Fatalf("input length = %d, want >= 3", len(items))
	}
	assistant := items[len(items)-2]
	if assistant.Get("role").String() != "assistant" {
		t.Fatalf("assistant role = %q", assistant.Get("role").String())
	}
	if assistant.Get("content.0.text").String() != "Partial" {
		t.Fatalf("assistant text = %q", assistant.Get("content.0.text").String())
	}
	user := items[len(items)-1]
	if user.Get("role").String() != "user" || user.Get("content.0.type").String() != "input_text" {
		t.Fatalf("continue user item = %s", user.Raw)
	}
}

func TestBuildMidstreamRecoveryUpstreamBody_ResponsesStringInput(t *testing.T) {
	original := []byte(`{"model":"gpt-test","stream":true,"input":"hello","previous_response_id":"resp_old"}`)
	cont, err := BuildMidstreamRecoveryUpstreamBody(original, translator.FormatOpenAIResponse, MidstreamRecoveryTextContinue, MidstreamForwardedSnapshot{AssistantPlainText: "Partial"})
	if err != nil {
		t.Fatal(err)
	}
	if ojson.GetBytesNoCopy(cont, "previous_response_id").Exists() {
		t.Fatalf("continue body must drop previous_response_id: %s", cont)
	}
	input := ojson.GetBytesNoCopy(cont, "input")
	if !input.IsArray() {
		t.Fatalf("string input was not rewritten to an array: %s", cont)
	}
	items := input.Array()
	if len(items) != 3 {
		t.Fatalf("input length = %d, want 3: %s", len(items), cont)
	}
	if items[0].Get("role").String() != "user" || items[0].Get("content.0.text").String() != "hello" {
		t.Fatalf("original string input = %s", items[0].Raw)
	}
	if items[1].Get("role").String() != "assistant" || items[1].Get("content.0.text").String() != "Partial" {
		t.Fatalf("assistant item = %s", items[1].Raw)
	}
	if items[2].Get("role").String() != "user" || !strings.Contains(items[2].Get("content.0.text").String(), "Continue") {
		t.Fatalf("continue user item = %s", items[2].Raw)
	}
}

func TestMidstreamTextContinueStripPayload(t *testing.T) {
	t.Run("chat_completions", func(t *testing.T) {
		stripper := newMidstreamTextContinueStripper(MidstreamForwardedSnapshot{AssistantPlainText: "Hello par"})
		first := sse(`{"choices":[{"delta":{"content":"Hello par"}}]}`)
		if got := stripper.StripPayload(first); got != nil && len(bytes.TrimSpace(got)) > 0 {
			t.Fatalf("first strip = %q, want empty", got)
		}
		second := sse(`{"choices":[{"delta":{"content":"tial"}}]}`)
		got := string(stripper.StripPayload(second))
		if !strings.Contains(got, "tial") {
			t.Fatalf("second strip = %q, want tial", got)
		}
	})

	t.Run("responses", func(t *testing.T) {
		stripper := newMidstreamTextContinueStripper(MidstreamForwardedSnapshot{AssistantPlainText: "Part"})
		dup := sse(`{"type":"response.output_text.delta","delta":"Part"}`)
		if got := stripper.StripPayload(dup); len(bytes.TrimSpace(got)) != 0 {
			t.Fatalf("dup strip = %q, want empty", got)
		}
		inc := sse(`{"type":"response.output_text.delta","delta":"ial"}`)
		got := string(stripper.StripPayload(inc))
		if !strings.Contains(got, "ial") {
			t.Fatalf("inc strip = %q", got)
		}
	})
}

func TestMidstreamForwardedAccumulator(t *testing.T) {
	var acc MidstreamForwardedAccumulator
	acc.Observe(sse(`{"type":"response.created","response":{"id":"r1"}}`))
	acc.Observe(sse(`{"type":"response.output_text.delta","delta":"x"}`))
	class, snap := acc.Classify()
	if class != MidstreamRecoveryTextContinue || snap.AssistantPlainText != "x" {
		t.Fatalf("class=%q snap=%q", class, snap.AssistantPlainText)
	}
}
