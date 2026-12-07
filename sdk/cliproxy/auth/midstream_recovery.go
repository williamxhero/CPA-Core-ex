package auth

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

type MidstreamRecoveryClass string

const (
	MidstreamRecoveryNone         MidstreamRecoveryClass = "none"
	MidstreamRecoveryTextContinue MidstreamRecoveryClass = "text_continue"
	MidstreamRecoveryToolResend   MidstreamRecoveryClass = "tool_resend"

	midstreamContinueUserText           = "Continue from where you stopped. Do not repeat any text you already wrote."
	midstreamRecoveryModeOriginalResend = "original_resend"
)

type MidstreamForwardedSnapshot struct {
	AssistantPlainText string
}

type MidstreamForwardedAccumulator struct {
	plainText       strings.Builder
	incompleteTool  bool
	toolOutstanding int
	chatToolOpen    map[int]bool
}

func (a *MidstreamForwardedAccumulator) Observe(payload []byte) {
	if a == nil || len(payload) == 0 {
		return
	}
	for _, rawLine := range bytes.Split(payload, []byte("\n")) {
		line := bytes.TrimSpace(rawLine)
		if len(line) == 0 || isSSEMetadataLine(line) {
			continue
		}
		data := line
		if bytes.HasPrefix(line, []byte("data:")) {
			data = bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		}
		if bytes.Equal(data, []byte("[DONE]")) || len(data) == 0 {
			continue
		}
		a.observeJSON(data)
	}
}

func (a *MidstreamForwardedAccumulator) observeJSON(data []byte) {
	if len(data) == 0 {
		return
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) > 0 && trimmed[0] != '{' {
		a.plainText.Write(data)
		return
	}
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil || len(obj) == 0 {
		return
	}

	if choices, ok := obj["choices"].([]any); ok {
		a.observeChatChoices(choices)
		return
	}

	eventType, _ := obj["type"].(string)
	eventType = strings.TrimSpace(eventType)
	switch strings.ToLower(eventType) {
	case "response.output_text.delta", "response.refusal.delta":
		if delta, ok := obj["delta"].(string); ok && delta != "" {
			a.plainText.WriteString(delta)
		}
	case "response.reasoning_text.delta", "response.reasoning_summary_text.delta":
	case "response.output_item.added", "response.output_item.done":
		item, _ := obj["item"].(map[string]any)
		a.observeResponsesOutputItem(eventType, item)
	case "response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
		a.noteResponsesToolActivity()
	case "content_block_delta":
		delta, _ := obj["delta"].(map[string]any)
		deltaType, _ := delta["type"].(string)
		switch deltaType {
		case "text_delta":
			if text, _ := delta["text"].(string); text != "" {
				a.plainText.WriteString(text)
			}
		case "thinking_delta", "signature_delta":
		}
	case "content_block_start":
		block, _ := obj["content_block"].(map[string]any)
		blockType, _ := block["type"].(string)
		switch blockType {
		case "tool_use":
			a.incompleteTool = true
			a.toolOutstanding++
		case "text":
			if text, _ := block["text"].(string); text != "" {
				a.plainText.WriteString(text)
			}
		}
	}
}

func (a *MidstreamForwardedAccumulator) observeChatChoices(choices []any) {
	for _, item := range choices {
		choice, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if delta, ok := choice["delta"].(map[string]any); ok {
			if content, ok := delta["content"].(string); ok && content != "" {
				a.plainText.WriteString(content)
			}
			if toolCalls, ok := delta["tool_calls"].([]any); ok {
				if a.chatToolOpen == nil {
					a.chatToolOpen = make(map[int]bool)
				}
				for _, tc := range toolCalls {
					call, ok := tc.(map[string]any)
					if !ok {
						continue
					}
					idx := 0
					switch v := call["index"].(type) {
					case float64:
						idx = int(v)
					case int:
						idx = v
					}
					a.chatToolOpen[idx] = true
					a.incompleteTool = true
				}
			}
		}
		if fr, ok := choice["finish_reason"].(string); ok {
			switch strings.ToLower(strings.TrimSpace(fr)) {
			case "tool_calls", "function_call":
				for idx := range a.chatToolOpen {
					delete(a.chatToolOpen, idx)
				}
				if a.toolOutstanding > 0 {
					a.toolOutstanding--
				}
				if len(a.chatToolOpen) == 0 && a.toolOutstanding == 0 {
					a.incompleteTool = false
				}
			}
		}
	}
}

func (a *MidstreamForwardedAccumulator) observeResponsesOutputItem(eventType string, item map[string]any) {
	if len(item) == 0 {
		return
	}
	itemType, _ := item["type"].(string)
	itemType = strings.ToLower(strings.TrimSpace(itemType))
	if itemType != "function_call" && itemType != "custom_tool_call" {
		return
	}
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "response.output_item.added":
		a.noteResponsesToolActivity()
		a.toolOutstanding++
	case "response.output_item.done":
		status, _ := item["status"].(string)
		if strings.EqualFold(strings.TrimSpace(status), "completed") {
			if a.toolOutstanding > 0 {
				a.toolOutstanding--
			}
			if a.toolOutstanding == 0 && len(a.chatToolOpen) == 0 {
				a.incompleteTool = false
			}
		} else {
			a.incompleteTool = true
		}
	}
}

func (a *MidstreamForwardedAccumulator) noteResponsesToolActivity() {
	a.incompleteTool = true
}

func (a *MidstreamForwardedAccumulator) Classify() (MidstreamRecoveryClass, MidstreamForwardedSnapshot) {
	if a == nil {
		return MidstreamRecoveryNone, MidstreamForwardedSnapshot{}
	}
	text := a.plainText.String()
	snap := MidstreamForwardedSnapshot{AssistantPlainText: text}
	if a.incompleteTool || a.toolOutstanding > 0 || len(a.chatToolOpen) > 0 {
		return MidstreamRecoveryToolResend, snap
	}
	if strings.TrimSpace(text) != "" {
		return MidstreamRecoveryTextContinue, snap
	}
	return MidstreamRecoveryNone, MidstreamForwardedSnapshot{}
}

func ClassifyMidstreamForwarded(payloads ...[]byte) (MidstreamRecoveryClass, MidstreamForwardedSnapshot) {
	var acc MidstreamForwardedAccumulator
	for _, payload := range payloads {
		acc.Observe(payload)
	}
	return acc.Classify()
}

func MidstreamRecoveryObservedMode(class MidstreamRecoveryClass) string {
	switch class {
	case MidstreamRecoveryTextContinue, MidstreamRecoveryToolResend:
		return string(class)
	default:
		return midstreamRecoveryModeOriginalResend
	}
}

func BuildMidstreamRecoveryUpstreamBody(originalRequest []byte, sourceFormat translator.Format, class MidstreamRecoveryClass, snapshot MidstreamForwardedSnapshot) ([]byte, error) {
	switch class {
	case MidstreamRecoveryNone, MidstreamRecoveryToolResend:
		return append([]byte(nil), originalRequest...), nil
	case MidstreamRecoveryTextContinue:
		return buildMidstreamTextContinueBody(originalRequest, sourceFormat, snapshot.AssistantPlainText)
	default:
		return append([]byte(nil), originalRequest...), nil
	}
}

func buildMidstreamTextContinueBody(originalRequest []byte, sourceFormat translator.Format, assistantText string) ([]byte, error) {
	assistantText = strings.TrimSpace(assistantText)
	if assistantText == "" {
		return append([]byte(nil), originalRequest...), nil
	}
	doc := ojson.NewDoc(append([]byte(nil), originalRequest...))
	_ = doc.Delete("previous_response_id")
	_ = doc.Delete("previous_response")
	switch sourceFormat {
	case translator.FormatOpenAIResponse:
		assistantItem := ojson.NewDocString(`{"type":"message","role":"assistant","content":[{"type":"output_text","text":""}]}`)
		_ = assistantItem.Set("content.0.text", assistantText)
		userItem := ojson.NewDocString(`{"type":"message","role":"user","content":[{"type":"input_text","text":""}]}`)
		_ = userItem.Set("content.0.text", midstreamContinueUserText)
		_ = doc.SetRaw("input.-1", assistantItem.String())
		_ = doc.SetRaw("input.-1", userItem.String())
	default:
		_ = doc.Set("messages.-1", map[string]string{"role": "assistant", "content": assistantText})
		_ = doc.Set("messages.-1", map[string]string{"role": "user", "content": midstreamContinueUserText})
	}
	return doc.Bytes(), nil
}
