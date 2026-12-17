package auth

import (
	"bytes"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

type MidstreamRecoveryClass string

const (
	MidstreamRecoveryNone         MidstreamRecoveryClass = "none"
	MidstreamRecoveryTextContinue MidstreamRecoveryClass = "text_continue"
	MidstreamRecoveryToolResend   MidstreamRecoveryClass = "tool_resend"
	MidstreamRecoveryReplayUnsafe MidstreamRecoveryClass = "replay_unsafe"

	midstreamContinueUserText           = "Continue from where you stopped. Do not repeat any text you already wrote."
	midstreamRecoveryModeOriginalResend = "original_resend"
)

type MidstreamForwardedSnapshot struct {
	AssistantPlainText string
}

type MidstreamForwardedAccumulator struct {
	plainText       strings.Builder
	incompleteTool  bool
	completedTool   bool
	toolOutstanding int
	chatToolOpen    map[chatToolPosition]*chatToolArguments
	chatReasoning   bool
	chatOtherOutput bool
	chatLength      bool
}

type chatToolPosition struct {
	choice int64
	call   int64
}

type chatToolArguments struct {
	identified bool
	named      bool
	value      strings.Builder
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
	if !ojson.ValidBytes(trimmed) {
		return
	}
	root := ojson.ParseBytes(trimmed)
	if !root.IsObject() || !ojsonObjectHasMember(root) {
		return
	}

	if choices := root.Get("choices"); choices.IsArray() {
		a.observeChatChoices(choices)
		if a.chatLength {
			// Some providers report hidden reasoning only in the final usage.
			reasoning := root.Get("usage.completion_tokens_details.reasoning_tokens").Int()
			if reasoning > 0 && reasoning == root.Get("usage.completion_tokens").Int() {
				a.chatReasoning = true
			}
		}
		return
	}

	eventType, _ := ojsonString(root.Get("type"))
	eventType = strings.TrimSpace(eventType)
	switch strings.ToLower(eventType) {
	case "response.output_text.delta", "response.refusal.delta":
		if delta, ok := ojsonString(root.Get("delta")); ok && delta != "" {
			a.plainText.WriteString(delta)
		}
	case "response.reasoning_text.delta", "response.reasoning_summary_text.delta":
	case "response.output_item.added", "response.output_item.done":
		a.observeResponsesOutputItem(eventType, root.Get("item"))
	case "response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
		a.noteResponsesToolActivity()
	case "response.function_call_arguments.done", "response.custom_tool_call_input.done":
		a.completedTool = true
	case "content_block_delta":
		delta := root.Get("delta")
		deltaType, _ := ojsonString(delta.Get("type"))
		switch deltaType {
		case "text_delta":
			if text, ok := ojsonString(delta.Get("text")); ok && text != "" {
				a.plainText.WriteString(text)
			}
		case "thinking_delta", "signature_delta":
		}
	case "content_block_start":
		block := root.Get("content_block")
		blockType, _ := ojsonString(block.Get("type"))
		switch blockType {
		case "tool_use":
			a.incompleteTool = true
			a.toolOutstanding++
		case "text":
			if text, ok := ojsonString(block.Get("text")); ok && text != "" {
				a.plainText.WriteString(text)
			}
		}
	}
}

func (a *MidstreamForwardedAccumulator) observeChatChoices(choices ojson.Result) {
	items := choices.Array()
	if len(items) > 1 {
		a.chatOtherOutput = true
	}
	for _, item := range items {
		if !item.IsObject() {
			continue
		}
		if delta := item.Get("delta"); delta.IsObject() {
			// Only a role and reasoning may precede a reasoning-only retry.
			// Be conservative about unknown deltas (images, audio, tools, etc.).
			delta.ForEach(func(key, value ojson.Result) bool {
				if value.Type == ojson.Null || (value.Type == ojson.String && value.Str == "") {
					return true
				}
				switch key.Str {
				case "role":
				case "reasoning_content", "reasoning":
					a.chatReasoning = true
				case "content":
					a.chatOtherOutput = true
					if text, ok := ojsonString(value); ok {
						a.plainText.WriteString(text)
					}
				default:
					a.chatOtherOutput = true
				}
				return true
			})
			if toolCalls := delta.Get("tool_calls"); toolCalls.IsArray() {
				for _, call := range toolCalls.Array() {
					if !call.IsObject() {
						continue
					}
					position := chatToolPosition{choice: item.Get("index").Int(), call: call.Get("index").Int()}
					a.observeChatToolArguments(position, call.Get("id").String() != "", call.Get("function"))
				}
			}
			if functionCall := delta.Get("function_call"); functionCall.IsObject() {
				position := chatToolPosition{choice: item.Get("index").Int(), call: -1}
				a.observeChatToolArguments(position, true, functionCall)
			}
		}
		if fr, ok := ojsonString(item.Get("finish_reason")); ok {
			switch strings.ToLower(strings.TrimSpace(fr)) {
			case "length":
				a.chatLength = len(items) == 1
			case "tool_calls", "function_call":
				a.completedTool = true
				clear(a.chatToolOpen)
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

func (a *MidstreamForwardedAccumulator) observeChatToolArguments(position chatToolPosition, identified bool, function ojson.Result) {
	if a.completedTool {
		return
	}
	if a.chatToolOpen == nil {
		a.chatToolOpen = make(map[chatToolPosition]*chatToolArguments)
	}
	tool := a.chatToolOpen[position]
	if tool == nil {
		tool = &chatToolArguments{}
		a.chatToolOpen[position] = tool
	}
	a.incompleteTool = true
	tool.identified = tool.identified || identified
	tool.named = tool.named || function.Get("name").String() != ""
	tool.value.WriteString(function.Get("arguments").String())
	arguments := strings.TrimSpace(tool.value.String())
	if tool.identified && tool.named && strings.HasPrefix(arguments, "{") && strings.HasSuffix(arguments, "}") && ojson.Valid(arguments) {
		// A callable tool with complete arguments can already run downstream,
		// even when a disconnect prevents its finish_reason from arriving.
		a.completedTool = true
		clear(a.chatToolOpen)
	}
}

func (a *MidstreamForwardedAccumulator) observeResponsesOutputItem(eventType string, item ojson.Result) {
	if !item.IsObject() || !ojsonObjectHasMember(item) {
		return
	}
	itemType, _ := ojsonString(item.Get("type"))
	itemType = strings.ToLower(strings.TrimSpace(itemType))
	if itemType != "function_call" && itemType != "custom_tool_call" {
		return
	}
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "response.output_item.added":
		a.noteResponsesToolActivity()
		a.toolOutstanding++
	case "response.output_item.done":
		status, _ := ojsonString(item.Get("status"))
		// A lone empty function placeholder is preamble, not a callable
		// result. Earlier deltas may supply fields omitted from the final
		// item, so never apply this exception after tool activity.
		if itemType == "function_call" && strings.TrimSpace(status) == "" && !a.incompleteTool &&
			item.Get("name").String() == "" && item.Get("call_id").String() == "" &&
			item.Get("arguments").String() == "" {
			a.incompleteTool = true
			return
		}
		if strings.TrimSpace(status) == "" || strings.EqualFold(strings.TrimSpace(status), "completed") {
			a.completedTool = true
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
	if a.completedTool {
		return MidstreamRecoveryReplayUnsafe, snap
	}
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
	case MidstreamRecoveryTextContinue, MidstreamRecoveryToolResend, MidstreamRecoveryReplayUnsafe:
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
	case MidstreamRecoveryReplayUnsafe:
		return nil, errBudgetReplayUnsafe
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
	if err := deleteMidstreamInputAnchor(doc, "previous_response_id"); err != nil {
		return nil, err
	}
	if err := deleteMidstreamInputAnchor(doc, "previous_response"); err != nil {
		return nil, err
	}
	switch sourceFormat {
	case translator.FormatOpenAIResponse:
		if err := ensureResponsesInputArray(doc); err != nil {
			return nil, err
		}
		assistantItem := ojson.NewDocString(`{"type":"message","role":"assistant","content":[{"type":"output_text","text":""}]}`)
		if err := assistantItem.Set("content.0.text", assistantText); err != nil {
			return nil, err
		}
		userItem := ojson.NewDocString(`{"type":"message","role":"user","content":[{"type":"input_text","text":""}]}`)
		if err := userItem.Set("content.0.text", midstreamContinueUserText); err != nil {
			return nil, err
		}
		if err := doc.SetRaw("input.-1", assistantItem.String()); err != nil {
			return nil, err
		}
		if err := doc.SetRaw("input.-1", userItem.String()); err != nil {
			return nil, err
		}
	default:
		if err := doc.Set("messages.-1", map[string]string{"role": "assistant", "content": assistantText}); err != nil {
			return nil, err
		}
		if err := doc.Set("messages.-1", map[string]string{"role": "user", "content": midstreamContinueUserText}); err != nil {
			return nil, err
		}
	}
	return doc.Bytes(), nil
}

func deleteMidstreamInputAnchor(doc *ojson.Doc, path string) error {
	if doc == nil || !doc.Get(path).Exists() {
		return nil
	}
	return doc.Delete(path)
}

// ensureResponsesInputArray makes input appendable. A string input is one user
// message; other scalars are wrapped so a later input.-1 append cannot replace them.
func ensureResponsesInputArray(doc *ojson.Doc) error {
	if doc == nil {
		return nil
	}
	input := doc.Get("input")
	if !input.Exists() || input.Type == ojson.Null {
		return doc.SetRaw("input", "[]")
	}
	if input.IsArray() {
		return nil
	}
	if input.Type == ojson.String {
		item := ojson.NewDocString(`{"type":"message","role":"user","content":[{"type":"input_text","text":""}]}`)
		if err := item.Set("content.0.text", input.String()); err != nil {
			return err
		}
		if err := doc.SetRaw("input", "[]"); err != nil {
			return err
		}
		return doc.SetRaw("input.-1", item.String())
	}
	raw := strings.TrimSpace(input.Raw)
	if raw == "" {
		return doc.SetRaw("input", "[]")
	}
	return doc.SetRaw("input", "["+raw+"]")
}

func ojsonString(v ojson.Result) (string, bool) {
	if v.Type != ojson.String {
		return "", false
	}
	return v.Str, true
}

func ojsonObjectHasMember(v ojson.Result) bool {
	if !v.IsObject() {
		return false
	}
	found := false
	v.ForEach(func(_, _ ojson.Result) bool {
		found = true
		return false
	})
	return found
}
