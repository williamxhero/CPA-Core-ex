package handlers

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// Check only the final downstream chat envelope. A completed, truncated
// generation is still a billable result and must never be replayed here.
func chatResultError(ctx context.Context, internal bool, body []byte) *interfaces.ErrorMessage {
	if _, chat := logging.ChatStart(ctx); !chat || internal || logging.ChatClientStream(ctx) {
		return nil
	}
	if ctx.Err() != nil {
		return executionErrorMessage(context.Cause(ctx))
	}
	root := ojson.ParseBytes(body)
	switch {
	case len(bytes.TrimSpace(body)) == 0:
		return &interfaces.ErrorMessage{StatusCode: http.StatusBadGateway, Error: errors.New("empty upstream chat response")}
	case !ojson.ValidBytes(body) || !root.IsObject():
		return &interfaces.ErrorMessage{StatusCode: http.StatusBadGateway, Error: errors.New("invalid upstream chat response")}
	case root.Get("error").Type != ojson.Null:
		status := int(root.Get("error.status").Int())
		if status < 400 || status > 599 {
			status = http.StatusBadGateway
		}
		return &interfaces.ErrorMessage{StatusCode: status, Error: errors.New("upstream returned a chat error"), DirectResponse: true, Body: body}
	case !root.Get("choices.0").IsObject():
		return &interfaces.ErrorMessage{StatusCode: http.StatusBadGateway, Error: errors.New("upstream chat response contains no choices")}
	}
	return nil
}

// ChatOutcome reports output quality separately from the transport status.
// Empty text can be intentional, for example when calling a function.
func ChatOutcome(body []byte) string {
	visible, tools, truncated := false, false, false
	for _, choice := range ojson.GetBytesNoCopy(body, "choices").Array() {
		message := choice.Get("message")
		visible = visible || strings.TrimSpace(message.Get("content").String()) != "" || message.Get("refusal").String() != "" || message.Get("audio").IsObject()
		tools = tools || message.Get("tool_calls.0").IsObject() || message.Get("function_call").IsObject()
		truncated = truncated || choice.Get("finish_reason").String() == "length"
	}
	switch {
	case truncated && !visible && !tools:
		return "truncated_empty"
	case truncated:
		return "truncated"
	case tools:
		return "tool_calls"
	case !visible:
		return "empty_content"
	default:
		return "success"
	}
}

// WriteChatError preserves normal status and header semantics before a
// heartbeat. After commit, carry the final HTTP status and trusted Retry-After
// in the only channel still available to a JSON client.
func (h *BaseAPIHandler) WriteChatError(c *gin.Context, ctx context.Context, msg *interfaces.ErrorMessage) {
	logging.SetResponseStatus(ctx, msg.StatusCode)
	if !c.Writer.Written() || msg.StatusCode < 400 {
		h.WriteErrorResponse(c, msg)
		return
	}
	body := ChatLateErrorBody(msg)
	appendAPIResponse(c, body)
	_, _ = c.Writer.Write(body)
}

// ChatLateErrorBody returns a JSON error after HTTP headers have been sent.
func ChatLateErrorBody(msg *interfaces.ErrorMessage) []byte {
	body := msg.Body
	if !msg.DirectResponse {
		text := http.StatusText(msg.StatusCode)
		if msg.Error != nil {
			text = msg.Error.Error()
		}
		body = BuildErrorResponseBodyWithError(msg.StatusCode, text, msg.Error)
	}
	if !ojson.ValidBytes(body) || !ojson.GetBytesNoCopy(body, "error").IsObject() {
		body = BuildErrorResponseBody(msg.StatusCode, http.StatusText(msg.StatusCode))
	}
	doc := ojson.NewDoc(body)
	_ = doc.Set("error.http_status", msg.StatusCode)
	_ = doc.Delete("error.retry_after")
	for _, hdr := range []http.Header{coreauth.SafeResponseHeaders(msg.Error), msg.Headers, msg.Addon} {
		if !clienterror.RetryAfterDeadline(hdr, time.Now()).IsZero() {
			_ = doc.Set("error.retry_after", hdr.Get("Retry-After"))
			break
		}
	}
	return doc.Bytes()
}
