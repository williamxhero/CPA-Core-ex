package handlers

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

func TestNonStreamChatResult(t *testing.T) {
	ctx := logging.WithChatStart(context.Background(), time.Now())
	for _, tc := range []struct {
		name, body, outcome string
		status              int
	}{
		{"empty", " \n", "", 502},
		{"missing", `{"choices":[]}`, "", 502},
		{"malformed", `{"choices":[`, "", 502},
		{"error", `{"error":{"message":"busy","status":429}}`, "", 429},
		{"length", `{"choices":[{"message":{"content":null},"finish_reason":"length"}]}`, "truncated_empty", 0},
		{"partial", `{"choices":[{"message":{"content":"answer"},"finish_reason":"length"}]}`, "truncated", 0},
		{"tools", `{"choices":[{"message":{"tool_calls":[{"type":"function"}],"content":null}}]}`, "tool_calls", 0},
		{"blank", `{"choices":[{"message":{"content":""},"finish_reason":"stop"}]}`, "empty_content", 0},
		{"valid", `{"choices":[{"message":{"content":"ok"}}],"error":null}`, "success", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(tc.body)
			got := chatResultError(ctx, false, body)
			if tc.status > 0 {
				if got == nil || got.StatusCode != tc.status {
					t.Fatalf("error=%+v", got)
				}
			} else if got != nil || ChatOutcome(body) != tc.outcome {
				t.Fatalf("error=%+v outcome=%s", got, ChatOutcome(body))
			}
			if chatResultError(ctx, true, body) != nil || chatResultError(t.Context(), false, body) != nil {
				t.Fatal("unrelated execution changed")
			}
		})
	}
}

func TestNonStreamChatErrorBeforeAndAfterHeartbeat(t *testing.T) {
	h := NewBaseAPIHandlers(&sdkconfig.SDKConfig{PassthroughHeaders: true}, nil)
	for _, status := range []int{400, 429, 502, 503, 504} {
		for _, late := range []bool{false, true} {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
			c.Request.Header.Set("X-Request-ID", "untrusted")
			ctx, cancel := h.GetContextWithCancel(nil, c, c.Request.Context())
			ctx = PrepareChatRequestID(c, ctx)
			if late {
				_, _ = c.Writer.Write([]byte("\n"))
				c.Writer.Flush()
			}
			h.WriteChatError(c, ctx, &interfaces.ErrorMessage{StatusCode: status, Error: errors.New("upstream failed"), Addon: http.Header{"Retry-After": {"3"}, "X-Request-Id": {"upstream"}}})
			cancel()
			resp := rec.Result()
			id := resp.Header.Get("X-Request-ID")
			if id == "" || id == "untrusted" || id != logging.GetRequestID(ctx) || logging.GetResponseStatus(ctx) != status {
				t.Fatalf("bad request metadata: %q %d", id, logging.GetResponseStatus(ctx))
			}
			body := rec.Body.Bytes()
			if !ojson.ValidBytes(body) || !ojson.GetBytesNoCopy(body, "error").IsObject() {
				t.Fatalf("expected one error: %q", body)
			}
			if late {
				if resp.StatusCode != 200 || ojson.GetBytesNoCopy(body, "error.http_status").Int() != int64(status) || ojson.GetBytesNoCopy(body, "error.retry_after").String() != "3" {
					t.Fatalf("late %d: %q", status, body)
				}
			} else if resp.StatusCode != status || resp.Header.Get("Retry-After") != "3" {
				t.Fatal(resp)
			}
		}
	}
}
