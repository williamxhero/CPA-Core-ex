package chatstream

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/chataggregate"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func TestProgressWindow(t *testing.T) {
	for _, tc := range []struct {
		name, frame string
		protocol    Protocol
	}{
		{"summary", `{"type":"response.reasoning_summary_text.delta","sequence_number":12,"delta":"thought"}`, Responses},
		{"text", `{"choices":[{"delta":{"content":"hello"}}]}`, Chat},
		{"reasoning", `{"choices":[{"delta":{"reasoning_content":"thought"}}]}`, Chat},
		{"arguments", `{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]}}]}`, Chat},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				closed := 0
				time.Sleep(25 * time.Second)
				g := NewGuard(start, 300*time.Second, func() { closed++ })
				defer g.Stop()
				var d Decoder
				time.Sleep(265 * time.Second)
				for _, b := range []byte("data: " + tc.frame + "\r\n\r\n") {
					d.Observe([]byte{b}, false, tc.protocol, g)
				}
				time.Sleep(63 * time.Second)
				synctest.Wait()
				if closed != 0 || g.Expired() {
					t.Fatal("progress lost at 353s")
				}
				d.Observe([]byte(": ping\n\ndata: {\"type\":\"response.in_progress\"}\n\n"), false, tc.protocol, g)
				if tc.protocol == Responses {
					d.Observe([]byte("data: "+tc.frame+"\n\n"), false, Responses, g)
				}
				time.Sleep(237 * time.Second)
				synctest.Wait()
				if closed != 1 || !g.Expired() {
					t.Fatal("heartbeat or duplicate sequence renewed progress")
				}
			})
		})
	}
}

type fake struct {
	calls, closes, reads int
	blocked              chan struct{}
	frames               []string
	status               int
}

func (f *fake) Do(context.Context, pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
	f.calls++
	return pluginapi.HTTPResponse{}, errors.New("unexpected fallback")
}
func (f *fake) DoStream(context.Context, pluginapi.HTTPRequest) (int, http.Header, string, error) {
	f.calls++
	return f.status, http.Header{"Content-Type": {"text/event-stream"}, "Retry-After": {"7"}}, "up", nil
}
func (f *fake) StreamClose(string) error {
	f.closes++
	if f.blocked != nil {
		close(f.blocked)
	}
	return nil
}
func (f *fake) StreamRead(string) ([]byte, string, bool, error) {
	if f.reads == len(f.frames) {
		if f.blocked != nil {
			<-f.blocked
		}
		return nil, "", true, nil
	}
	v := f.frames[f.reads]
	f.reads++
	return []byte(v), "", false, nil
}

func TestAggregateIdleDoesNotSendAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{status: 200, blocked: make(chan struct{}), frames: []string{": heartbeat\n\n"}}
		_, err := Execute(t.Context(), f, pluginapi.HTTPRequest{}, true, Chat, 300*time.Second, 4096)
		if !errors.Is(err, ErrIdle) || f.calls != 1 || f.closes != 1 {
			t.Fatalf("idle: %v / %+v", err, f)
		}
	})
}
func TestAggregateBridge(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		frames  []string
		want    int
		failure error
	}{
		{"complete", 200, []string{"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n", "data: {\"choices\":[],\"usage\":{\"total_tokens\":3}}\n\ndata: [DONE]\n\n"}, 200, nil},
		{"partial", 200, []string{"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"}, 200, chataggregate.ErrTruncated},
		{"quota", 429, []string{"{\"error\":", "{\"code\":\"insufficient_quota\"}}"}, 429, nil},
		{"sseFailure", 200, []string{"data: {\"type\":\"error\",\"error\":{\"code\":\"insufficient_quota\"}}\n\n"}, 429, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fake{status: tc.status, frames: tc.frames}
			r, err := Execute(t.Context(), f, pluginapi.HTTPRequest{}, true, Chat, time.Minute, 4096)
			if !errors.Is(err, tc.failure) || f.calls != 1 || f.closes != 1 || r.StatusCode != tc.want {
				t.Fatalf("%v / %+v / %d", err, f, r.StatusCode)
			}
			if tc.want == 429 && (r.Headers.Get("Retry-After") != "7" || !strings.Contains(string(r.Body), "insufficient_quota")) {
				t.Fatal("lost quota evidence")
			}
			if tc.name == "complete" && (ojson.GetBytesNoCopy(r.Body, "usage.total_tokens").Int() != 3 || r.Headers.Get("Content-Type") != "application/json") {
				t.Fatal("missing usage or incorrect headers")
			}
		})
	}
}

func TestPrepare(t *testing.T) {
	for _, body := range []string{`{"tools":[{"type":"web_search"}]}`, `{"modalities":["audio"]}`, `{"logprobs":true}`, `{"stream_options":{}}`} {
		if _, ok := Prepare([]byte(body), []string{"x"}, "x", "openai", Chat); ok {
			t.Fatal("incompatible request aggregated")
		}
	}
	orig := []byte(`{"model":"x","stream":false,"max_tokens":42,"reasoning_effort":"high"}`)
	if _, ok := Prepare(orig, nil, "x", "openai", Chat); ok {
		t.Fatal("not enabled")
	}
	for _, res := range []Protocol{Responses, Chat} {
		wire, ok := Prepare(orig, []string{"x"}, "x", "openai", res)
		if !ok || !ojson.GetBytesNoCopy(wire, "stream").Bool() || ojson.GetBytesNoCopy(wire, "stream_options.include_usage").Bool() == (res == Responses) || ojson.GetBytesNoCopy(wire, "max_tokens").Int() != 42 || ojson.GetBytesNoCopy(wire, "reasoning_effort").String() != "high" {
			t.Fatalf("wire %s", wire)
		}
	}
}
