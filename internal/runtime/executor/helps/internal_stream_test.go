package helps

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/chataggregate"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/chatstream"
	sdk "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/internalstream"
	log "github.com/sirupsen/logrus"
)

func issue225Exchange(ctx context.Context, protocol string, body []byte, known, existing bool) *InternalExchange {
	opts := sdk.Options{Metadata: map[string]any{sdk.RequestPathMetadataKey: "/v1/chat/completions"}}
	return PrepareInternalExchange(ctx, nil, opts, "local", "https://local.invalid/v1", protocol, "new", ojson.NewDoc(bytes.Clone(body)), known, existing)
}

func TestIssue225ConservativeShapes(t *testing.T) {
	for _, tc := range []struct {
		protocol, request string
		allow             bool
	}{
		{StreamChat, `{"messages":[{"role":"user","content":"hello"}],"response_format":{"type":"json_object"}}`, true},
		{StreamChat, `{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"local"}}]}]}`, false},
		{StreamChat, `{"modalities":["audio"]}`, false},
		{StreamChat, `{"stream_options":{"include_usage":false}}`, false},
		{StreamResponses, `{"tools":[{"type":"web_search"}]}`, false},
		{StreamResponses, `{"tools":[{"type":"function","name":"local"}]}`, true},
		{StreamResponses, `{"store":true}`, false},
		{StreamResponses, `{"previous_response_id":"other"}`, false},
		{StreamMessages, `{"tools":[{"type":"computer_20250124","name":"computer"}]}`, false},
		{StreamMessages, `{"tools":[{"name":"local","input_schema":{"type":"object"}}]}`, true},
		{StreamGemini, `{"tools":[{"functionDeclarations":[]}]}`, false},
		{StreamGemini, `{"contents":[{"parts":[{"inlineData":{"mimeType":"image/png"}}]}]}`, false},
		{StreamGemini, `{"generationConfig":{"responseModalities":["IMAGE"]}}`, false},
		{StreamGemini, `{"generationConfig":{"responseMimeType":"application/json"}}`, true},
	} {
		if got := issue225Exchange(t.Context(), tc.protocol, []byte(tc.request), true, false).aggregate; got != tc.allow {
			t.Errorf("%s %s = %t", tc.protocol, tc.request, got)
		}
	}
	for _, tc := range []struct {
		known, existing bool
		reason          string
	}{{false, false, "incompatible"}, {true, true, "existing"}} {
		x := issue225Exchange(t.Context(), StreamChat, []byte("{}"), tc.known, tc.existing)
		if x.aggregate || x.reason != tc.reason {
			t.Fatalf("selection %q", x.reason)
		}
	}
	cfg := &config.Config{}
	cfg.Payload.Override = []config.PayloadRule{{Models: []config.PayloadModelRule{{Name: "*"}}, Params: map[string]any{"stream": false}}}
	if InternalPayloadSafe(cfg, "new", "alias") {
		t.Fatal("stream override must precede any option injection")
	}
	cfg.Payload.Override[0].Params = map[string]any{"max_tokens": 32}
	if !InternalPayloadSafe(cfg, "new", "alias") {
		t.Fatal("unrelated output constraint should be preserved")
	}
	cfg.Payload.Override[0].Models[0].NotExist = []string{"stream_options"}
	if InternalPayloadSafe(cfg, "new", "alias") {
		t.Fatal("stream-dependent payload conditions must see original input")
	}
}

func TestIssue225InternalTiming(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"error":{"status_code":429,"message":"hidden-content"}}`+"\n\n")
	}))
	defer srv.Close()
	ctx := logging.WithChatPick(logging.WithChatStart(t.Context(), time.Now().Add(-time.Second)), 7*time.Millisecond)
	var captured bytes.Buffer
	logger := log.StandardLogger()
	old := logger.Out
	oldLevel := logger.GetLevel()
	logger.SetOutput(&captured)
	logger.SetLevel(log.InfoLevel)
	defer func() { logger.SetOutput(old); logger.SetLevel(oldLevel) }()
	x := issue225Exchange(ctx, StreamChat, []byte("{}"), true, false)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/hidden-endpoint", nil)
	req = x.Start(req, nil)
	resp, err := srv.Client().Do(req)
	if err = x.Headers(resp, err); err != nil {
		t.Fatal(err)
	}
	_, err = x.Read(resp.Body, resp.Header)
	_ = resp.Body.Close()
	if err == nil {
		t.Fatal("SSE failure was lost")
	}
	trace := httptrace.ContextClientTrace(req.Context())
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		for range 50 {
			trace.GotConn(httptrace.GotConnInfo{Reused: true})
			trace.GotFirstResponseByte()
		}
		x.Stop(&err)
	}()
	x.Stop(&err)
	<-finished
	if x.before < 1000 || x.getConn.Load() < 0 || x.conn.Load() < 0 || x.wrote.Load() < 0 || x.firstByte.Load() < 0 || x.first < 0 {
		t.Fatal("missing HTTP phase")
	}
	line := captured.String()
	if strings.Contains(line, "hidden-") || strings.Count(line, "internal_stream protocol=") != 1 {
		t.Fatalf("unsafe or duplicate diagnostic: %s", line)
	}
	for _, field := range []string{"attempt=1", "client_stream=false", "stream=true", "pick_ms=7", "status=200", "result=failure", "result_status=429", "cancel_source=none", "send_count=0", "wait_ms=0"} {
		if !strings.Contains(line, field) {
			t.Errorf("missing %q in %s", field, line)
		}
	}
}

func TestIssue225GeminiCandidateAssembly(t *testing.T) {
	x := issue225Exchange(t.Context(), StreamGemini, []byte("{}"), true, false)
	stream := strings.Join([]string{
		`{"candidates":[{"index":1,"content":{"role":"model","parts":[{"text":"he"}]}},{"index":0,"content":{"role":"model","parts":[{"thought":true,"text":"think"},{"thoughtSignature":"signed","text":"a"}]}}],"usageMetadata":{"promptTokenCount":11,"cachedContentTokenCount":7,"totalTokenCount":13}}`,
		`{"candidates":[{"index":0,"content":{"parts":[{"text":"b"}]},"finishReason":"MAX_TOKENS"},{"index":1,"content":{"parts":[{"text":"llo"}]},"finishReason":"STOP"}]}`,
		`{"usageMetadata":{"promptTokenCount":11,"candidatesTokenCount":6,"thoughtsTokenCount":5,"totalTokenCount":22}}`,
	}, "\n\ndata: ")
	h := http.Header{"Content-Type": {"text/event-stream"}, "Etag": {"obsolete"}, "X-Test": {"kept"}}
	body, err := x.Read(strings.NewReader("data: "+stream), h)
	if err != nil {
		t.Fatal(err)
	}
	if h.Get("ETag") != "" || h.Get("X-Test") != "kept" || h.Get("Content-Type") != "application/json" {
		t.Fatalf("bad headers %v", h)
	}
	for path, want := range map[string]string{"candidates.0.content.parts.0.thought": "true", "candidates.0.content.parts.1.thoughtSignature": "signed", "candidates.0.content.parts.2.text": "b", "candidates.0.finishReason": "MAX_TOKENS", "candidates.1.content.parts.0.text": "hello", "usageMetadata.totalTokenCount": "22", "usageMetadata.cachedContentTokenCount": "7", "usageMetadata.thoughtsTokenCount": "5"} {
		if ojson.GetBytesNoCopy(body, path).String() != want {
			t.Errorf("bad %s in %s", path, body)
		}
	}
}

func TestIssue225FramingAndErrors(t *testing.T) {
	for _, tc := range []struct {
		protocol, data string
		err            error
	}{
		{StreamChat, "", chataggregate.ErrTruncated},
		{StreamResponses, `{"type":"response.created","response":{"id":"r"}}`, chataggregate.ErrTruncated},
		{StreamGemini, `{"candidates":[{"index":0,"content":{"parts":[{"text":"one"}]}}]}`, chataggregate.ErrTruncated},
		{StreamGemini, `{"candidates":[{"index":0,"finishReason":"SAFETY"}]}`, nil},
		{StreamGemini, `{"promptFeedback":{"blockReason":"SAFETY"}}`, nil},
		{StreamGemini, `{"candidates":"corrupt"}`, chataggregate.ErrInvalid},
		{StreamMessages, `{"type":"ping"}`, chataggregate.ErrTruncated},
	} {
		x := issue225Exchange(t.Context(), tc.protocol, []byte("{}"), true, false)
		_, err := x.Read(strings.NewReader("data: "+tc.data+"\n\n"), http.Header{})
		if !errors.Is(err, tc.err) {
			t.Errorf("%s (%s) = %v, want %v", tc.protocol, tc.data, err, tc.err)
		}
	}
	for _, status := range []string{"429", "503"} {
		x := issue225Exchange(t.Context(), StreamChat, []byte("{}"), true, false)
		_, err := x.Read(strings.NewReader("data: "+`{"error":{"status_code":`+status+`,"message":"private"}}`+"\n\n"), http.Header{})
		var f interface{ StatusCode() int }
		if !errors.As(err, &f) || f.StatusCode() != int(ojson.Parse(status).Int()) || strings.Contains(err.Error(), "private") {
			t.Errorf("bad stream status %s: %v", status, err)
		}
	}
}

func TestIssue225ExistingAndNativeNoReadAhead(t *testing.T) {
	const wire = "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}\n\n"
	x := issue225Exchange(t.Context(), StreamResponses, []byte("{}"), true, true)
	data, err := x.Read(io.MultiReader(strings.NewReader(wire), issue225PanicReader{}), http.Header{})
	if err != nil || string(data) != wire {
		t.Fatalf("existing reader: %v", err)
	}
	ctx := internalstream.WithAttempt(t.Context(), false)
	req, _ := http.NewRequestWithContext(ctx, "POST", "https://local.invalid", nil)
	resp, err := DoNativeStream(req, nil, "local", "new", StreamResponses, func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Accept") != "" {
			t.Fatal("original native headers changed")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(io.MultiReader(strings.NewReader(wire), issue225PanicReader{}))}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	out := make([]byte, len(wire))
	if _, err = io.ReadFull(resp.Body, out); err != nil || string(out) != wire {
		t.Fatalf("native reader: %v", err)
	}
	if err = resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
}

type issue225PanicReader struct{}

func (issue225PanicReader) Read([]byte) (int, error) { panic("unexpected read after terminal event") }

func TestIssue225NativeIdle(t *testing.T) {
	ctx := internalstream.WithAttempt(internalstream.WithPolicy(t.Context(), internalstream.Policy{IdleTimeout: "60ms"}, ""), false)
	req, _ := http.NewRequestWithContext(ctx, "POST", "https://local.invalid", nil)
	resp, err := DoNativeStream(req, nil, "local", "new", StreamResponses, func(r *http.Request) (*http.Response, error) {
		reader, w := io.Pipe()
		go func() {
			defer w.Close()
			ticker := time.NewTicker(2 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-r.Context().Done():
					return
				case <-ticker.C:
					if _, e := io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"new\",\"sequence_number\":1}\n\n"); e != nil {
						return
					}
				}
			}
		}()
		return &http.Response{StatusCode: 200, Body: reader}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, err = io.Copy(io.Discard, resp.Body)
	if !errors.Is(err, chatstream.ErrIdle) {
		t.Fatalf("duplicate sequence should expire: %v", err)
	}
}
