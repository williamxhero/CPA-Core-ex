package helps

import (
	"io"
	"net/http"
	"sync"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/chatstream"
	auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	executor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/internalstream"
)

// DoNativeStream observes a native SSE exchange, without changing its request
// payload, consuming a single byte ahead of the reader or issuing any retries.
// do returns a decoded body when the provider uses its own compression.
func DoNativeStream(req *http.Request, a *auth.Auth, provider, model, protocol string, do func(*http.Request) (*http.Response, error)) (*http.Response, error) {
	ctx := req.Context()
	x := PrepareInternalExchange(ctx, a, executor.Options{Stream: true}, provider, req.URL.String(), protocol, model, nil, false, false)
	resp, err := do(x.Start(req, nil))
	if err = x.Headers(resp, err); err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		x.Stop(&err)
		internalstream.Finish(ctx, true, 1)
		return nil, err
	}
	resp.Body = &nativeStreamBody{ReadCloser: resp.Body, x: x, failed: resp.StatusCode < 200 || resp.StatusCode >= 300}
	return resp, nil
}

type nativeStreamBody struct {
	io.ReadCloser
	x              *InternalExchange
	decoder        chatstream.Decoder
	mu             sync.Mutex
	closed, failed bool
	pending        int
}

func (b *nativeStreamBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, io.ErrClosedPipe
	}
	x := b.x
	// Preserve the original read error for the executor's diagnostics and
	// delivery accounting. Parent cancellation still suppresses late bytes.
	if x.ctx.Err() != nil && err != nil && err != io.EOF {
		b.failed = true
		return 0, err
	}
	_, _ = x.Write(p[:n])
	if err == io.EOF {
		x.eof = x.ms()
	}
	if !b.failed {
		b.pending += n
		if b.pending > maxInternalWire {
			// Bound the observer's memory even on a malformed unbounded event. Leave
			// the existing protocol reader in charge of its own frame size limits.
			b.decoder = chatstream.Decoder{}
			b.pending = n
		}
		_ = b.decoder.Feed(p[:n], err == io.EOF, func(data []byte) error {
			b.pending = 0
			x.observe(data)
			switch ojson.GetBytesNoCopy(data, "type").String() {
			case "response.failed", "error":
				b.failed = true
			}
			if ojson.GetBytesNoCopy(data, "error").IsObject() {
				b.failed = true
			}
			return nil
		})
	}
	if cause := x.Check(nil); cause != nil {
		b.failed = true
		return 0, cause
	}
	if err != nil && err != io.EOF {
		b.failed = true
	}
	return n, err
}
func (b *nativeStreamBody) Close() error {
	err := b.ReadCloser.Close()
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		failed := b.failed || err != nil || b.x.Check(nil) != nil || b.x.terminal < 0
		b.x.finish(err, failed)
		internalstream.Finish(b.x.ctx, failed, 1)
	}
	return err
}
