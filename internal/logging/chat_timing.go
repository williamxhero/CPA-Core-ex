package logging

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

type chatStartKey struct{}
type chatPickKey struct{}

// WithChatPick records only the elapsed scheduling call for this attempt.
// Auth preparation and plugin dispatch are outside that measurement.
func WithChatPick(ctx context.Context, elapsed time.Duration) context.Context {
	if _, ok := ChatStart(ctx); !ok {
		return ctx
	}
	return context.WithValue(ctx, chatPickKey{}, elapsed)
}

func ChatPickMilliseconds(ctx context.Context) int64 {
	if d, ok := ctx.Value(chatPickKey{}).(time.Duration); ok {
		return d.Milliseconds()
	}
	return -1
}

type chatTiming struct {
	start    time.Time
	request  context.Context
	attempts atomic.Int64
	stream   bool
}

// WithChatStart anchors each plugin attempt to the same non-streaming chat call.
func WithChatStart(ctx context.Context, start time.Time) context.Context {
	return context.WithValue(ctx, chatStartKey{}, &chatTiming{start: start, request: ctx})
}

// WithChatStreamStart distinguishes a downstream SSE connection from a
// stream opened by a plugin on behalf of a non-streaming caller.
func WithChatStreamStart(ctx context.Context, start time.Time) context.Context {
	return context.WithValue(ctx, chatStartKey{}, &chatTiming{start: start, request: ctx, stream: true})
}

func ChatClientStream(ctx context.Context) bool {
	t, ok := ctx.Value(chatStartKey{}).(*chatTiming)
	return ok && t.stream
}

func ChatStart(ctx context.Context) (time.Time, bool) {
	t, ok := ctx.Value(chatStartKey{}).(*chatTiming)
	if !ok {
		return time.Time{}, false
	}
	return t.start, true
}

// NextChatAttempt counts bridge operations, independent of business send accounting.
func NextChatAttempt(ctx context.Context) int64 {
	if t, ok := ctx.Value(chatStartKey{}).(*chatTiming); ok {
		return t.attempts.Add(1)
	}
	return 0
}

// ChatCancellation separates request termination from cancellation of a child
// operation. The bridge cannot infer why a plugin explicitly closed a stream.
func ChatCancellation(ctx context.Context) string {
	if t, ok := ctx.Value(chatStartKey{}).(*chatTiming); ok && t.request.Err() != nil {
		if errors.Is(context.Cause(t.request), context.DeadlineExceeded) {
			return "request_deadline"
		}
		return "request_canceled"
	}
	if ctx.Err() != nil {
		if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
			return "operation_deadline"
		}
		return "operation_canceled"
	}
	return "none"
}
