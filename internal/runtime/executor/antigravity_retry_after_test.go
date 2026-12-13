package executor

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestAntigravityHTTPStatusErrForwardsPositiveTransientRetryAfter(t *testing.T) {
	two := 2 * time.Second
	retryInfo := []byte(`{"error":{"code":503,"message":"unavailable","status":"UNAVAILABLE","details":[{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"5s"}]}}`)
	quotaBody := []byte(`{"error":{"code":429,"message":"limited","status":"RESOURCE_EXHAUSTED","details":[{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"5s"}]}}`)

	t.Run("503 with retry-after", func(t *testing.T) {
		err := antigravityHTTPStatusErr(context.Background(), &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     http.Header{"Retry-After": {"2"}},
		}, []byte(`{"error":{"code":503,"message":"unavailable"}}`))
		requireRetryAfter(t, err, &two)
	})

	t.Run("503 header wins over retryinfo", func(t *testing.T) {
		err := antigravityHTTPStatusErr(context.Background(), &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     http.Header{"Retry-After": {"2"}},
		}, retryInfo)
		requireRetryAfter(t, err, &two)
	})

	t.Run("503 retryinfo without header", func(t *testing.T) {
		five := 5 * time.Second
		err := antigravityHTTPStatusErr(context.Background(), &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     http.Header{},
		}, retryInfo)
		requireRetryAfter(t, err, &five)
	})

	t.Run("502 without header", func(t *testing.T) {
		err := antigravityHTTPStatusErr(context.Background(), &http.Response{
			StatusCode: http.StatusBadGateway,
			Header:     http.Header{},
		}, []byte(`{"error":{"code":502,"message":"bad gateway"}}`))
		requireRetryAfter(t, err, nil)
	})

	t.Run("non-positive header", func(t *testing.T) {
		err := antigravityHTTPStatusErr(context.Background(), &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     http.Header{"Retry-After": {"0"}},
		}, []byte(`{"error":{"code":503,"message":"unavailable"}}`))
		requireRetryAfter(t, err, nil)
	})

	t.Run("status outside the set ignores the header", func(t *testing.T) {
		err := antigravityHTTPStatusErr(context.Background(), &http.Response{
			StatusCode: http.StatusBadRequest,
			Header:     http.Header{"Retry-After": {"2"}},
		}, []byte(`{"error":{"code":400,"message":"bad request"}}`))
		requireRetryAfter(t, err, nil)
	})

	t.Run("429 keeps body delay and ignores the header", func(t *testing.T) {
		five := 5 * time.Second
		header := http.Header{"Retry-After": {"2"}}
		withHeader := antigravityHTTPStatusErr(context.Background(), &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     header,
		}, quotaBody)
		withoutHeader := antigravityHTTPStatusErr(context.Background(), &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     http.Header{},
		}, quotaBody)
		requireRetryAfter(t, withHeader, &five)
		requireRetryAfter(t, withoutHeader, &five)
	})

	t.Run("429 without retryinfo honors Retry-After header", func(t *testing.T) {
		err := antigravityHTTPStatusErr(context.Background(), &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     http.Header{"Retry-After": {"2"}},
		}, []byte(`{"error":{"code":429,"message":"limited","status":"RESOURCE_EXHAUSTED"}}`))
		requireRetryAfter(t, err, &two)
	})
}
