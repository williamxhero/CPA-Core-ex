package auth

import (
	"net/http"
	"testing"
)

func TestStreamReplayShouldContinue(t *testing.T) {
	t.Parallel()
	transient := &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}
	invalid := &Error{Code: "invalid_request", HTTPStatus: http.StatusBadRequest, Message: "bad json"}

	if !streamReplayShouldContinue(transient, -1, 3, false) {
		t.Fatal("unbounded budget with remaining credentials must continue")
	}
	if streamReplayShouldContinue(transient, 2, 2, false) {
		t.Fatal("exhausted finite attempt budget must stop")
	}
	if streamReplayShouldContinue(invalid, -1, 1, false) {
		t.Fatal("request-invalid errors must not continue")
	}
	if !streamReplayShouldContinue(transient, -1, 5, true) {
		t.Fatal("unbounded budget may continue after stage exhaustion for advance")
	}
}
