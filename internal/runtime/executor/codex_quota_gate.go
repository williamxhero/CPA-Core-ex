package executor

import (
	"context"
	"net/http"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func (e *CodexExecutor) codexHTTPBusinessError(ctx context.Context, a *cliproxyauth.Auth, res *http.Response, body, sent []byte, model string) statusErr {
	result := newCodexStatusErrWithHeadersAndCooling(res.StatusCode, res.Header, body, e.modelLevelCooling())
	evidence, ok := helps.ExtractCodexQuotaRejection(a, res, body, sent, model, time.Now())
	if !ok {
		return result
	}
	switch cliproxyexecutor.ObserveCodexQuotaOutcome(ctx, evidence) {
	case cliproxyexecutor.CodexQuotaHandled:
		// The durable gate owns the stop; a second cooldown for the same
		// event would only duplicate the restriction.
		result.persistentQuotaGate = true
		result.credentialScoped = false
	case cliproxyexecutor.CodexQuotaUnconfirmed:
		return unconfirmedCodexQuota(result)
	case cliproxyexecutor.CodexQuotaUnhandled:
		if cliproxyauth.PersistentRetryPilot(ctx) {
			// The OAuth inference response proves a window rejection. Without
			// current WHAM confirmation it does not prove every legal funding
			// source is exhausted. Do not turn this into a whole-account pause.
			result.credentialScoped = false
		} else {
			// The upstream rejection is still real even when the account-wide
			// confirmation could not be published. Keep the credential scope
			// and the body's reset deadline so the first 429 stops this
			// credential instead of becoming a transient retry loop that keeps
			// selecting the exhausted account.
			result.credentialScoped = true
		}
	}
	return result
}

func unconfirmedCodexQuota(result statusErr) statusErr {
	// Do not write a reboot-persistent reset cooldown as a substitute for
	// missing proof. Rotate away for this request only.
	result.credentialScoped = true
	result.unconfirmedCodexQuota = true
	result.retryAfter = nil
	return result
}
