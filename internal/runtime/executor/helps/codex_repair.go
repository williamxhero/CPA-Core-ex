package helps

import (
	"context"
	"net/http"
	"strconv"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// ApplyCodexRepair runs after replay injection and before payload configuration.
// The normal sanitizer strips orphan reasoning IDs when store is disabled.
func ApplyCodexRepair(ctx context.Context, doc *ojson.Doc) {
	if !cliproxyexecutor.CodexRepairActive(ctx) || doc == nil {
		return
	}
	input := doc.Get("input")
	if !input.IsArray() {
		return
	}
	for i, item := range input.Array() {
		if item.Get("type").String() != "reasoning" || !item.Get("encrypted_content").Exists() {
			continue
		}
		path := "input." + strconv.Itoa(i)
		_ = doc.Delete(path + ".encrypted_content")
		if !doc.Get("store").Bool() && item.Get("id").Exists() {
			_ = doc.Delete(path + ".id")
		}
	}
}

// CodexRepairError is called only for upstream rejections before output or side effects.
func CodexRepairError(ctx context.Context, err error, body []byte) error {
	if err == nil || ctx == nil || ctx.Err() != nil || (!clienterror.IsThinkingSignatureInvalid(err) && !clienterror.IsContextValidationFailed(err)) {
		return err
	}
	switch clienterror.HTTPStatusFromError(err) {
	case http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden, http.StatusTooManyRequests:
		return err
	}
	count := 0
	input := ojson.GetBytesNoCopy(body, "input")
	if input.IsArray() {
		for _, item := range input.Array() {
			if item.Get("type").String() == "reasoning" && item.Get("encrypted_content").Exists() {
				count++
			}
		}
	}
	return cliproxyexecutor.NewCodexRepairRejection(err, count)
}

// CodexRepairEventError rejects replay when the failure frame itself reports
// output, even if the transport delivered no earlier business events.
func CodexRepairEventError(ctx context.Context, err error, body, event []byte) error {
	for _, path := range []string{"response.output.0", "body.response.output.0", "output.0"} {
		if ojson.GetBytesNoCopy(event, path).Exists() {
			return err
		}
	}
	return CodexRepairError(ctx, err, body)
}
