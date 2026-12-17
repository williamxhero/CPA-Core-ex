package pluginhost

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/chatstream"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/internalstream"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

type pluginStreamingKey struct{}

type pluginStreaming struct {
	provider, identity string
	native             bool
	queried            atomic.Bool
	plan               atomic.Pointer[pluginPlan]
}

type pluginPlan struct {
	reason, endpoint, model string
	aggregate               bool
}

func withPluginStreaming(ctx context.Context, req pluginapi.ExecutorRequest, native bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, pluginStreamingKey{}, &pluginStreaming{provider: req.AuthProvider, identity: req.AuthID, native: native})
}

func currentPluginPlan(ctx context.Context) *pluginPlan {
	if state, _ := ctx.Value(pluginStreamingKey{}).(*pluginStreaming); state != nil {
		return state.plan.Load()
	}
	return nil
}

func (h *Host) callHostInternalStreaming(ctx context.Context, raw []byte) ([]byte, error) {
	var req pluginapi.HostInternalStreamingRequest
	if json.Unmarshal(raw, &req) != nil {
		return nil, errors.New("invalid internal streaming request")
	}
	target, _, exists, err := h.resolveOwnedCallbackContext(ctx, req.HostCallbackID)
	if err != nil {
		return nil, err
	}
	if !exists || target.Err() != nil {
		return nil, context.Canceled
	}
	state, _ := target.Value(pluginStreamingKey{}).(*pluginStreaming)
	if state == nil || !state.queried.CompareAndSwap(false, true) {
		return nil, errors.New("internal streaming decision unavailable")
	}
	switch chatstream.Protocol(req.Protocol) {
	case chatstream.Chat, chatstream.Responses, chatstream.Messages:
	default:
		req.Compatible = false
	}
	d := internalstream.Decide(target, internalstream.Route{
		Provider: state.provider, Identity: state.identity, Endpoint: req.Endpoint, Protocol: req.Protocol, Model: req.Model,
		Capability: req.Capability, Compatible: req.Compatible, Native: state.native, Legacy: req.Legacy, Idle: req.Idle,
	})
	state.plan.Store(&pluginPlan{reason: d.Reason, aggregate: d.Aggregate, model: req.Model, endpoint: req.Endpoint})
	return marshalRPCResult(pluginapi.HostInternalStreamingResponse{Aggregate: d.Aggregate, IncludeUsage: d.IncludeUsage, Idle: d.Idle, Reason: d.Reason})
}

// Only a complete HTTP rejection from the selected endpoint may be learned.
// Do not interpret SSE error events, redirects, or plugin error envelopes.
func pluginRejectionCandidate(ctx context.Context, req pluginapi.HTTPRequest, resp *http.Response) bool {
	plan := currentPluginPlan(ctx)
	return plan != nil && plan.aggregate && resp.StatusCode >= 400 && resp.StatusCode < 500 &&
		req.Method == http.MethodPost && req.URL == plan.endpoint && resp.Request != nil &&
		resp.Request.URL != nil && resp.Request.URL.String() == plan.endpoint &&
		ojson.GetBytesNoCopy(req.Body, "model").String() == plan.model && ojson.GetBytesNoCopy(req.Body, "stream").Bool()
}
