package handlers

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"golang.org/x/net/context"
)

func (h *BaseAPIHandler) startRoutingTrace(ctx context.Context, requested, normalized, selection string, internal bool) {
	if internal || h.AuthManager == nil {
		return
	}
	c, _ := ctx.Value("gin").(*gin.Context)
	if c == nil || c.Request == nil {
		return
	}
	if selection == "" {
		selection = normalized
	}
	if id := h.AuthManager.StartRoutingTrace(ctx, requested, selection); id != "" && c.GetString(ginRoutingIDKey) == "" && !websocket.IsWebSocketUpgrade(c.Request) && !c.Writer.Written() {
		c.Set(ginRoutingIDKey, id)
		c.Header("X-Request-ID", id)
	}
}

func (h *BaseAPIHandler) startStreamRoutingTrace(ctx context.Context, requested, normalized, selection string, internal bool) {
	if internal || h.AuthManager == nil {
		return
	}
	c, _ := ctx.Value("gin").(*gin.Context)
	if c == nil || c.Request == nil {
		return
	}
	if selection == "" {
		selection = normalized
	}
	if id := h.AuthManager.StartStreamRoutingTrace(ctx, requested, selection); id != "" && c.GetString(ginRoutingIDKey) == "" && !websocket.IsWebSocketUpgrade(c.Request) && !c.Writer.Written() {
		c.Set(ginRoutingIDKey, id)
		c.Header("X-Request-ID", id)
	}
}

const ginRoutingIDKey = "trusted-scheduler-routing-request-id"

// PrepareChatRequestID runs before the first heartbeat, including when routing
// tracing is disabled. Never trust an inbound or upstream correlation header.
func PrepareChatRequestID(c *gin.Context, ctx context.Context) context.Context {
	id := logging.GetRequestID(ctx)
	if id == "" {
		var err error
		if id, err = logging.GenerateRequestID(); err != nil {
			return ctx
		}
		logging.SetGinRequestID(c, id)
		ctx = logging.WithRequestID(ctx, id)
	}
	c.Set(ginRoutingIDKey, id)
	c.Header("X-Request-ID", id)
	return coreauth.WithChatRoutingID(ctx)
}

func IsRoutingCorrelationHeader(c *gin.Context, key string) bool {
	return strings.EqualFold(key, "X-Request-ID") && c.GetString(ginRoutingIDKey) != ""
}

func externalExecutorSetupError(ctx context.Context, internal bool, err error) *interfaces.ErrorMessage {
	msg := executionErrorMessage(coreauth.ExternalExecutorRoutingError(ctx, err))
	if !internal {
		coreauth.FinishRoutingTrace(ctx, msg.StatusCode, msg.Error)
	}
	return msg
}

func (h *BaseAPIHandler) pluginExecutorForExecution(ctx context.Context, modelName string, internal bool) (PluginExecutorHost, *interfaces.ErrorMessage) {
	if h.AuthManager != nil && h.AuthManager.HomeEnabled() {
		return nil, externalExecutorSetupError(ctx, internal, coreauth.ExternalExecutorDisabledByHome(ctx, modelName))
	}
	if err := h.AuthManager.CheckProviderSchedulingUnboundExecution(ctx, modelName, pinnedAuthIDFromContext(ctx)); err != nil {
		return nil, externalExecutorSetupError(ctx, internal, err)
	}
	host := h.pluginExecutorHost()
	if host == nil {
		coreauth.RecordExternalExecutorRouting(ctx, "executor_not_available")
		return nil, externalExecutorSetupError(ctx, internal, &coreauth.Error{HTTPStatus: http.StatusBadGateway, Message: "plugin executor host is unavailable"})
	}
	return host, nil
}
