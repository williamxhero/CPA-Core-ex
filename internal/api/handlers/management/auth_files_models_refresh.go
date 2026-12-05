package management

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// SelectedModelRefreshOutcome reports what a selected-auth model refresh did.
// Only SelectedModelRefreshPublished carries new data; every other value means
// the caller must answer with an HTTP error instead of claiming a refresh.
type SelectedModelRefreshOutcome int

const (
	// SelectedModelRefreshPublished means the fresh catalog was published for
	// exactly the selected credential.
	SelectedModelRefreshPublished SelectedModelRefreshOutcome = iota
	// SelectedModelRefreshUnsupported means the credential's plugin never
	// declared the selected_model_refresh capability.
	SelectedModelRefreshUnsupported
	// SelectedModelRefreshIdentityChanged means the credential, its credential
	// generation, or the answering plugin instance changed during the lookup.
	SelectedModelRefreshIdentityChanged
	// SelectedModelRefreshPluginFailed means the plugin reported an upstream
	// discovery failure, so no catalog is available.
	SelectedModelRefreshPluginFailed
)

// SelectedModelRefresher re-publishes plugin-discovered models for exactly one
// credential after a fresh provider lookup, and returns the model set now
// registered for it with an outcome the caller maps to an HTTP status.
type SelectedModelRefresher func(context.Context, *coreauth.Auth) ([]*registry.ModelInfo, SelectedModelRefreshOutcome)

// SetSelectedModelRefresher installs the selected-auth model publish seam.
func (h *Handler) SetSelectedModelRefresher(refresher SelectedModelRefresher) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.selectedModelRefresher = refresher
}

const selectedModelRefreshBodyLimit = 4 << 10

// RefreshAuthFileModels re-discovers the models of one selected credential and
// publishes them for that client only. GET on the same path stays a read-only
// registry read; this POST is the only operator-triggered upstream refresh.
func (h *Handler) RefreshAuthFileModels(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	name := strings.TrimSpace(c.Query("name"))
	if name == "" {
		name = selectedModelRefreshBodyName(c)
	}
	if name == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "name is required"})
		return
	}
	auth, matched := h.lookupAuthFile(name, "")
	if !matched || auth == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "auth_not_found"})
		return
	}
	if auth.Disabled || auth.Status == coreauth.StatusDisabled {
		// GET still serves the plugin catalog for a disabled credential; a
		// refresh never publishes routing models for one.
		c.JSON(http.StatusConflict, gin.H{"error": "credential_disabled"})
		return
	}
	h.mu.Lock()
	host := h.pluginHost
	refresher := h.selectedModelRefresher
	h.mu.Unlock()
	if refresher == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "selected_model_refresh_unavailable"})
		return
	}
	if host == nil || !host.SelectedModelRefreshSupported(auth.Provider) {
		// Negotiate the plugin-declared capability before doing any work: a
		// plugin that cannot re-discover upstream must not report success.
		c.JSON(http.StatusConflict, gin.H{"error": "selected_model_refresh_unsupported"})
		return
	}
	models, outcome := refresher(c.Request.Context(), auth)
	switch outcome {
	case SelectedModelRefreshPublished:
		c.JSON(http.StatusOK, gin.H{
			"refreshed": true,
			"models":    authFileModelEntries(models),
		})
	case SelectedModelRefreshPluginFailed:
		c.JSON(http.StatusBadGateway, gin.H{"error": "selected_model_refresh_failed"})
	case SelectedModelRefreshUnsupported:
		c.JSON(http.StatusConflict, gin.H{"error": "selected_model_refresh_unsupported"})
	default:
		c.JSON(http.StatusConflict, gin.H{"error": "identity_changed"})
	}
}

// selectedModelRefreshBodyName reads the optional JSON body selector. The name
// query parameter remains authoritative when both are present.
func selectedModelRefreshBodyName(c *gin.Context) string {
	if c.Request == nil || c.Request.Body == nil {
		return ""
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, selectedModelRefreshBodyLimit)
	decoder := json.NewDecoder(c.Request.Body)
	decoder.DisallowUnknownFields()
	var body struct {
		Name string `json:"name"`
	}
	if errDecode := decoder.Decode(&body); errDecode != nil {
		if errDecode == io.EOF {
			return ""
		}
		return ""
	}
	if decoder.Decode(new(any)) != io.EOF {
		return ""
	}
	return strings.TrimSpace(body.Name)
}

// authFileModelEntries renders registry models with the public management shape
// shared by the read-only and refresh responses.
func authFileModelEntries(models []*registry.ModelInfo) []gin.H {
	result := make([]gin.H, 0, len(models))
	for _, m := range models {
		if m == nil || strings.TrimSpace(m.ID) == "" {
			continue
		}
		entry := gin.H{
			"id": m.ID,
		}
		if m.DisplayName != "" {
			entry["display_name"] = m.DisplayName
		}
		if m.Type != "" {
			entry["type"] = m.Type
		}
		if m.OwnedBy != "" {
			entry["owned_by"] = m.OwnedBy
		}
		if m.CatalogSource != "" {
			entry["catalog_source"] = m.CatalogSource
		}
		result = append(result, entry)
	}
	return result
}
