package management

import (
	"encoding/hex"
	"io"
	"net/http"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/internalstream"
)

func (h *Handler) GetInternalStreaming(c *gin.Context) {
	h.mu.Lock()
	defer h.mu.Unlock()
	legacy := map[string][]string{}
	for id, name := range map[string]string{"cpa-credential-opencode": "opencode-go", "cpa-credential-qwen": "qwen"} {
		p := h.cfg.Plugins.Configs[id]
		var opt struct {
			Models []string `yaml:"aggregate-chat-models"`
		}
		if p.Raw.Decode(&opt) == nil && opt.Models != nil {
			legacy[name] = opt.Models
		}
	}
	entries, stats, dirty := internalstream.Snapshot(h.cfg.AuthDir)
	policy := h.cfg.InternalStreaming.Defaults()
	policy.IdleTimeout = h.cfg.InternalStreaming.IdleTimeout
	c.JSON(200, gin.H{"policy": policy, "entries": entries, "stats": stats, "legacy": legacy, "persistence_error": dirty})
}

func (h *Handler) PutInternalStreaming(c *gin.Context) {
	var v internalstream.Policy
	body := http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&v); err != nil || v.Mode == "" || v.Validate() != nil {
		c.JSON(400, gin.H{"error": "invalid internal-streaming policy"})
		return
	}
	if dec.Decode(new(any)) != io.EOF {
		c.JSON(400, gin.H{"error": "invalid internal-streaming policy"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	old := h.cfg.InternalStreaming
	h.cfg.InternalStreaming = v
	if !h.persistLocked(c) {
		h.cfg.InternalStreaming = old
	}
}

func (h *Handler) ClearInternalStreaming(c *gin.Context) {
	id := c.Query("id")
	_, hexErr := hex.DecodeString(id)
	if (id == "") != (c.Query("all") == "true") || (id != "" && (len(id) != 64 || hexErr != nil)) {
		c.JSON(400, gin.H{"error": "specify id or all=true"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := internalstream.Clear(h.cfg.AuthDir, id); err != nil {
		c.JSON(500, gin.H{"error": "failed to clear compatibility record"})
		return
	}
	c.JSON(200, gin.H{"status": "ok"})
}
