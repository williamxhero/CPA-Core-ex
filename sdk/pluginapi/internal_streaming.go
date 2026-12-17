package pluginapi

import "time"

// HostInternalStreamingRequest describes the translated route before any
// upstream send. The host resolves the credential from the callback context.
// A nil Legacy list is absent; an explicit empty list disables aggregation.
type HostInternalStreamingRequest struct {
	HostCallbackID string        `json:"host_callback_id"`
	Endpoint       string        `json:"endpoint"`
	Model          string        `json:"model"`
	Protocol       string        `json:"protocol"`
	Capability     string        `json:"capability"`
	Compatible     bool          `json:"compatible"`
	Legacy         []string      `json:"legacy"`
	Idle           time.Duration `json:"idle"`
}

// HostInternalStreamingResponse controls the transport of this attempt only.
type HostInternalStreamingResponse struct {
	Aggregate    bool          `json:"aggregate"`
	IncludeUsage bool          `json:"include_usage"`
	Idle         time.Duration `json:"idle"`
	Reason       string        `json:"reason"`
}
