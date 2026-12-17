package chatstream

import (
	"context"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

// PluginRoute contains the resolved upstream protocol and the original
// caller shape. The body and account secrets never go into the callback.
type PluginRoute struct {
	HostCallbackID, Endpoint, Model, Source string
	Negotiated, Native                      bool
	Protocol                                Protocol
	Original, Body                          []byte
	Legacy                                  []string
	Idle                                    time.Duration
}

type PluginPlan struct {
	Body      []byte
	Aggregate bool
	Idle      time.Duration
	Reason    string
}

func (p PluginPlan) Context(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithValue(ctx, selectionKey{}, p.Reason), p.Idle)
}

// Resolve is a local capability check plus at most one host policy lookup.
// Older hosts use their original allowlist. A failed negotiation never
// permits an optimization that a newer host may have disabled.
func (r PluginRoute) Resolve(call func(context.Context, string, []byte) ([]byte, error)) PluginPlan {
	p := PluginPlan{Body: r.Body, Idle: r.Idle, Reason: "native"}
	if !r.Negotiated {
		if !r.Native {
			if Compatible(r.Original) {
				p.Body, p.Aggregate = Prepare(r.Body, r.Legacy, r.Model, r.Source, r.Protocol)
			}
			p.Reason = Selection(WithSelection(context.Background(), r.Legacy, r.Model, p.Aggregate))
		}
		return p
	}
	if call == nil || r.HostCallbackID == "" {
		return p
	}
	capability, ok := r.capability()
	var candidate []byte
	if !r.Native && ok && Compatible(r.Original) {
		candidate, ok = prepareCompatible(r.Body, r.Source, r.Protocol)
	} else {
		ok = false
	}
	payload, err := json.Marshal(pluginapi.HostInternalStreamingRequest{
		HostCallbackID: r.HostCallbackID, Endpoint: r.Endpoint, Protocol: string(r.Protocol), Model: r.Model,
		Compatible: ok, Capability: capability, Legacy: r.Legacy, Idle: r.Idle,
	})
	if err != nil {
		return p
	}
	ctx, cancel := context.WithTimeout(context.Background(), r.Idle)
	defer cancel()
	raw, err := call(ctx, pluginabi.MethodHostInternalStreaming, payload)
	var envelope pluginabi.Envelope
	var d pluginapi.HostInternalStreamingResponse
	if err != nil || json.Unmarshal(raw, &envelope) != nil || !envelope.OK || json.Unmarshal(envelope.Result, &d) != nil {
		return p
	}
	if d.Idle > 0 {
		p.Idle = d.Idle
	}
	p.Reason = d.Reason
	if !d.Aggregate || !ok {
		return p
	}
	if r.Protocol == Chat && !d.IncludeUsage {
		doc := ojson.NewDoc(r.Body)
		if doc.Set("stream", true) != nil {
			return p
		}
		candidate = doc.Bytes()
	}
	p.Aggregate, p.Body = true, candidate
	return p
}

func (r PluginRoute) capability() (string, bool) {
	if !json.Valid(r.Original) || !json.Valid(r.Body) {
		return "unknown", false
	}
	kind := "text"
	for _, body := range [][]byte{r.Original, r.Body} {
		doc := ojson.NewDoc(body)
		if doc.Get("response_format").Exists() || doc.Get("text.format").Exists() {
			if r.Protocol != Chat && r.Source != "openai-response" {
				return "structured", false
			}
			kind = "structured"
		}
		if len(doc.Get("tools").Array()) > 0 {
			if kind == "structured" {
				return "unknown", false
			}
			kind = "tools"
		}
		for _, key := range []string{"messages", "input"} {
			for _, message := range doc.Get(key).Array() {
				content := message.Get("content")
				if !content.IsArray() {
					continue
				}
				for _, part := range content.Array() {
					switch part.Get("type").String() {
					case "text", "input_text", "output_text":
					default:
						return "multimodal", false
					}
				}
			}
		}
	}
	return kind, true
}
