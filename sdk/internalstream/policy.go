// Package internalstream selects the upstream transport without changing the
// caller's stream mode. Admission, retry and replay authorization stay in Core.
package internalstream

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/ojson"
)

type Provider struct {
	Mode          string   `yaml:"mode,omitempty" json:"mode"`
	ExcludeModels []string `yaml:"exclude-models,omitempty" json:"exclude-models"`
}
type Policy struct {
	Mode        string              `yaml:"mode,omitempty" json:"mode"`
	IdleTimeout string              `yaml:"idle-timeout,omitempty" json:"idle-timeout"`
	TTL         string              `yaml:"compatibility-cache-ttl,omitempty" json:"compatibility-cache-ttl"`
	Providers   map[string]Provider `yaml:"providers,omitempty" json:"providers"`
}

func (p Policy) Defaults() Policy {
	if p.Mode == "" {
		p.Mode = "auto"
	}
	if p.IdleTimeout == "" {
		p.IdleTimeout = "5m"
	}
	if p.TTL == "" {
		p.TTL = "24h"
	}
	if p.Providers == nil {
		p.Providers = map[string]Provider{}
	}
	return p
}
func (p Policy) Validate() error {
	p = p.Defaults()
	if p.Mode != "auto" && p.Mode != "off" {
		return errors.New("invalid internal-streaming mode")
	}
	for _, v := range []string{p.IdleTimeout, p.TTL} {
		if d, e := time.ParseDuration(v); e != nil || d <= 0 {
			return errors.New("invalid internal-streaming duration")
		}
	}
	for name, c := range p.Providers {
		if name == "" || strings.TrimSpace(name) != name || strings.ToLower(name) != name || (c.Mode != "" && c.Mode != "auto" && c.Mode != "off") {
			return errors.New("invalid internal-streaming provider")
		}
		for _, m := range c.ExcludeModels {
			if strings.TrimSpace(m) == "" || strings.TrimSpace(m) != m {
				return errors.New("invalid excluded model")
			}
		}
	}
	return nil
}

type Route struct {
	Provider, Endpoint, Protocol, Model, Identity, Capability string
	Compatible, Native, Existing                              bool
	Legacy                                                    []string
	Idle                                                      time.Duration
}
type Decision struct {
	Aggregate, IncludeUsage bool
	Reason                  string
	Idle                    time.Duration
	state                   *attempt
	generation              uint64
}
type policyKey struct{}
type attemptKey struct{}
type selection struct {
	policy Policy
	db     *cache
	ttl    time.Duration
	idle   time.Duration
}
type attempt struct {
	mu sync.Mutex
	selection
	started       time.Time
	current       Decision
	route         Route
	key           string
	rejected      int
	parameter     string
	forceOriginal bool
	finished      bool
	usageRecorded bool
}

func WithPolicy(ctx context.Context, p Policy, dir string) context.Context {
	idle, _ := time.ParseDuration(p.IdleTimeout)
	p = p.Defaults()
	ttl, _ := time.ParseDuration(p.TTL)
	if p.Validate() != nil {
		p.Mode = "off"
		ttl = 24 * time.Hour
		idle = 0
	}
	return context.WithValue(ctx, policyKey{}, selection{p, storeFor(dir), ttl, idle})
}
func WithAttempt(ctx context.Context, original bool) context.Context {
	s, ok := ctx.Value(policyKey{}).(selection)
	if !ok {
		ctx = WithPolicy(ctx, Policy{}, "")
		s = ctx.Value(policyKey{}).(selection)
	}
	return context.WithValue(ctx, attemptKey{}, &attempt{selection: s, started: time.Now(), forceOriginal: original})
}
func ProviderOptIn(ctx context.Context, name string) bool {
	s, _ := ctx.Value(policyKey{}).(selection)
	return s.policy.Mode == "auto" && s.policy.Providers[strings.ToLower(name)].Mode == "auto"
}
func fingerprint(parts ...string) string {
	h := sha256.New()
	for _, v := range parts {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(v)))
		h.Write(size[:])
		h.Write([]byte(v))
	}
	return hex.EncodeToString(h.Sum(nil))
}
func Decide(ctx context.Context, r Route) Decision {
	a, _ := ctx.Value(attemptKey{}).(*attempt)
	if a == nil {
		a = WithAttempt(ctx, false).Value(attemptKey{}).(*attempt)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	r.Provider = strings.ToLower(strings.TrimSpace(r.Provider))
	if r.Capability == "" {
		r.Capability = "text"
	}
	idle := a.idle
	if idle <= 0 {
		idle = r.Idle
	}
	if idle <= 0 {
		idle = 5 * time.Minute
	}
	d := Decision{Idle: idle, state: a, generation: a.current.generation + 1}
	a.route = r
	pc := a.policy.Providers[r.Provider]
	a.key = fingerprint("capabilities-v1", r.Provider, r.Endpoint, r.Protocol, r.Model, r.Identity, r.Capability, pc.Mode)
	switch {
	case r.Native:
		d.Reason = "native"
	case r.Existing:
		d.Reason = "existing"
	case a.forceOriginal:
		d.Reason = "fallback"
	case a.policy.Mode == "off" || pc.Mode == "off":
		d.Reason = "disabled"
	case slices.Contains(pc.ExcludeModels, r.Model):
		d.Reason = "excluded"
	case r.Legacy != nil && !slices.Contains(r.Legacy, r.Model):
		d.Reason = "legacy_limit"
	case !r.Compatible || r.Provider == "" || r.Model == "" || r.Endpoint == "" || r.Protocol == "":
		d.Reason = "incompatible"
	default:
		switch a.db.lookup(a.key, a.ttl) {
		case "stream":
			d.Reason = "cached"
		case "stream_options", "stream_options.include_usage":
			d.Aggregate = true
			d.Reason = "cached_option"
		default:
			d.Reason = "aggregate"
			d.Aggregate = true
			d.IncludeUsage = r.Protocol == "chat-completions"
		}
	}
	a.current = d
	a.rejected = 0
	return d
}

// Rejection is accepted only on a real HTTP error with explicit structured
// parameter evidence. A message substring or SSE error is not sufficient.
func (d Decision) Reject(status int, body []byte) bool {
	a := d.state
	if a == nil || !d.Aggregate || len(body) > 64<<10 || (status != 400 && status != 422) || !ojson.ValidBytes(body) {
		return false
	}
	root := ojson.ParseBytes(body)
	// Unknown fields can carry nested execution evidence. Reject duplicate
	// keys as well, since parsers disagree about which value wins.
	envelope := func(obj ojson.Result, allowed ...string) bool {
		if !obj.IsObject() {
			return false
		}
		seen := map[string]bool{}
		valid := true
		obj.ForEach(func(k, v ojson.Result) bool {
			name := k.String()
			valid = !seen[name] && slices.Contains(allowed, name) && (name == "error" || (!v.IsObject() && !v.IsArray()))
			seen[name] = true
			return valid
		})
		return valid
	}
	if !envelope(root, "error", "type", "request_id") || !envelope(root.Get("error"), "message", "param", "code", "type") {
		return false
	}
	err := root.Get("error")
	if !err.IsObject() {
		return false
	}
	switch err.Get("code").String() {
	case "unsupported_parameter", "unsupported_value", "streaming_not_supported", "unsupported_streaming":
	default:
		return false
	}
	param := err.Get("param").String()
	if param != "stream" && !(d.IncludeUsage && (param == "stream_options" || param == "stream_options.include_usage")) {
		return false
	}
	if typ := err.Get("type").String(); typ != "" && typ != "invalid_request_error" && typ != "invalid_request" && typ != "unsupported_parameter" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.finished || a.rejected != 0 || a.current.generation != d.generation {
		return false
	}
	a.rejected = status
	a.parameter = param
	return true
}

// CommitRejection is called by Core only after verifying the observed
// business send, returned status and replay safety of the sealed attempt.
func CommitRejection(ctx context.Context) bool {
	a, _ := ctx.Value(attemptKey{}).(*attempt)
	if a == nil || ctx.Err() != nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.finished || a.rejected == 0 || a.parameter == "" {
		return false
	}
	a.db.remember(a.key, a.route, a.parameter, a.ttl)
	a.parameter = ""
	return true
}
func Reject(ctx context.Context, status int, body []byte) bool {
	a, _ := ctx.Value(attemptKey{}).(*attempt)
	if a == nil {
		return false
	}
	a.mu.Lock()
	d := a.current
	a.mu.Unlock()
	return d.Reject(status, body)
}

// Finish seals the attempt against late callbacks and returns verified
// transport rejection evidence, never authorization for another call.
func Finish(ctx context.Context, failed bool, sends int) int {
	a, _ := ctx.Value(attemptKey{}).(*attempt)
	if a == nil {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.finished {
		return 0
	}
	a.finished = true
	if a.current.Reason != "" {
		a.db.record(a.route, a.current.Reason, failed, time.Since(a.started), sends)
	}
	if !failed || sends != 1 {
		a.rejected = 0
	}
	return a.rejected
}
