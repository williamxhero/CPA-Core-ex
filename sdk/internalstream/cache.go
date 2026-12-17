package internalstream

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
)

const maxRecords = 2048

type Entry struct {
	ID         string    `json:"id"`
	Provider   string    `json:"provider"`
	Protocol   string    `json:"protocol"`
	Model      string    `json:"model"`
	Capability string    `json:"capability"`
	Reason     string    `json:"reason"`
	Created    time.Time `json:"created_at"`
	Expires    time.Time `json:"expires_at"`
}
type Stat struct {
	Samples   int64  `json:"usage_samples"`
	Input     int64  `json:"input_tokens"`
	Output    int64  `json:"output_tokens"`
	Reasoning int64  `json:"reasoning_tokens"`
	Cached    int64  `json:"cached_tokens"`
	Provider  string `json:"provider"`
	Protocol  string `json:"protocol"`
	Reason    string `json:"reason"`
	Count     int64  `json:"count"`
	Failures  int64  `json:"failures"`
	Elapsed   int64  `json:"elapsed_ms"`
	Sends     int64  `json:"send_count"`
}
type cache struct {
	mu      sync.Mutex
	path    string
	now     func() time.Time
	data    map[string]Entry
	metrics map[string]Stat
	dirty   bool
}

var stores sync.Map
var volatile = newCache("")

func storeFor(dir string) *cache {
	if dir == "" {
		return volatile
	}
	path := filepath.Join(dir, ".cpa-internal-streaming", "compatibility-v1.cache")
	if v, ok := stores.Load(path); ok {
		return v.(*cache)
	}
	fresh := newCache(path)
	v, _ := stores.LoadOrStore(path, fresh)
	return v.(*cache)
}
func validID(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}
func newCache(path string) *cache {
	c := &cache{path: path, now: time.Now, data: map[string]Entry{}, metrics: map[string]Stat{}}
	if path == "" {
		return c
	}
	f, err := os.Open(path)
	if err != nil {
		return c
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 4<<20))
	var entries []Entry
	if err != nil || json.Unmarshal(raw, &entries) != nil || len(entries) > maxRecords {
		return c
	}
	now := c.now()
	for _, e := range entries {
		if validID(e.ID) && !e.Created.IsZero() && !e.Created.After(now) && e.Expires.After(now) && e.Expires.After(e.Created) && safeLabel(e.Provider) == e.Provider && safeLabel(e.Model) == e.Model && safeLabel(e.Capability) == e.Capability && safeLabel(e.Protocol) == e.Protocol {
			switch e.Reason {
			case "stream", "stream_options", "stream_options.include_usage":
				c.data[e.ID] = e
			}
		}
	}
	return c
}
func safeLabel(s string) string {
	if len(s) > 160 || strings.ContainsAny(s, "?@#\r\n\t") || strings.Contains(s, "://") {
		return "redacted"
	}
	return s
}
func (c *cache) lookup(key string, ttl time.Duration) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.data[key]
	if !ok {
		return ""
	}
	now := c.now()
	if now.Before(e.Created) || !now.Before(e.Expires) || !now.Before(e.Created.Add(ttl)) {
		delete(c.data, key)
		return ""
	}
	return e.Reason
}
func (c *cache) remember(key string, r Route, reason string, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now().UTC()
	if e, ok := c.data[key]; ok && (e.Reason == "stream" || reason != "stream") && !now.Before(e.Created) && now.Before(e.Expires) && now.Before(e.Created.Add(ttl)) {
		return
	}
	if len(c.data) >= maxRecords {
		var id string
		for k, e := range c.data {
			if id == "" || e.Expires.Before(c.data[id].Expires) {
				id = k
			}
		}
		delete(c.data, id)
	}
	c.data[key] = Entry{key, safeLabel(r.Provider), safeLabel(r.Protocol), safeLabel(r.Model), safeLabel(r.Capability), reason, now, now.Add(ttl)}
	c.dirty = c.flush() != nil
}
func (c *cache) flush() error {
	if c.path == "" {
		return nil
	}
	dir := filepath.Dir(c.path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	list := make([]Entry, 0, len(c.data))
	for _, e := range c.data {
		list = append(list, e)
	}
	raw, err := json.Marshal(list)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".compat-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), c.path)
}
func (c *cache) record(r Route, reason string, failed bool, elapsed time.Duration, sends int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := fingerprint(r.Provider, r.Protocol, reason)
	s, ok := c.metrics[key]
	if !ok {
		if len(c.metrics) >= maxRecords {
			return
		}
		s = Stat{Provider: safeLabel(r.Provider), Protocol: safeLabel(r.Protocol), Reason: reason}
	}
	s.Count++
	s.Elapsed += elapsed.Milliseconds()
	s.Sends += int64(sends)
	if failed {
		s.Failures++
	}
	c.metrics[key] = s
}

// ObserveUsage mirrors the existing final per-send usage report once. Native
// stream readers may close before the reporter publishes its final snapshot.
// These counters never participate in billing or credential decisions.
func ObserveUsage(ctx context.Context, input, output, reasoning, cached int64) {
	if ctx == nil || input < 0 || output < 0 || reasoning < 0 || cached < 0 || (input|output|reasoning|cached) == 0 {
		return
	}
	a, _ := ctx.Value(attemptKey{}).(*attempt)
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.usageRecorded || a.current.Reason == "" {
		return
	}
	a.usageRecorded = true
	c := a.db
	c.mu.Lock()
	defer c.mu.Unlock()
	r, reason := a.route, a.current.Reason
	key := fingerprint(r.Provider, r.Protocol, reason)
	s, ok := c.metrics[key]
	if !ok {
		if len(c.metrics) >= maxRecords {
			return
		}
		s = Stat{Provider: safeLabel(r.Provider), Protocol: safeLabel(r.Protocol), Reason: reason}
	}
	s.Samples++
	s.Input += input
	s.Output += output
	s.Reasoning += reasoning
	s.Cached += cached
	c.metrics[key] = s
}
func Snapshot(dir string) ([]Entry, []Stat, bool) {
	c := storeFor(dir)
	c.mu.Lock()
	defer c.mu.Unlock()
	list := make([]Entry, 0, len(c.data))
	metrics := make([]Stat, 0, len(c.metrics))
	now := c.now()
	for k, e := range c.data {
		if !now.Before(e.Expires) || now.Before(e.Created) {
			delete(c.data, k)
			continue
		}
		list = append(list, e)
	}
	for _, s := range c.metrics {
		metrics = append(metrics, s)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	sort.Slice(metrics, func(i, j int) bool {
		a, b := metrics[i], metrics[j]
		if a.Provider != b.Provider {
			return a.Provider < b.Provider
		}
		if a.Protocol != b.Protocol {
			return a.Protocol < b.Protocol
		}
		return a.Reason < b.Reason
	})
	return list, metrics, c.dirty
}
func Clear(dir, id string) error {
	c := storeFor(dir)
	c.mu.Lock()
	defer c.mu.Unlock()
	if id != "" && !validID(id) {
		return errors.New("invalid compatibility ID")
	}
	if id == "" {
		clear(c.data)
	} else {
		delete(c.data, id)
	}
	err := c.flush()
	c.dirty = err != nil
	return err
}
