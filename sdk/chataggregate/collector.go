// Package chataggregate turns native Chat Completions or Responses SSE
// data events into a single response in the same upstream protocol.
package chataggregate

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
)

var (
	ErrTruncated = fmt.Errorf("incomplete upstream stream: %w", io.ErrUnexpectedEOF)
	ErrInvalid   = errors.New("invalid upstream stream event")
	ErrTooLarge  = errors.New("upstream stream exceeds aggregation limit")
	ErrUpstream  = errors.New("upstream stream reported failure")
)

// UpstreamError retains the provider's event for classification. Never
// include Data in diagnostics: it may also contain partial model output.
type UpstreamError struct{ Data []byte }

func (e *UpstreamError) Error() string { return ErrUpstream.Error() }
func (e *UpstreamError) Unwrap() error { return ErrUpstream }

type object = map[string]any

// Collector is owned by one read loop and one upstream attempt.
type Collector struct {
	responses bool
	remaining int64
	done      bool
	err       error
	envelope  object
	choices   map[int]*choice
	items     map[int]*item
	ids       map[string]int
}

// New limits cumulative SSE data bytes, including metadata and snapshots.
// A non-positive limit uses 64 MiB.
func New(responses bool, maxBytes int64) *Collector {
	if maxBytes <= 0 {
		maxBytes = 64 << 20
	}
	return &Collector{responses: responses, remaining: maxBytes, envelope: object{},
		choices: make(map[int]*choice), items: make(map[int]*item), ids: make(map[string]int)}
}

// Done is false after a Chat finish_reason so a trailing usage event is read.
func (c *Collector) Done() bool { return c.done || c.err != nil }

func decode(data []byte) (object, error) {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var event object
	err := d.Decode(&event)
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, ErrTruncated
	}
	if err != nil || event == nil || len(bytes.TrimSpace(data[d.InputOffset():])) != 0 {
		return nil, ErrInvalid
	}
	return event, nil
}

// Add consumes one complete SSE data field, without its "data:" prefix.
// An error poisons this attempt so a later terminal event cannot mask it.
func (c *Collector) Add(data []byte) (bool, error) {
	if c.Done() {
		return false, c.err
	}
	if int64(len(data)) > c.remaining {
		c.err = ErrTooLarge
		return false, c.err
	}
	c.remaining -= int64(len(data))
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return false, nil
	}
	if bytes.Equal(data, []byte("[DONE]")) {
		c.done = true
		if c.responses {
			c.err = ErrTruncated
		}
		return false, c.err
	}
	event, err := decode(data)
	if err != nil {
		c.err = err
		return false, err
	}
	typ := str(event["type"])
	response, _ := event["response"].(object)
	switch {
	case event["error"] != nil || response["error"] != nil || typ == "error" ||
		typ == "response.failed" || typ == "response.cancelled" ||
		response["status"] == "failed" || response["status"] == "cancelled":
		c.err = &UpstreamError{Data: bytes.Clone(data)}
	case c.responses:
		c.err = c.addResponse(typ, event, response)
	default:
		c.err = c.addChat(event)
	}
	return c.err == nil && progressKind(c.responses, event) != "", c.err
}

// Result is valid at Done or a clean EOF. Chat requires a finish_reason
// for every observed choice. Responses requires a terminal response event.
func (c *Collector) Result() ([]byte, error) {
	if c.err != nil {
		return nil, c.err
	}
	var err error
	if c.responses {
		err = c.finishResponse()
	} else {
		err = c.finishChat()
	}
	if err != nil {
		return nil, err
	}
	doc := ojson.NewDocString("{}")
	for key, value := range c.envelope {
		if errSet := doc.Set(ojson.Escape(key), value); errSet != nil {
			return nil, ErrInvalid
		}
	}
	return doc.Bytes(), nil
}

func str(v any) string { s, _ := v.(string); return s }

// Reject fractional, negative and overflowing indexes. Never allocate a
// slice based on an index supplied by a provider.
func index(v any, fallback int) (int, error) {
	if v == nil {
		return fallback, nil
	}
	n, ok := v.(json.Number)
	if !ok {
		return 0, ErrInvalid
	}
	i, err := strconv.Atoi(n.String())
	if err != nil || i < 0 {
		return 0, ErrInvalid
	}
	return i, nil
}

func keys[T any](m map[int]T) []int { return slices.Sorted(maps.Keys(m)) }

// Keep deltas in builders until a snapshot arrives or the stream ends.
// Repeated identical text deltas are meaningful and must both be appended.
type record struct {
	fields object
	deltas map[string]*strings.Builder
}

func newRecord() *record { return &record{fields: object{}, deltas: make(map[string]*strings.Builder)} }

func (r *record) append(key string, s string) {
	b := r.deltas[key]
	if b == nil {
		b = &strings.Builder{}
		b.WriteString(str(r.fields[key]))
		r.deltas[key] = b
	}
	b.WriteString(s)
}

func (r *record) snapshot(values object) {
	for k, v := range values {
		if list, ok := v.([]any); ok && len(list) == 0 && r.fields[k] != nil {
			continue
		}
		if (v == "" || v == nil) && (r.deltas[k] != nil || str(r.fields[k]) != "") {
			continue
		}
		delete(r.deltas, k)
		r.fields[k] = v
	}
}

func (r *record) result() object {
	for k, b := range r.deltas {
		r.fields[k] = b.String()
	}
	return r.fields
}
