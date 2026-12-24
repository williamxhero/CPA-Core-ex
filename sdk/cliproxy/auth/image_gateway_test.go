package auth

import (
	"context"
	"testing"
	"time"

	executor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func TestImageGatewayCooldown(t *testing.T) {
	const model = "image-gateway-model"
	m := newProviderRetryManager(6, -1, 0, 10*time.Millisecond)
	a := &Auth{ID: "image-gateway-auth", Provider: "image-gateway", Status: StatusActive}
	registerProviderRetryAuth(t, m, a, model)
	log := &providerRetryLog{}
	hint := 350 * time.Millisecond
	m.RegisterExecutor(&providerRetryStreamExecutor{providerRetryScriptExecutor: providerRetryScriptExecutor{provider: a.Provider, log: log}, stream: func(id string, call int) (*executor.StreamResult, error) {
		if call == 1 {
			return nil, withTrustedRetryAfter(&Error{HTTPStatus: 524, Message: "origin timeout"}, &hint)
		}
		return providerRetryCompletedStream(id), nil
	}})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	run := func() error {
		s, err := m.ExecuteStream(ctx, []string{a.Provider}, executor.Request{Model: model, Payload: []byte(`{"tools":[{"type":"image_generation"}]}`)}, executor.Options{Stream: true})
		if err != nil {
			return err
		}
		for chunk := range s.Chunks {
			if chunk.Err != nil {
				return chunk.Err
			}
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- run() }()
	for {
		current, _ := m.GetByID(a.ID)
		if state := existingModelState(current, model); state != nil && state.NextRetryAfter.After(time.Now()) {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("no cooldown, calls %v", log.snapshot())
		}
		time.Sleep(time.Millisecond)
	}
	if err := run(); err != nil {
		t.Errorf("waiting image: %v", err)
	}
	if err := <-done; err != nil {
		t.Errorf("original image: %v", err)
	}
	requireCallOrder(t, log.snapshot(), []string{a.ID, a.ID, a.ID})
}
