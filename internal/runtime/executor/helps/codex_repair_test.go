package helps

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/MoeForge/moego/ojson"
	ex "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

type repairTestError struct {
	error
	status int
}

func (e repairTestError) StatusCode() int { return e.status }

func TestCodexRepairPreservesContext(t *testing.T) {
	const original = `{"include":["reasoning.encrypted_content"],"input":[{"type":"reasoning","id":"rs1","summary":[{"text":"summary"}],"encrypted_content":"one"},{"type":"message","content":"message"},{"type":"function_call","call_id":"f","arguments":"{}"},{"type":"function_call_output","call_id":"f","output":"result"},{"type":"compaction","encrypted_content":"keep"},{"type":"reasoning","summary":[],"encrypted_content":"two"}]}`
	ctx := ex.WithCodexRepair(context.Background())
	doc := ojson.NewDocString(original)
	ApplyCodexRepair(ctx, doc)
	if doc.String() != original {
		t.Fatal("changed initial request")
	}
	for _, msg := range []string{`{"error":{"code":"invalid_encrypted_content"}}`, `{"response":{"error":{"code":"thinking_signature_invalid"}}}`, "The encrypted content could not be verified. Retry without the invalid encrypted items.", "Invalid signature in thinking block"} {
		cause := repairTestError{errors.New(msg), 400}
		err := fmt.Errorf("upstream: %w", CodexRepairError(ctx, cause, []byte(original)))
		if ex.CodexRepairCount(err) != 2 || !errors.Is(err, cause) {
			t.Fatalf("rejection: %v", err)
		}
	}
	err := CodexRepairError(ctx, errors.New("The encrypted content could not be verified."), []byte(original))
	if !ex.BeginCodexRepair(ctx, err) || ex.BeginCodexRepair(ex.WithCodexRepair(ctx), err) {
		t.Fatal("repair must be claimed exactly once")
	}
	for range 2 {
		doc = ojson.NewDocString(original)
		ApplyCodexRepair(ctx, doc)
		if doc.String() != `{"include":["reasoning.encrypted_content"],"input":[{"type":"reasoning","summary":[{"text":"summary"}]},{"type":"message","content":"message"},{"type":"function_call","call_id":"f","arguments":"{}"},{"type":"function_call_output","call_id":"f","output":"result"},{"type":"compaction","encrypted_content":"keep"},{"type":"reasoning","summary":[]}]}` {
			t.Fatal(doc.String())
		}
	}
	if ex.CodexRepairActive(ex.WithFreshCodexRepair(ctx)) {
		t.Fatal("repair leaked to next turn")
	}
}

func TestCodexRepairRejectsUnchangedReplay(t *testing.T) {
	ctx := ex.WithCodexRepair(context.Background())
	cause := errors.New("The encrypted content could not be verified.")
	for _, status := range []int{401, 402, 403, 429} {
		err := repairTestError{cause, status}
		if CodexRepairError(ctx, err, nil) != err {
			t.Fatal(status)
		}
	}
	bad := errors.New("invalid value")
	if CodexRepairError(ctx, bad, nil) != bad {
		t.Fatal("unrelated validation failure")
	}
	err := CodexRepairError(ctx, cause, []byte(`{"input":[{"type":"compaction","encrypted_content":"keep"}]}`))
	if !ex.IsCodexRepairRejection(err) || ex.BeginCodexRepair(ctx, err) || !ex.CodexRepairActive(ctx) {
		t.Fatal("must rotate without identical retry")
	}
}

func TestCodexRepairFailureWithOutput(t *testing.T) {
	cause := errors.New("The encrypted content could not be verified.")
	event := []byte(`{"type":"response.failed","response":{"output":[{"type":"web_search_call"}]}}`)
	if CodexRepairEventError(ex.WithCodexRepair(t.Context()), cause, nil, event) != cause {
		t.Fatal("replayed a failure carrying tool output")
	}
}

func TestContextRepairSafety(t *testing.T) {
	cause := repairTestError{errors.New(`data: {"error":{"code":"upstream_unavailable","message":"对话上下文校验失败。"}}`), 400}
	ctx, cancel := context.WithCancel(ex.WithCodexRepair(t.Context()))
	defer cancel()
	body := []byte(`{"input":[{"type":"reasoning","encrypted_content":"private"}]}`)
	if err := CodexRepairEventError(ctx, cause, body, []byte(`{"response":{"output":[{"type":"message"}]}}`)); err != cause {
		t.Fatal("replayed committed output")
	}
	err := CodexRepairError(ctx, cause, []byte(`{"input":[{"type":"compaction","encrypted_content":"keep"}]}`))
	if !ex.IsCodexRepairRejection(err) || ex.BeginCodexRepair(ctx, err) || !ex.CodexRepairActive(ctx) {
		t.Fatal("expected rotation without identical retry")
	}
	cancel()
	if CodexRepairError(ctx, cause, body) != cause {
		t.Fatal("replayed cancelled request")
	}
}
