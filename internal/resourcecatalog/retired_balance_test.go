package resourcecatalog

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
)

func TestRetiredBalanceGateStaysHeldWithoutReplayingWrites(t *testing.T) {
	c, path, authPath, before := publicationFixture(t)
	binding := func(s resource.Snapshot) resource.Binding {
		t.Helper()
		for _, r := range s.Resources {
			if r.Kind == "credential" && r.ParentID == "" {
				return resource.Binding{Scope: s.Version, Targets: append([]resource.Target{r.Target}, r.SourceBindings...)}
			}
		}
		t.Fatal("missing credential")
		return resource.Binding{}
	}
	// Seed the same signed ledger shape a pre-retirement writer produced.
	op := resource.GateOperation{Version: 1, OpID: "6ee26bfc-a9ab-4ad9-bb41-d76ab49b6e3d", Binding: binding(before), Owner: "cpa-manager.provider-balance.v1/fixture", Action: "pause", Subject: "credential", SourceVersion: strings.Repeat("a", 64), AuthIndex: "synthetic", Reason: "balance_low", EvidenceID: "balance/evidence"}
	c.mu.Lock()
	_, err := c.applyGateLocked(op)
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := Open(path, filepath.Dir(authPath), "")
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	snapshot, err := next.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	b := binding(snapshot)
	if err := next.AdmitInference(&b, "any-model"); !errors.Is(err, ErrGateDenied) {
		t.Fatalf("restart implicitly reopened paid-disabled credential: %v", err)
	}
	if _, _, err := next.GateOperation(op.OpID); err != nil {
		t.Fatalf("historical receipt was not retained: %v", err)
	}
	if _, err := next.ApplyObservedGate(op, 0, false); !errors.Is(err, ErrConflict) {
		t.Fatalf("retired operation replay: %v", err)
	}
	clear := op
	clear.OpID, clear.Binding, clear.Action, clear.ExpectedRevision = "6ee26bfc-a9ab-4ad9-bb41-d76ab49b6e3e", b, "clear", 1
	if _, err := next.ApplyObservedGate(clear, 0, true); !errors.Is(err, ErrConflict) {
		t.Fatalf("retired namespace still writable: %v", err)
	}
	state, err := next.GateState()
	if err != nil || state.Revision != 1 || len(state.Gates) != 1 {
		t.Fatalf("retired requests changed ledger: %+v %v", state, err)
	}
}
