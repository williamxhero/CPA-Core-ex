package resourcecatalog

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
)

func credentialRow(snapshot resource.Snapshot) (resource.Row, bool) {
	for _, row := range snapshot.Resources {
		if row.Kind == "credential" && row.ParentID == "" {
			return row, true
		}
	}
	return resource.Row{}, false
}

func atomicDriftWrite(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := misc.WriteFileAtomic(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestHostOwnedSaveAuthFileAfterAtomicDrift(t *testing.T) {
	c, _, authPath, before := publicationFixture(t)
	row, ok := credentialRow(before)
	if !ok {
		t.Fatal("missing credential fixture")
	}
	if row.Identity != "valid" || row.Readiness != "ready" {
		t.Fatalf("fixture not ready: identity=%q readiness=%q", row.Identity, row.Readiness)
	}
	marker := row.ResourceID
	drifted := []byte(`{"type":"codex","resource_id":"` + marker + `","access_token":"drifted-token"}`)
	atomicDriftWrite(t, authPath, drifted)
	if err := c.Reconcile(before.Version); err != nil {
		t.Fatal(err)
	}
	blocked, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	afterDrift, ok := credentialRow(blocked)
	if !ok {
		t.Fatal("missing credential after drift")
	}
	if afterDrift.Identity != "ambiguous" || afterDrift.Readiness != "not_ready" {
		t.Fatal("atomic drift did not block the credential")
	}
	owned := []byte(`{"type":"codex","resource_id":"` + marker + `","access_token":"host-owned-token"}`)
	if _, err = c.SaveAuthFile(authPath, owned); err != nil {
		t.Fatal(err)
	}
	recovered, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	afterSave, ok := credentialRow(recovered)
	if !ok {
		t.Fatal("missing credential after host save")
	}
	if afterSave.Identity != "valid" || afterSave.Readiness != "ready" {
		t.Fatalf("host-owned save left credential blocked: identity=%q readiness=%q", afterSave.Identity, afterSave.Readiness)
	}
	if err = c.Check(recovered.Version, afterSave.Target); err != nil {
		t.Fatal("recovered target not observable", err)
	}
}

func TestHostOwnedSaveAuthFileRecoversAlreadyBlocked(t *testing.T) {
	c, _, authPath, before := publicationFixture(t)
	row, ok := credentialRow(before)
	if !ok {
		t.Fatal("missing credential fixture")
	}
	marker := row.ResourceID
	atomicDriftWrite(t, authPath, []byte(`{"type":"codex","resource_id":"`+marker+`","access_token":"first-drift"}`))
	if err := c.Reconcile(before.Version); err != nil {
		t.Fatal(err)
	}
	blockedSnap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	blockedRow, ok := credentialRow(blockedSnap)
	if !ok || blockedRow.Identity != "ambiguous" || blockedRow.Readiness != "not_ready" {
		t.Fatal("fixture did not reach blocked ambiguous state")
	}
	record := c.state.Records[marker]
	if record == nil || !record.Blocked {
		t.Fatal("disk record not blocked")
	}
	recoveryPayload, err := json.Marshal(map[string]any{
		"type":         "codex",
		"resource_id":  marker,
		"access_token": "recovered-token",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.SaveAuthFile(authPath, recoveryPayload); err != nil {
		t.Fatal(err)
	}
	after, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	finalRow, ok := credentialRow(after)
	if !ok {
		t.Fatal("missing credential after recovery save")
	}
	if finalRow.Identity != "valid" || finalRow.Readiness != "ready" {
		t.Fatal("recovery save did not clear blocked credential")
	}
	data, err := os.ReadFile(authPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "recovered-token") {
		t.Fatal("recovery payload not persisted")
	}
}