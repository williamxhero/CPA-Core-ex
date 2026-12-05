package resourcecatalog

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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

func apiKeyCredentialFixture(t *testing.T) (*Catalog, string, string, resource.Snapshot) {
	t.Helper()
	dir := t.TempDir()
	authDir := filepath.Join(dir, "auth")
	if err := os.Mkdir(authDir, 0700); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "config.yaml")
	config := fmt.Sprintf(`oauth: {auth-dir: %q}
resource-catalog: {enabled: true}
api-keys: {}
plugins:
  enabled: true
  configs:
    cpa-credential-opencode:
      enabled: true
      base-url: https://opencode.ai/inference/go/v1
      api-keys:
        - value: oc_sk_initial
`, filepath.ToSlash(authDir))
	if err := os.WriteFile(configPath, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	authPath := filepath.Join(authDir, "opencode-owner.json")
	if err := os.WriteFile(authPath, []byte(`{"type":"opencode-go","id":"runtime-id","api_key":"oc_sk_initial"}`), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := Open(configPath, authDir, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	before, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	return c, configPath, authPath, before
}

func TestHostOwnedSaveAuthFileReadyApiKeyRotation(t *testing.T) {
	c, _, authPath, before := apiKeyCredentialFixture(t)
	row, ok := credentialRow(before)
	if !ok {
		t.Fatal("missing credential fixture")
	}
	if row.Identity != "valid" || row.Readiness != "ready" {
		t.Fatalf("fixture not ready: identity=%q readiness=%q", row.Identity, row.Readiness)
	}
	marker := row.ResourceID
	beforeVersion := row.Target.CredentialVersion
	rotated, err := json.Marshal(map[string]any{
		"type":        "opencode-go",
		"resource_id": marker,
		"id":          "runtime-id",
		"api_key":     "oc_sk_rotated",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.SaveAuthFile(authPath, rotated); err != nil {
		t.Fatal(err)
	}
	after, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	finalRow, ok := credentialRow(after)
	if !ok {
		t.Fatal("missing credential after host save")
	}
	if finalRow.Identity != "valid" || finalRow.Readiness != "ready" {
		t.Fatalf("api_key rotation blocked credential: identity=%q readiness=%q", finalRow.Identity, finalRow.Readiness)
	}
	if finalRow.Target.CredentialVersion != beforeVersion+1 {
		t.Fatalf("CredentialVersion = %d, want %d", finalRow.Target.CredentialVersion, beforeVersion+1)
	}
	if err = c.Check(after.Version, finalRow.Target); err != nil {
		t.Fatal("rotated target not observable", err)
	}
	data, err := os.ReadFile(authPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "oc_sk_rotated") {
		t.Fatal("rotated api_key not persisted")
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

func TestHostOwnedSaveAuthFileRejectsDuplicateSources(t *testing.T) {
	c, _, authPath, before := publicationFixture(t)
	row, ok := credentialRow(before)
	if !ok {
		t.Fatal("missing credential fixture")
	}
	marker := row.ResourceID
	duplicatePath := filepath.Join(filepath.Dir(authPath), "duplicate-marker.json")
	if err := os.WriteFile(duplicatePath, []byte(`{"type":"codex","resource_id":"`+marker+`","access_token":"duplicate"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.Reconcile(before.Version); err != nil {
		t.Fatal(err)
	}
	ambiguous, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	blockedRow, ok := credentialRow(ambiguous)
	if !ok || blockedRow.Identity != "ambiguous" || blockedRow.Readiness != "not_ready" {
		t.Fatal("duplicate sources did not fail-closed into ambiguous credential")
	}
	owned := []byte(`{"type":"codex","resource_id":"` + marker + `","access_token":"host-owned-token"}`)
	if _, err = c.SaveAuthFile(authPath, owned); !errors.Is(err, ErrConflict) {
		t.Fatalf("SaveAuthFile on ambiguous duplicate sources = %v, want ErrConflict", err)
	}
}

func TestHostOwnedSaveAuthFileRejectsUnprovenBlockedReplacement(t *testing.T) {
	c, _, authPath, before := publicationFixture(t)
	row, ok := credentialRow(before)
	if !ok {
		t.Fatal("missing credential fixture")
	}
	marker := row.ResourceID
	replaceWithCopy(t, authPath)
	if err := c.Reconcile(before.Version); err != nil {
		t.Fatal(err)
	}
	blockedSnap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	blockedRow, ok := credentialRow(blockedSnap)
	if !ok || blockedRow.Identity != "ambiguous" || blockedRow.Readiness != "not_ready" {
		t.Fatal("physical replacement did not block credential")
	}
	// A second competing source removes host-recovery eligibility (count>1).
	duplicatePath := filepath.Join(filepath.Dir(authPath), "competing.json")
	if err := os.WriteFile(duplicatePath, []byte(`{"type":"codex","resource_id":"`+marker+`","access_token":"other"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.Reconcile(blockedSnap.Version); err != nil {
		t.Fatal(err)
	}
	owned := []byte(`{"type":"codex","resource_id":"` + marker + `","access_token":"cannot-recover"}`)
	if _, err = c.SaveAuthFile(authPath, owned); !errors.Is(err, ErrConflict) {
		t.Fatalf("SaveAuthFile without host-recovery eligibility = %v, want ErrConflict", err)
	}
}
