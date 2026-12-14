package cliproxy

// fork-requirement: CORE-02
// fork-requirement: CORE-19

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/api"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/credentialquota"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
)

func TestCodexSelectedCatalogRefreshThroughManagement(t *testing.T) {
	var whamReads, modelReads, failure atomic.Int32
	var entered, release = make(chan struct{}), make(chan struct{})
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "chatgpt.com" || r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer fixture-CANARY" || r.Header.Get("Chatgpt-Account-Id") != "fixture-account" {
			t.Error("request did not use the selected native OAuth authority")
			w.WriteHeader(401)
			return
		}
		switch r.URL.RequestURI() {
		case "/backend-api/wham/usage":
			whamReads.Add(1)
			plan := "free"
			if failure.Load() == 4 {
				plan = "unverified-new-tier"
			}
			fmt.Fprintf(w, `{"plan_type":%q,"rate_limit":{"allowed":true,"limit_reached":false,"primary_window":{"used_percent":0,"reset_at":%d,"limit_window_seconds":2592000},"secondary_window":null}}`, plan, time.Now().Add(time.Hour).Unix())
		case "/backend-api/codex/models?client_version=0.177.1":
			modelReads.Add(1)
			if r.Header.Get("User-Agent") != "codex_cli_rs/0.177.1" {
				t.Errorf("Codex model catalog User-Agent = %q, want codex_cli_rs/0.177.1", r.Header.Get("User-Agent"))
			}
			switch failure.Load() {
			case 1:
				w.WriteHeader(403)
				fmt.Fprint(w, "fixture-CANARY")
			case 2:
				fmt.Fprint(w, `{"models":[{"slug":"gpt-malformed","visibility":"list"}]}`)
			case 3:
				close(entered)
				<-release
				fmt.Fprint(w, `{"models":[{"slug":"gpt-stale-route","visibility":"list","supported_in_api":true}]}`)
			case 4, 5:
				fmt.Fprint(w, `{"models":[{"slug":"gpt-not-eligible","visibility":"list","supported_in_api":true,"available_in_plans":["plus"]}]}`)
			default:
				fmt.Fprint(w, `{"models":[
					{"slug":"gpt-fixture-new","visibility":"list","supported_in_api":true,"available_in_plans":["free","plus"]},
					{"slug":"gpt-6.2-sol","visibility":"list","supported_in_api":true,"minimal_client_version":"0.166.0"},
					{"slug":"gpt-6.3-astra","visibility":"list","supported_in_api":true,"minimal_client_version":"0.177.0"},
					{"slug":"gpt-fixture-paid","visibility":"list","supported_in_api":true,"available_in_plans":["plus"]},
					{"slug":"gpt-fixture-excluded","visibility":"list","supported_in_api":true},
					{"slug":"gpt-reserve","visibility":"hide","supported_in_api":true},
					{"slug":"codex-auto-review","visibility":"hide","supported_in_api":true},
					{"slug":"gpt-nonapi","visibility":"list","supported_in_api":false}
				]}`)
			}
		default:
			t.Error("unexpected upstream endpoint")
			w.WriteHeader(404)
		}
	}))
	seed := httptest.NewTLSServer(http.NotFoundHandler())
	cert := seed.TLS.Certificates[0]
	seed.Close()
	template, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	template.DNSNames = []string{"chatgpt.com"}
	template.IPAddresses = nil
	signer := cert.PrivateKey.(crypto.Signer)
	der, err := x509.CreateCertificate(rand.Reader, template, template, signer.Public(), signer)
	if err != nil {
		t.Fatal(err)
	}
	cert.Certificate = [][]byte{der}
	root, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(root)
	upstream.TLS = seed.TLS.Clone()
	upstream.TLS.Certificates[0] = cert
	upstream.StartTLS()
	t.Cleanup(upstream.Close)
	network := credentialquota.NetworkOptions{RootCAs: roots,
		LookupIP: func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("8.8.8.8")}}, nil
		},
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, upstream.Listener.Addr().String())
		},
	}

	t.Setenv("MANAGEMENT_PASSWORD", "")
	dir := t.TempDir()
	authDir := filepath.Join(dir, "auth")
	if err := os.Mkdir(authDir, 0700); err != nil {
		t.Fatal(err)
	}
	name := "codex-selected-catalog.json"
	path := filepath.Join(authDir, name)
	file := `{"type":"codex","access_token":"fixture-CANARY","account_id":"fixture-account","plan_type":"free","label":"keep-me","priority":7,"disabled":false}`
	if err := os.WriteFile(path, []byte(file), 0600); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "config.yaml")
	configData := []byte(fmt.Sprintf("server: {port: 0}\nmanagement: {secret-key: test-password}\noauth: {auth-dir: %q}\nresource-catalog: {enabled: true}\noauth-excluded-models: {codex: [gpt-fixture-excluded]}\noauth-model-alias: {codex: [{name: gpt-fixture-new, alias: fixture-route}]}\n", filepath.ToSlash(authDir)))
	if err := os.WriteFile(configPath, configData, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.ParseConfigBytes(configData)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := NewBuilder().WithConfig(cfg).WithConfigPath(configPath).WithLocalManagementPassword("test-password").Build()
	if err != nil {
		t.Fatal(err)
	}
	server := api.NewServer(cfg, svc.coreManager, svc.accessManager, configPath, append(svc.serverOptions, api.WithCredentialQuotaNetwork(network))...)
	t.Cleanup(func() { _ = server.Stop(context.Background()) })
	t.Cleanup(func() { GlobalModelRegistry().UnregisterClient(name) })
	if err := server.ReconcileResourceInventory(); err != nil {
		t.Fatal(err)
	}
	rawBefore, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	a := &coreauth.Auth{ID: name, FileName: name, Provider: "codex", Status: coreauth.StatusActive,
		Attributes: map[string]string{"path": path, "plan_type": "free", "priority": "7"}}
	if err := json.Unmarshal(rawBefore, &a.Metadata); err != nil {
		t.Fatal(err)
	}
	if err := svc.runtimeAuthSyncHook()(context.Background(), a); err != nil {
		t.Fatal(err)
	}

	request := func(method, path string, payload []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewReader(payload))
		req.RemoteAddr = "127.0.0.1:1234"
		req.Header.Set("Authorization", "Bearer test-password")
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, req)
		return rec
	}
	models := func() string {
		t.Helper()
		rec := request(http.MethodGet, "/v0/management/auth-files/models?name="+name, nil)
		if rec.Code != 200 {
			t.Fatalf("models HTTP %d: %s", rec.Code, rec.Body)
		}
		return rec.Body.String()
	}
	baseline := models()
	if strings.Contains(baseline, "fixture-route") || modelReads.Load() != 0 {
		t.Fatal("GET models queried upstream or already had the observed route")
	}
	var sources struct{ Sources []resource.QuotaSource }
	rec := request(http.MethodGet, "/v8/management/credential-quota/sources", nil)
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &sources) != nil || len(sources.Sources) != 1 {
		t.Fatalf("selected source missing: %d %s", rec.Code, rec.Body)
	}
	s := sources.Sources[0]
	payload := func(models bool) []byte {
		q := struct {
			resource.QuotaQuery
			RefreshModels bool `json:"refreshModels,omitempty"`
		}{resource.QuotaQuery{Binding: s.Binding, AuthIndex: s.AuthIndex, SourceID: s.SourceID, SubjectID: s.SubjectID, SourceVersion: s.SourceVersion}, models}
		data, _ := json.Marshal(q)
		return data
	}
	query := func(data []byte, status string) {
		t.Helper()
		rec := request(http.MethodPost, "/v8/management/credential-quota/query", data)
		var obs struct {
			resource.QuotaObservation
			ModelQueryStatus string `json:"modelQueryStatus"`
		}
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &obs) != nil || obs.QueryStatus != "success" || obs.ModelQueryStatus != status || strings.Contains(rec.Body.String(), "CANARY") || strings.Contains(rec.Body.String(), "fixture-account") || strings.Contains(rec.Body.String(), "gpt-fixture") {
			t.Fatalf("query expected quota success/model status %q: %d %s", status, rec.Code, rec.Body)
		}
	}
	query(payload(false), "")
	if modelReads.Load() != 0 || whamReads.Load() != 1 {
		t.Fatal("quota-only request read model catalog")
	}
	query(payload(true), "success")
	adopted := models()
	for _, want := range []string{`"id":"fixture-route"`, `"id":"gpt-6.2-sol"`, `"id":"gpt-6.3-astra"`, `"id":"gpt-image-2"`, `"catalog_source":"provider_catalog"`, `"catalog_source":"local_builtin"`} {
		if !strings.Contains(adopted, want) {
			t.Fatalf("missing adopted registration %s: %s", want, adopted)
		}
	}
	for _, forbidden := range []string{"gpt-fixture-new", "gpt-fixture-paid", "gpt-fixture-excluded", "gpt-reserve", "codex-auto-review", "gpt-nonapi"} {
		if strings.Contains(adopted, forbidden) {
			t.Fatalf("unexpected registered model %s: %s", forbidden, adopted)
		}
	}
	if strings.Contains(adopted, `"id":"gpt-5.5"`) && strings.Contains(baseline, `"id":"gpt-5.5"`) {
		t.Fatal("static model survived authoritative selected catalog replacement")
	}
	// The normal Service registration path must not fall back to static models.
	current, ok := svc.coreManager.GetByID(name)
	if !ok || !svc.refreshModelRegistrationForAuth(current) || models() != adopted || modelReads.Load() != 1 {
		t.Fatal("ordinary model reconciliation lost the adopted catalog or read upstream")
	}
	for _, check := range []struct {
		mode   int32
		status string
	}{{1, "auth_error"}, {2, "parse_error"}, {4, "parse_error"}, {5, "parse_error"}} {
		failure.Store(check.mode)
		query(payload(true), check.status)
		if models() != adopted {
			t.Fatal("model failure replaced the adopted registration")
		}
	}
	if latest, err := os.ReadFile(path); err != nil || !bytes.Equal(rawBefore, latest) {
		t.Fatalf("refresh rewrote auth file: %v", err)
	}

	failure.Store(3)
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- request(http.MethodPost, "/v8/management/credential-quota/query", payload(true)) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("catalog read did not enter fixture")
	}
	current, ok = svc.coreManager.GetByID(name)
	if !ok {
		close(release)
		t.Fatal("selected auth missing")
	}
	current.Disabled = true
	current.Status = coreauth.StatusDisabled
	err = svc.runtimeAuthSyncHook()(context.Background(), current)
	close(release)
	if err != nil {
		t.Fatal(err)
	}
	stale := <-done
	if stale.Code != 409 && (stale.Code != 200 || strings.Contains(stale.Body.String(), `"modelQueryStatus":"success"`)) {
		t.Fatalf("stale query became current: %d %s", stale.Code, stale.Body)
	}
	if strings.Contains(models(), "gpt-stale-route") || len(GlobalModelRegistry().GetModelsForClient(name)) != 0 {
		t.Fatal("in-flight catalog query registered a manually disabled credential")
	}
}
