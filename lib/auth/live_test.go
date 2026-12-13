//go:build live

// SAFE live check of tin's real Logto provider against a LOCAL Logto + zinc.
// Never starts the pipeline or talks to KTMB. Run:
//
//	LOGTO_SEED_ENV=/path/to/zinc/infra/local/logto/.env go test -tags live -count=1 -v -run TestLive ./lib/auth
package auth

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/AtomiCloud/snatcherseal-tin/system/config"
)

func seedEnv(t *testing.T) map[string]string {
	p := os.Getenv("LOGTO_SEED_ENV")
	if p == "" {
		t.Skip("LOGTO_SEED_ENV not set")
	}
	f, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	env := map[string]string{}
	s := bufio.NewScanner(f)
	for s.Scan() {
		if k, v, ok := strings.Cut(s.Text(), "="); ok {
			env[k] = v
		}
	}
	return env
}

func postForm(t *testing.T, u, id, sec string, form url.Values) map[string]any {
	req, _ := http.NewRequest("POST", u, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth(id, sec)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var m map[string]any
	_ = json.NewDecoder(res.Body).Decode(&m)
	return m
}

func status(t *testing.T, zinc, path, bearer string, edit func(*http.Request) error) int {
	req, _ := http.NewRequest("GET", zinc+path, nil)
	if edit != nil {
		if err := edit(req); err != nil {
			t.Fatal(err)
		}
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	return res.StatusCode
}

func TestLive(t *testing.T) {
	env := seedEnv(t)
	logto := "http://localhost:" + env["LOGTO_PORT"]
	admin := "http://localhost:" + env["LOGTO_ADMIN_PORT"]
	zinc := os.Getenv("ZINC_URL")
	if zinc == "" {
		zinc = "http://localhost:9002"
	}
	resource := env["LOGTO_API_RESOURCE"]
	const path = "/api/v1.0/booking/refund" // GET, AdminOrTin, read-only

	cfg := config.LogtoConfig{
		TokenEndpoint: logto + "/oidc/token", ClientId: env["LOGTO_TIN_CLIENT_ID"],
		ClientSecret: env["LOGTO_TIN_CLIENT_SECRET"], Resource: resource, TimeoutSeconds: 10,
	}
	p, err := NewLogtoM2MCredentialProvider(cfg)
	if err != nil {
		t.Fatal(err)
	}
	edit := func(r *http.Request) error { return p.RequestEditor()(context.Background(), r) }

	// token claims via the same editor
	probe, _ := http.NewRequest("GET", zinc, nil)
	if err := edit(probe); err != nil {
		t.Fatal(err)
	}
	tok := strings.TrimPrefix(probe.Header.Get("Authorization"), "Bearer ")
	seg, _ := base64.RawURLEncoding.DecodeString(strings.Split(tok, ".")[1])
	var claims struct {
		Roles []string `json:"roles"`
		Aud   string   `json:"aud"`
	}
	_ = json.Unmarshal(seg, &claims)
	if len(claims.Roles) != 1 || claims.Roles[0] != "tin" || claims.Aud != resource {
		t.Fatalf("claims roles=%v aud=%s", claims.Roles, claims.Aud)
	}
	t.Logf("PASS provider token roles=%v aud=%s", claims.Roles, claims.Aud)

	if s := status(t, zinc, path, "", nil); s != 401 {
		t.Fatalf("no token: %d", s)
	}
	t.Log("PASS no token -> 401")
	if s := status(t, zinc, path, "", edit); s != 200 {
		t.Fatalf("tin provider: %d", s)
	}
	t.Log("PASS tin provider (RequestEditor) -> 200")

	mt := postForm(t, admin+"/oidc/token", env["LOGTO_MGMT_ID"], env["LOGTO_MGMT_SECRET"], url.Values{
		"grant_type": {"client_credentials"}, "resource": {"https://default.logto.app/api"}, "scope": {"all"}})
	body, _ := json.Marshal(map[string]string{"userId": env["LOGTO_TEST_USER_ID"]})
	req, _ := http.NewRequest("POST", logto+"/api/subject-tokens", strings.NewReader(string(body)))
	req.Header.Set("Authorization", "Bearer "+mt["access_token"].(string))
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var st map[string]any
	_ = json.NewDecoder(res.Body).Decode(&st)
	res.Body.Close()
	ut := postForm(t, logto+"/oidc/token", env["LOGTO_WEB_APP_ID"], env["LOGTO_WEB_APP_SECRET"], url.Values{
		"grant_type":         {"urn:ietf:params:oauth:grant-type:token-exchange"},
		"subject_token":      {st["subjectToken"].(string)},
		"subject_token_type": {"urn:ietf:params:oauth:token-type:access_token"},
		"resource":           {resource}})
	if s := status(t, zinc, path, ut["access_token"].(string), nil); s != 403 {
		t.Fatalf("plain user: %d", s)
	}
	t.Log("PASS plain user token -> 403")
}
