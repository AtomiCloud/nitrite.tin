package config

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestValidateCacheEndpoints(t *testing.T) {
	cases := map[string]struct {
		endpoints map[int]string
		wantErr   bool
	}{
		"valid":   {map[int]string{0: "zinc-maincache:6379"}, false},
		"none":    {nil, false}, // absence is rejected by the Redis constructor, not the loader
		"blank":   {map[int]string{0: " "}, true},
		"no port": {map[int]string{0: "zinc-maincache"}, true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			cfg := RootConfig{ErrorPortal: ErrorPortalConfig{Url: "https://errors.example.test"}, Cache: map[string]CacheConfig{"MAIN": {Password: "hunter2", Endpoints: c.endpoints}}}

			// Act
			err := cfg.Validate("pichu")

			// Assert
			if (err != nil) != c.wantErr {
				t.Fatalf("err=%v wantErr=%v", err, c.wantErr)
			}
			if err != nil && strings.Contains(err.Error(), "hunter2") {
				t.Fatalf("error leaks the password: %v", err)
			}
		})
	}
}

func TestValidateErrorPortalOrigin(t *testing.T) {
	cases := map[string]struct {
		url       string
		landscape string
		wantErr   bool
	}{
		"https origin":     {"https://errors.example.test", "pichu", false},
		"https with port":  {"https://errors.example.test:8443", "pichu", false},
		"trailing slash":   {"https://errors.example.test/", "pichu", true},
		"empty query":      {"https://errors.example.test?", "pichu", true},
		"empty fragment":   {"https://errors.example.test#", "pichu", true},
		"uppercase scheme": {"HTTPS://errors.example.test", "pichu", true},
		"http rotom":       {"http://errors.example.test", "rotom", false},
		"http absol":       {"http://errors.example.test", "absol", false},
		"missing":          {"", "pichu", true},
		"blank":            {"  ", "pichu", true},
		"http in cluster":  {"http://errors.example.test", "pichu", true},
		"http local":       {"http://errors.example.test", "lapras", false},
		"path prefix":      {"https://errors.example.test/docs", "pichu", true},
		"query":            {"https://errors.example.test?x=1", "pichu", true},
		"fragment":         {"https://errors.example.test#x", "pichu", true},
		"credentials":      {"https://u:p@errors.example.test", "pichu", true},
		"no host":          {"https://", "pichu", true},
		"relative":         {"errors.example.test", "pichu", true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			cfg := RootConfig{ErrorPortal: ErrorPortalConfig{Url: c.url}}

			// Act
			err := cfg.Validate(c.landscape)

			// Assert
			if (err != nil) != c.wantErr {
				t.Fatalf("url=%q err=%v wantErr=%v", c.url, err, c.wantErr)
			}
		})
	}
}

func TestValidateCachesRequiresNamedClientWithNumericPort(t *testing.T) {
	good := CacheConfig{Endpoints: map[int]string{0: "zinc-maincache:6379"}}
	cases := map[string]struct {
		cache   map[string]CacheConfig
		wantErr bool
	}{
		"present":          {map[string]CacheConfig{"main": good}, false},
		"case-insensitive": {map[string]CacheConfig{"MAIN": good}, false},
		"absent":           {map[string]CacheConfig{"stream": good}, true},
		"no endpoint 0":    {map[string]CacheConfig{"main": {Endpoints: map[int]string{1: "h:6379"}}}, true},
		"empty endpoints":  {map[string]CacheConfig{"main": {}}, true},
		"alpha port":       {map[string]CacheConfig{"main": {Endpoints: map[int]string{0: "h:redis"}}}, true},
		"port zero":        {map[string]CacheConfig{"main": {Endpoints: map[int]string{0: "h:0"}}}, true},
		"port too big":     {map[string]CacheConfig{"main": {Endpoints: map[int]string{0: "h:70000"}}}, true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			cfg := RootConfig{Cache: c.cache}

			// Act
			err := cfg.ValidateCaches("main")

			// Assert
			if (err != nil) != c.wantErr {
				t.Fatalf("err=%v wantErr=%v", err, c.wantErr)
			}
		})
	}
}

func TestIsLocalLandscape(t *testing.T) {
	// Arrange / Act / Assert
	for _, l := range []string{"lapras", "tauros", "pinsir", "absol", "rotom"} {
		if !IsLocalLandscape(l) {
			t.Errorf("%s must be local", l)
		}
	}
	for _, l := range []string{"pichu", "pikachu", "raichu", ""} {
		if IsLocalLandscape(l) {
			t.Errorf("%s must not be local", l)
		}
	}
}

func TestValidateKtmbProxyFailsClosedInEveryLandscape(t *testing.T) {
	ptr := func(s string) *string { return &s }
	cases := map[string]struct {
		proxy   *string
		wantErr bool
	}{
		"unset":          {nil, false},
		"blank":          {ptr("   "), false},
		"empty":          {ptr(""), false},
		"delimiter only": {ptr(" ; ;"), true},
		"single semi":    {ptr(";"), true},
		"no scheme":      {ptr("proxy.example.com:8080"), true},
		"no host":        {ptr("http://"), true},
		"good list":      {ptr("http://a:1;http://b:2;"), false},
		"one bad entry":  {ptr("http://a:1;garbage"), true},
	}
	for name, c := range cases {
		for _, landscape := range []string{"pichu", "raichu", "lapras", "unknown"} {
			t.Run(name+"/"+landscape, func(t *testing.T) {
				// Arrange
				cfg := RootConfig{ErrorPortal: ErrorPortalConfig{Url: "https://errors.example.test"}}
				cfg.Ktmb.Proxy = c.proxy

				// Act
				err := cfg.Validate(landscape)

				// Assert: errors never echo the value
				if c.wantErr != (err != nil) {
					t.Fatalf("wantErr=%v got %v", c.wantErr, err)
				}
				if err != nil && c.proxy != nil && strings.Contains(err.Error(), *c.proxy) && strings.TrimSpace(*c.proxy) != "" && len(*c.proxy) > 3 {
					t.Fatalf("error leaks the value: %v", err)
				}
			})
		}
	}
}

func TestValidateEnricherLoginRequiresAnEmailAndNeverEchoesOne(t *testing.T) {
	cases := map[string]struct {
		email   string
		wantErr bool
	}{"empty": {"", true}, "blank": {"   ", true}, "set": {"someone@example.test", false}}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			var cfg RootConfig
			cfg.Enricher.Email = c.email

			// Act
			err := cfg.ValidateEnricherLogin()

			// Assert
			if c.wantErr != (err != nil) {
				t.Fatalf("wantErr=%v got %v", c.wantErr, err)
			}
			if err != nil && !strings.Contains(err.Error(), "enricher.email") {
				t.Fatalf("error must name the key: %v", err)
			}
		})
	}
}

// The committed defaults must never carry a login: the loaded base settings
// have an empty enricher email.
func TestCommittedSettingsCarryNoEnricherEmail(t *testing.T) {
	for _, f := range []string{"../../config/app/settings.yaml", "../../config/app/settings.lapras.yaml", "../../infra/consumer_chart/app/settings.yaml", "../../infra/consumer_chart/app/settings.lapras.yaml"} {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(b), "\n") {
			trim := strings.TrimSpace(line)
			if strings.HasPrefix(trim, "email:") && !strings.HasPrefix(strings.TrimSpace(strings.TrimPrefix(trim, "email:")), "''") {
				t.Errorf("%s commits an email default: %s", f, "email: <value>")
			}
		}
	}
}

func TestValidateBuyerContactRequired(t *testing.T) {
	for name, c := range map[string]struct {
		v       string
		wantErr bool
	}{"empty": {"", true}, "blank": {"  ", true}, "set": {"+10000000000", false}} {
		t.Run(name, func(t *testing.T) {
			// Arrange
			var cfg RootConfig
			cfg.Buyer.ContactNumber = c.v

			// Act
			err := cfg.ValidateBuyerContact()

			// Assert
			if c.wantErr != (err != nil) {
				t.Fatalf("wantErr=%v got %v", c.wantErr, err)
			}
			if err != nil && !strings.Contains(err.Error(), "buyer.contactNumber") {
				t.Fatalf("error must name the key: %v", err)
			}
		})
	}
}

// No committed settings or test file may carry a phone number or a personal
// (non-example) email: those come from Secrets.
func TestRepoCarriesNoPersonalContactData(t *testing.T) {
	phone := regexp.MustCompile(`\+[1-9][0-9]{9,14}\b`)
	email := regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`)
	allowedEmail := regexp.MustCompile(`@(example\.(com|org|test)|[a-z0-9.-]*\.local|users\.noreply\.github\.com)$|^[^@]*@(types|v[0-9])`)
	allowedPhone := map[string]bool{"+10000000000": true}
	var offenders []string
	_ = filepath.Walk("../..", func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if info.IsDir() {
			if n := info.Name(); n == ".git" || n == "node_modules" || n == "reports" {
				return filepath.SkipDir
			}
			return nil
		}
		ext := filepath.Ext(p)
		if ext != ".yaml" && ext != ".yml" && ext != ".go" && ext != ".json" && ext != ".md" && ext != ".mdx" {
			return nil
		}
		if strings.HasSuffix(p, "go.sum") || strings.HasSuffix(p, "validate_test.go") {
			return nil
		}
		b, _ := os.ReadFile(p)
		for _, m := range phone.FindAllString(string(b), -1) {
			if !allowedPhone[m] {
				offenders = append(offenders, p+": phone number")
			}
		}
		for _, m := range email.FindAllString(string(b), -1) {
			if !allowedEmail.MatchString(m) {
				offenders = append(offenders, p+": email")
			}
		}
		return nil
	})
	if len(offenders) > 0 {
		t.Fatalf("personal contact data committed (values not shown): %v", offenders)
	}
}
