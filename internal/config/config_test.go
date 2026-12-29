package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestTemplateIsValidAndExtractable(t *testing.T) {
	var cfg Config
	if err := json.Unmarshal(Template, &cfg); err != nil {
		t.Fatalf("embedded template is not valid JSON: %v", err)
	}

	path := filepath.Join(t.TempDir(), "config.json")
	if err := WriteTemplate(path); err != nil {
		t.Fatalf("WriteTemplate: %v", err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Fatalf("template mode = %04o, want 0600", got)
		}
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load extracted template: %v", err)
	}
	if loaded.ListenAddr != ":8080" {
		t.Fatalf("listen_addr = %q, want :8080", loaded.ListenAddr)
	}
	if loaded.ReasoningPassthrough {
		t.Fatal("template must default reasoning_passthrough to false")
	}
	if loaded.EffectiveUpstreamMode() != ModeDual {
		t.Fatalf("template upstream_mode = %q, want %q", loaded.EffectiveUpstreamMode(), ModeDual)
	}
	if loaded.DeepSeek.PathPrefix != "/deepseek" {
		t.Fatalf("template deepseek.path_prefix = %q, want /deepseek", loaded.DeepSeek.PathPrefix)
	}
	if loaded.DeepSeek.DisableDSML {
		t.Fatal("template must preserve DSML recovery by default")
	}
	if loaded.DeepSeek.UpstreamBaseURL != "https://api.deepseek.com" {
		t.Fatalf("template deepseek.upstream_base_url = %q, want https://api.deepseek.com", loaded.DeepSeek.UpstreamBaseURL)
	}
	if err := loaded.ValidateServer(); err != nil {
		t.Fatalf("dual-mode template should be valid out of the box for /deepseek: %v", err)
	}
}

func TestWriteTemplateDoesNotOverwrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	original := `{"listen_addr":":9"}`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := WriteTemplate(path); err == nil {
		t.Fatal("expected error when config already exists")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != original {
		t.Fatalf("existing config was modified: %s", data)
	}
}

func TestLoadDefaultsAndValidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	body := `{"upstream_base_url": " https://up.example/v1 "}`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ListenAddr != ":8080" {
		t.Fatalf("listen_addr default = %q, want :8080", cfg.ListenAddr)
	}
	if cfg.UpstreamBaseURL != "https://up.example/v1" {
		t.Fatalf("upstream_base_url = %q, want trimmed URL", cfg.UpstreamBaseURL)
	}
	if err := cfg.ValidateServer(); err != nil {
		t.Fatalf("ValidateServer: %v", err)
	}
}

func TestLoadMissingFile(t *testing.T) {
	_, err := Load(filepath.Join(t.TempDir(), "missing.json"))
	if !os.IsNotExist(err) {
		t.Fatalf("want not-exist error, got %v", err)
	}
}

func TestProxyURL(t *testing.T) {
	cases := []struct {
		name    string
		raw     string
		wantErr bool
	}{
		{"empty", "", false},
		{"http", "http://127.0.0.1:7890", false},
		{"https", "https://proxy.example:443", false},
		{"socks5", "socks5://user:pass@127.0.0.1:1080", false},
		{"socks5h", "socks5h://127.0.0.1:1080", false},
		{"path", "https://proxy.example/mirror", true},
		{"query", "https://proxy.example?token=secret", true},
		{"empty query", "https://proxy.example?", true},
		{"fragment", "https://proxy.example#fragment", true},
		{"unsupported scheme", "ftp://127.0.0.1:21", true},
		{"missing host", "http://", true},
		{"not a URL", "://bad", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{UpstreamBaseURL: "https://up.example/v1", UpstreamProxyURL: tc.raw}
			parsed, err := cfg.ProxyURL()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ProxyURL(%q): expected error", tc.raw)
				}
				if cfg.ValidateServer() == nil {
					t.Fatalf("ValidateServer must reject upstream_proxy_url %q", tc.raw)
				}
				if err != nil && strings.Contains(err.Error(), "secret") {
					t.Fatalf("ProxyURL error leaked credentials: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ProxyURL(%q): %v", tc.raw, err)
			}
			if (tc.raw == "") != (parsed == nil) {
				t.Fatalf("ProxyURL(%q) = %v, nil only for empty input", tc.raw, parsed)
			}
			if err := cfg.ValidateServer(); err != nil {
				t.Fatalf("ValidateServer: %v", err)
			}
		})
	}
}

func TestURLForLogRemovesCredentialsAndQuery(t *testing.T) {
	got := URLForLog("https://user:secret@proxy.example/path?token=private#fragment")
	if got != "https://proxy.example/path" {
		t.Fatalf("URLForLog = %q", got)
	}
	if got := URLForLog("://bad"); got != "<invalid>" {
		t.Fatalf("invalid URL log value = %q", got)
	}
}

func TestValidateServerRejectsUnsafeUpstreamURLs(t *testing.T) {
	for _, raw := range []string{
		"ftp://up.example/v1",
		"https://user:secret@up.example/v1",
		"https://up.example/v1?token=secret",
		"https://up.example/v1#fragment",
		"https://up.example/v1?",
	} {
		t.Run(raw, func(t *testing.T) {
			if err := (Config{UpstreamBaseURL: raw}).ValidateServer(); err == nil {
				t.Fatalf("ValidateServer accepted %q", raw)
			} else if strings.Contains(err.Error(), "secret") {
				t.Fatalf("ValidateServer error leaked credentials: %v", err)
			}
		})
	}
}

func TestValidateServerAllowsQueryOnFullUpstreamURL(t *testing.T) {
	cfg := Config{UpstreamChatCompletionsURL: "https://up.example/v1/chat/completions?api-version=2026-01-01"}
	if err := cfg.ValidateServer(); err != nil {
		t.Fatal(err)
	}
}

func TestLoadInvalidJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("expected parse error for invalid JSON")
	}
}

func TestLoadRejectsOversizedAndNonRegularFiles(t *testing.T) {
	dir := t.TempDir()
	largePath := filepath.Join(dir, "large.json")
	if err := os.WriteFile(largePath, make([]byte, maxConfigSize+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(largePath); err == nil || !strings.Contains(err.Error(), "limit") {
		t.Fatalf("oversized Load error = %v, want size limit", err)
	}

	if _, err := Load(dir); err == nil || !strings.Contains(err.Error(), "regular file") {
		t.Fatalf("directory Load error = %v, want regular-file rejection", err)
	}
}

func TestMigrateAddsMissingSettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	body := `{
  "listen_addr": ":9090",
  "upstream_base_url": "https://up.example/v1",
  "custom_note": "keep me",
  "update": {
    "channel": "dev"
  }
}`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}

	added, err := Migrate(path)
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	want := map[string]bool{
		"upstream_mode":                 true,
		"upstream_chat_completions_url": true,
		"upstream_proxy_url":            true,
		"reasoning_passthrough":         true,
		"retry_unsupported_params":      true,
		"bridge_tools":                  true,
		"deepseek":                      true,
		"update.source":                 true,
		"update.proxy_base_url":         true,
		"update.repo":                   true,
	}
	if len(added) != len(want) {
		t.Fatalf("added = %v, want keys %v", added, want)
	}
	for _, path := range added {
		if !want[path] {
			t.Fatalf("unexpected added path %q", path)
		}
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("migrated file is not valid JSON: %v", err)
	}
	if raw["custom_note"] != "keep me" {
		t.Fatal("unknown key was not preserved")
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ListenAddr != ":9090" {
		t.Fatalf("listen_addr = %q, existing value was not preserved", cfg.ListenAddr)
	}
	if cfg.UpstreamBaseURL != "https://up.example/v1" {
		t.Fatalf("upstream_base_url = %q, existing value was not preserved", cfg.UpstreamBaseURL)
	}
	if cfg.Update.Channel != "dev" {
		t.Fatalf("update.channel = %q, nested existing value was not preserved", cfg.Update.Channel)
	}
	if cfg.Update.Source != "github" {
		t.Fatalf("update.source = %q, want template default github", cfg.Update.Source)
	}
}

func TestMigratePreservesConfigPermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(`{"upstream_base_url":"https://up.example/v1"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Migrate(path); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("config mode=%#o, want 0600", got)
	}
}

func TestMigrateLeavesCompleteConfigUntouched(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := WriteTemplate(path); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	added, err := Migrate(path)
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if len(added) != 0 {
		t.Fatalf("added = %v, want none for a complete config", added)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("complete config file was rewritten")
	}
}

func TestMigrateMissingFile(t *testing.T) {
	_, err := Migrate(filepath.Join(t.TempDir(), "missing.json"))
	if !os.IsNotExist(err) {
		t.Fatalf("want not-exist error, got %v", err)
	}
}

func TestMigrateInvalidJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Migrate(path); err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestValidateServerDeepSeekMode(t *testing.T) {
	valid := Config{
		UpstreamMode:    ModeDeepSeekResponses,
		UpstreamBaseURL: "https://api.deepseek.com",
		DeepSeek: DeepSeek{
			ConflictStrategy:       ConflictStrategyAuto,
			DefaultReasoningEffort: "high",
			SessionCache:           SessionCache{TTL: "30m", MaxEntries: 1024},
		},
	}
	if err := valid.ValidateServer(); err != nil {
		t.Fatalf("valid deepseek config failed: %v", err)
	}
	if !valid.DeepSeek.RestoreResponseModelEnabled() || !valid.DeepSeek.MapWebSearchEnabled() || !valid.DeepSeek.EnableReadURLEnabled() {
		t.Fatal("deepseek boolean pointers must default to true")
	}
	if valid.DeepSeek.TargetModelOrDefault() != "deepseek-flash" {
		t.Fatalf("default target_model = %q", valid.DeepSeek.TargetModelOrDefault())
	}

	invalidCases := []struct {
		name string
		cfg  Config
	}{
		{
			name: "bad mode",
			cfg:  Config{UpstreamMode: "unknown", UpstreamBaseURL: "https://api.deepseek.com"},
		},
		{
			name: "missing base url",
			cfg:  Config{UpstreamMode: ModeDeepSeekResponses},
		},
		{
			name: "bad conflict strategy",
			cfg:  Config{UpstreamMode: ModeDeepSeekResponses, UpstreamBaseURL: "https://api.deepseek.com", DeepSeek: DeepSeek{ConflictStrategy: "invalid"}},
		},
		{
			name: "bad reasoning effort",
			cfg:  Config{UpstreamMode: ModeDeepSeekResponses, UpstreamBaseURL: "https://api.deepseek.com", DeepSeek: DeepSeek{DefaultReasoningEffort: "turbo"}},
		},
		{
			name: "bad ttl",
			cfg:  Config{UpstreamMode: ModeDeepSeekResponses, UpstreamBaseURL: "https://api.deepseek.com", DeepSeek: DeepSeek{SessionCache: SessionCache{TTL: "-5s"}}},
		},
		{
			name: "negative max_entries",
			cfg:  Config{UpstreamMode: ModeDeepSeekResponses, UpstreamBaseURL: "https://api.deepseek.com", DeepSeek: DeepSeek{SessionCache: SessionCache{MaxEntries: -1}}},
		},
		{
			name: "negative session memory limit",
			cfg:  Config{DeepSeek: DeepSeek{SessionCache: SessionCache{MaxMemoryBytes: -1}}},
		},
		{
			name: "negative session hot memory limit",
			cfg:  Config{DeepSeek: DeepSeek{SessionCache: SessionCache{MaxHotBytes: -1}}},
		},
		{
			name: "negative session disk limit",
			cfg:  Config{DeepSeek: DeepSeek{SessionCache: SessionCache{MaxDiskBytes: new(int64(-1))}}},
		},
		{
			name: "chat_completions missing upstream",
			cfg:  Config{UpstreamMode: ModeChatCompletions},
		},
		{
			name: "dual bad path prefix no slash",
			cfg:  Config{UpstreamMode: ModeDual, DeepSeek: DeepSeek{PathPrefix: "deepseek"}},
		},
		{
			name: "dual root path prefix",
			cfg:  Config{UpstreamMode: ModeDual, DeepSeek: DeepSeek{PathPrefix: "/"}},
		},
		{
			name: "dual reserved path prefix /v1",
			cfg:  Config{UpstreamMode: ModeDual, DeepSeek: DeepSeek{PathPrefix: "/v1"}},
		},
		{
			name: "dual traversal path prefix",
			cfg:  Config{UpstreamMode: ModeDual, DeepSeek: DeepSeek{PathPrefix: "/deepseek/../v1"}},
		},
		{
			name: "dual unsafe deepseek upstream",
			cfg:  Config{UpstreamMode: ModeDual, DeepSeek: DeepSeek{UpstreamBaseURL: "https://user:secret@api.deepseek.com"}},
		},
		{
			name: "dual bad deepseek proxy",
			cfg:  Config{UpstreamMode: ModeDual, DeepSeek: DeepSeek{UpstreamProxyURL: "ftp://user:secret@127.0.0.1:21"}},
		},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.ValidateServer()
			if err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
			if strings.Contains(err.Error(), "secret") {
				t.Fatalf("validation error leaked credentials: %v", err)
			}
		})
	}
}

func TestDualModeDefaultsAndDeepSeekProxy(t *testing.T) {
	// Default mode when omitted is dual, with /deepseek -> https://api.deepseek.com.
	cfg := Config{UpstreamBaseURL: "https://chat.example/v1"}
	if cfg.EffectiveUpstreamMode() != ModeDual {
		t.Fatalf("default mode = %q, want %q", cfg.EffectiveUpstreamMode(), ModeDual)
	}
	if cfg.EffectiveDeepSeekUpstreamBaseURL() != "https://api.deepseek.com" {
		t.Fatalf("dual deepseek upstream = %q, want https://api.deepseek.com", cfg.EffectiveDeepSeekUpstreamBaseURL())
	}
	prefix, err := cfg.DeepSeek.PathPrefixOrDefault()
	if err != nil || prefix != "/deepseek" {
		t.Fatalf("default prefix = %q, err = %v", prefix, err)
	}
	if err := cfg.ValidateServer(); err != nil {
		t.Fatalf("dual ValidateServer failed: %v", err)
	}

	// DeepSeek-only dual config (no top-level chat upstream) is also valid.
	dsOnly := Config{UpstreamMode: ModeDual}
	if err := dsOnly.ValidateServer(); err != nil {
		t.Fatalf("deepseek-only dual config failed: %v", err)
	}

	// Trailing slash in custom path_prefix is normalized cleanly.
	customPrefix, err := NormalizePathPrefix("/api/deepseek/")
	if err != nil || customPrefix != "/api/deepseek" {
		t.Fatalf("NormalizePathPrefix = %q, err = %v", customPrefix, err)
	}

	// DeepSeek proxy: empty inherits, "direct"/"none" bypasses, URL uses dedicated proxy.
	u, direct, err := (DeepSeek{}).ProxyConfig()
	if err != nil || u != nil || direct {
		t.Fatalf("empty proxy = (%v, %v, %v)", u, direct, err)
	}
	u, direct, err = (DeepSeek{UpstreamProxyURL: "direct"}).ProxyConfig()
	if err != nil || u != nil || !direct {
		t.Fatalf("direct proxy = (%v, %v, %v)", u, direct, err)
	}
	u, direct, err = (DeepSeek{UpstreamProxyURL: "socks5h://127.0.0.1:1080"}).ProxyConfig()
	if err != nil || u == nil || direct || u.Host != "127.0.0.1:1080" {
		t.Fatalf("socks5h proxy = (%v, %v, %v)", u, direct, err)
	}

	// Single-mode deepseek_responses keeps top-level upstream_base_url precedence over default.
	legacyDS := Config{
		UpstreamMode:    ModeDeepSeekResponses,
		UpstreamBaseURL: "https://mirror.deepseek.example",
		DeepSeek:        DeepSeek{UpstreamBaseURL: "https://api.deepseek.com"},
	}
	if legacyDS.EffectiveDeepSeekUpstreamBaseURL() != "https://mirror.deepseek.example" {
		t.Fatalf("legacy deepseek_responses upstream = %q", legacyDS.EffectiveDeepSeekUpstreamBaseURL())
	}
}

func TestMigrateBackfillsDeepSeekDualFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	// Simulate an existing PR#1 config that already has a deepseek object without path_prefix/upstream_base_url.
	body := `{
  "listen_addr": ":8080",
  "upstream_mode": "dual",
  "upstream_base_url": "https://chat.example/v1",
  "deepseek": {
    "target_model": "deepseek-v4-pro",
    "disable_dsml": true,
    "session_cache": {"ttl": "12h", "max_entries": 128, "max_disk_bytes": 0}
  }
}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	added, err := Migrate(path)
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	foundPrefix := false
	foundUpstream := false
	for _, k := range added {
		if k == "deepseek.path_prefix" {
			foundPrefix = true
		}
		if k == "deepseek.upstream_base_url" {
			foundUpstream = true
		}
	}
	if !foundPrefix || !foundUpstream {
		t.Fatalf("expected deepseek.path_prefix and deepseek.upstream_base_url in added=%v", added)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DeepSeek.TargetModel != "deepseek-v4-pro" {
		t.Fatalf("existing target_model was overwritten: %q", cfg.DeepSeek.TargetModel)
	}
	if !cfg.DeepSeek.DisableDSML {
		t.Fatal("migration must preserve deepseek.disable_dsml")
	}
	cache := cfg.DeepSeek.SessionCache
	if cache.TTL != "12h" || cache.MaxEntries != 128 || cache.MaxDiskBytesOrDefault() != 0 || cache.MaxMemoryBytes != 128<<20 || cache.DiskDir != "." {
		t.Fatalf("unexpected migrated cache settings: %+v", cache)
	}
	if cfg.DeepSeek.PathPrefix != "/deepseek" || cfg.DeepSeek.UpstreamBaseURL != "https://api.deepseek.com" {
		t.Fatalf("backfilled deepseek fields wrong: %+v", cfg.DeepSeek)
	}
}
