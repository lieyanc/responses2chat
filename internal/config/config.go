// Package config loads the single config.json file that carries every
// runtime setting. Environment variables are deliberately not consulted:
// the config file is the only source of configuration.
package config

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tidwall/gjson"
	"github.com/tidwall/pretty"
	"github.com/tidwall/sjson"
)

// Template is the pristine config.json bundled into the binary; it is
// extracted on first startup so operators edit a real file instead of
// copying one from documentation.
//
//go:embed config.template.json
var Template []byte

// DefaultPath is where config.json is looked up when -config is not given,
// relative to the working directory.
const DefaultPath = "config.json"

const (
	ModeDual              = "dual"
	ModeChatCompletions   = "chat_completions"
	ModeDeepSeekResponses = "deepseek_responses"

	ConflictStrategyAuto       = "auto"
	ConflictStrategyAlwaysWrap = "always_wrap"
	ConflictStrategyNeverWrap  = "never_wrap"

	defaultDeepSeekPathPrefix      = "/deepseek"
	defaultDeepSeekUpstreamBaseURL = "https://api.deepseek.com"
	defaultDeepSeekTargetModel     = "deepseek-flash"
	defaultSessionCacheTTL         = 2 * time.Hour
	defaultSessionMaxEntries       = 4096
	defaultSessionMaxDiskBytes     = 1 << 30
)

const maxConfigSize = 1 << 20

// Update carries the settings consumed by `responses2chat update`. Empty
// fields fall back to the updater's built-in defaults.
type Update struct {
	Channel      string `json:"channel"`
	Source       string `json:"source"`
	ProxyBaseURL string `json:"proxy_base_url"`
	Repo         string `json:"repo"`
}

// SessionCache shares the memory and disk budgets between response snapshots
// and reasoning items. An explicit zero disk budget disables spilling.
type SessionCache struct {
	Enabled        *bool  `json:"enabled"`
	TTL            string `json:"ttl"`
	MaxEntries     int    `json:"max_entries"`
	MaxMemoryBytes int64  `json:"max_memory_bytes"`
	MaxHotBytes    int64  `json:"max_hot_bytes"`
	MaxDiskBytes   *int64 `json:"max_disk_bytes"`
	DiskDir        string `json:"disk_dir"`
}

func (s SessionCache) EnabledOrDefault() bool {
	return s.Enabled == nil || *s.Enabled
}

func (s SessionCache) TTLDuration() (time.Duration, error) {
	raw := strings.TrimSpace(s.TTL)
	if raw == "" {
		return defaultSessionCacheTTL, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("invalid deepseek.session_cache.ttl %q: must be a positive duration", raw)
	}
	return d, nil
}

func (s SessionCache) MaxEntriesOrDefault() int {
	if s.MaxEntries <= 0 {
		return defaultSessionMaxEntries
	}
	return s.MaxEntries
}

func (s SessionCache) MaxDiskBytesOrDefault() int64 {
	if s.MaxDiskBytes == nil {
		return defaultSessionMaxDiskBytes
	}
	return *s.MaxDiskBytes
}

// DeepSeek carries settings used for the DeepSeek native enhanced mode
// (mounted at deepseek.path_prefix in "dual" mode, or at root in "deepseek_responses" mode).
type DeepSeek struct {
	PathPrefix               string            `json:"path_prefix"`
	UpstreamBaseURL          string            `json:"upstream_base_url"`
	UpstreamProxyURL         string            `json:"upstream_proxy_url"`
	TargetModel              string            `json:"target_model"`
	ModelMap                 map[string]string `json:"model_map"`
	RestoreResponseModel     *bool             `json:"restore_response_model"`
	MapWebSearch             *bool             `json:"map_web_search"`
	EnableReadURL            *bool             `json:"enable_read_url"`
	ConflictStrategy         string            `json:"conflict_strategy"`
	DisableDSML              bool              `json:"disable_dsml"`
	MirrorReasoningToSummary bool              `json:"mirror_reasoning_to_summary"`
	DefaultReasoningEffort   string            `json:"default_reasoning_effort"`
	SessionCache             SessionCache      `json:"session_cache"`
}

func (d DeepSeek) PathPrefixOrDefault() (string, error) {
	return NormalizePathPrefix(d.PathPrefix)
}

func (d DeepSeek) UpstreamBaseURLOrDefault() string {
	if u := strings.TrimSpace(d.UpstreamBaseURL); u != "" {
		return u
	}
	return defaultDeepSeekUpstreamBaseURL
}

// ProxyConfig parses deepseek.upstream_proxy_url:
//   - empty: inherit top-level upstream_proxy_url / environment proxy
//   - "direct" or "none": force direct connection (bypass top-level proxy and env)
//   - http/https/socks5/socks5h URL: use a dedicated proxy for DeepSeek upstream
func (d DeepSeek) ProxyConfig() (proxyURL *url.URL, direct bool, err error) {
	raw := strings.TrimSpace(d.UpstreamProxyURL)
	if raw == "" {
		return nil, false, nil
	}
	switch strings.ToLower(raw) {
	case "direct", "none":
		return nil, true, nil
	}
	u, err := parseProxyURL("deepseek.upstream_proxy_url", raw)
	return u, false, err
}

// NormalizePathPrefix validates and normalizes a sub-route prefix (default "/deepseek").
func NormalizePathPrefix(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return defaultDeepSeekPathPrefix, nil
	}
	if !strings.HasPrefix(trimmed, "/") {
		return "", fmt.Errorf("invalid deepseek.path_prefix %q: must start with /", raw)
	}
	trimmed = strings.TrimRight(trimmed, "/")
	if trimmed == "" {
		return "", fmt.Errorf("invalid deepseek.path_prefix %q: cannot be root /", raw)
	}
	if strings.ContainsAny(trimmed, "?#%\\ \t\r\n") || strings.Contains(trimmed, "//") {
		return "", fmt.Errorf("invalid deepseek.path_prefix %q: contains forbidden characters or empty segments", raw)
	}
	for _, seg := range strings.Split(trimmed[1:], "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("invalid deepseek.path_prefix %q: contains invalid path segment %q", raw, seg)
		}
	}
	firstSeg := "/" + strings.SplitN(trimmed[1:], "/", 2)[0]
	switch firstSeg {
	case "/v1", "/healthz", "/responses", "/chat", "/messages", "/anthropic", "/models":
		return "", fmt.Errorf("invalid deepseek.path_prefix %q: conflicts with reserved route prefix %q", raw, firstSeg)
	}
	return trimmed, nil
}

func (d DeepSeek) TargetModelOrDefault() string {
	if m := strings.TrimSpace(d.TargetModel); m != "" {
		return m
	}
	return defaultDeepSeekTargetModel
}

func (d DeepSeek) RestoreResponseModelEnabled() bool {
	return d.RestoreResponseModel == nil || *d.RestoreResponseModel
}

func (d DeepSeek) MapWebSearchEnabled() bool {
	return d.MapWebSearch == nil || *d.MapWebSearch
}

func (d DeepSeek) EnableReadURLEnabled() bool {
	return d.EnableReadURL == nil || *d.EnableReadURL
}

func (d DeepSeek) ConflictStrategyOrDefault() string {
	s := strings.ToLower(strings.TrimSpace(d.ConflictStrategy))
	if s == "" {
		return ConflictStrategyAuto
	}
	return s
}

type Config struct {
	ListenAddr                 string `json:"listen_addr"`
	UpstreamMode               string `json:"upstream_mode"`
	UpstreamBaseURL            string `json:"upstream_base_url"`
	UpstreamChatCompletionsURL string `json:"upstream_chat_completions_url"`
	// UpstreamProxyURL routes upstream requests through the given proxy
	// (http, https, socks5 or socks5h). Empty falls back to the standard
	// proxy environment variables (HTTP_PROXY/HTTPS_PROXY/NO_PROXY).
	UpstreamProxyURL     string `json:"upstream_proxy_url"`
	ReasoningPassthrough bool   `json:"reasoning_passthrough"`
	// RetryUnsupportedParams retries a request once, with the offending
	// fields removed, when the upstream rejects it with a 400 error naming
	// unsupported parameters (e.g. "Unsupported parameter(s): `prompt_cache_key`").
	// A pointer so that a missing key defaults to enabled.
	RetryUnsupportedParams *bool `json:"retry_unsupported_params"`
	// BridgeTools enables bidirectional tool bridging (custom/apply_patch,
	// namespace, local_shell, shell) in chat_completions mode.
	// In deepseek_responses mode, full tool preservation/bridging is always active.
	BridgeTools bool     `json:"bridge_tools"`
	DeepSeek    DeepSeek `json:"deepseek"`
	Update      Update   `json:"update"`
}

// EffectiveUpstreamMode returns the normalized upstream_mode, defaulting to
// "dual" (single-process chat_completions at root + deepseek_responses at /deepseek)
// when absent.
func (c Config) EffectiveUpstreamMode() string {
	mode := strings.ToLower(strings.TrimSpace(c.UpstreamMode))
	if mode == "" {
		return ModeDual
	}
	return mode
}

// EffectiveDeepSeekUpstreamBaseURL resolves the DeepSeek upstream base URL for
// the active mode:
//   - In "dual" mode, always uses deepseek.upstream_base_url (default https://api.deepseek.com)
//     so top-level upstream_base_url stays dedicated to Chat Completions.
//   - In "deepseek_responses" mode, prefers top-level upstream_base_url when set
//     for compatibility with single-mode configs, falling back to deepseek.upstream_base_url.
func (c Config) EffectiveDeepSeekUpstreamBaseURL() string {
	if c.EffectiveUpstreamMode() == ModeDeepSeekResponses {
		if u := strings.TrimSpace(c.UpstreamBaseURL); u != "" {
			return u
		}
	}
	return c.DeepSeek.UpstreamBaseURLOrDefault()
}

// RetryUnsupportedParamsEnabled reports the retry_unsupported_params
// setting, defaulting to true when the key is absent.
func (c Config) RetryUnsupportedParamsEnabled() bool {
	return c.RetryUnsupportedParams == nil || *c.RetryUnsupportedParams
}

// Load parses the file at path and applies defaults. Serving traffic
// additionally requires ValidateServer; `update` runs without an upstream.
func Load(path string) (Config, error) {
	data, err := readConfigFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse %s: %w", path, err)
	}
	cfg.ListenAddr = strings.TrimSpace(cfg.ListenAddr)
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = ":8080"
	}
	cfg.UpstreamMode = strings.ToLower(strings.TrimSpace(cfg.UpstreamMode))
	if cfg.UpstreamMode == "" {
		cfg.UpstreamMode = ModeDual
	}
	cfg.UpstreamBaseURL = strings.TrimSpace(cfg.UpstreamBaseURL)
	cfg.UpstreamChatCompletionsURL = strings.TrimSpace(cfg.UpstreamChatCompletionsURL)
	cfg.UpstreamProxyURL = strings.TrimSpace(cfg.UpstreamProxyURL)
	cfg.DeepSeek.PathPrefix = strings.TrimSpace(cfg.DeepSeek.PathPrefix)
	cfg.DeepSeek.UpstreamBaseURL = strings.TrimSpace(cfg.DeepSeek.UpstreamBaseURL)
	cfg.DeepSeek.UpstreamProxyURL = strings.TrimSpace(cfg.DeepSeek.UpstreamProxyURL)
	cfg.DeepSeek.TargetModel = strings.TrimSpace(cfg.DeepSeek.TargetModel)
	cfg.DeepSeek.ConflictStrategy = strings.ToLower(strings.TrimSpace(cfg.DeepSeek.ConflictStrategy))
	cfg.DeepSeek.DefaultReasoningEffort = strings.ToLower(strings.TrimSpace(cfg.DeepSeek.DefaultReasoningEffort))
	cfg.DeepSeek.SessionCache.TTL = strings.TrimSpace(cfg.DeepSeek.SessionCache.TTL)
	cfg.DeepSeek.SessionCache.DiskDir = strings.TrimSpace(cfg.DeepSeek.SessionCache.DiskDir)
	return cfg, nil
}

// ProxyURL parses upstream_proxy_url, returning nil when it is unset.
func (c Config) ProxyURL() (*url.URL, error) {
	if c.UpstreamProxyURL == "" {
		return nil, nil
	}
	return parseProxyURL("upstream_proxy_url", c.UpstreamProxyURL)
}

func parseProxyURL(fieldName, raw string) (*url.URL, error) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || (parsed.Path != "" && parsed.Path != "/") {
		return nil, fmt.Errorf("invalid %s %q", fieldName, URLForLog(raw))
	}
	switch parsed.Scheme {
	case "http", "https", "socks5", "socks5h":
		return parsed, nil
	default:
		return nil, fmt.Errorf("%s %q: scheme must be http, https, socks5 or socks5h", fieldName, URLForLog(raw))
	}
}

// ValidateServer checks the fields required to run the gateway.
func (c Config) ValidateServer() error {
	if _, err := c.ProxyURL(); err != nil {
		return err
	}
	switch c.EffectiveUpstreamMode() {
	case ModeDual:
		if c.UpstreamChatCompletionsURL != "" {
			if err := validateUpstreamURL("upstream_chat_completions_url", c.UpstreamChatCompletionsURL, true); err != nil {
				return err
			}
		} else if c.UpstreamBaseURL != "" {
			if err := validateUpstreamURL("upstream_base_url", c.UpstreamBaseURL, false); err != nil {
				return err
			}
		}
		if _, err := c.DeepSeek.PathPrefixOrDefault(); err != nil {
			return err
		}
		if err := validateUpstreamURL("deepseek.upstream_base_url", c.DeepSeek.UpstreamBaseURLOrDefault(), false); err != nil {
			return err
		}
		if _, _, err := c.DeepSeek.ProxyConfig(); err != nil {
			return err
		}
		if err := validateDeepSeekOptions(c.DeepSeek); err != nil {
			return err
		}
	case ModeChatCompletions:
		if c.UpstreamBaseURL == "" && c.UpstreamChatCompletionsURL == "" {
			return fmt.Errorf("upstream_base_url or upstream_chat_completions_url is required")
		}
		if c.UpstreamChatCompletionsURL != "" {
			if err := validateUpstreamURL("upstream_chat_completions_url", c.UpstreamChatCompletionsURL, true); err != nil {
				return err
			}
		} else if err := validateUpstreamURL("upstream_base_url", c.UpstreamBaseURL, false); err != nil {
			return err
		}
	case ModeDeepSeekResponses:
		if c.UpstreamBaseURL == "" && strings.TrimSpace(c.DeepSeek.UpstreamBaseURL) == "" {
			return fmt.Errorf("upstream_base_url or deepseek.upstream_base_url is required when upstream_mode is %q", ModeDeepSeekResponses)
		}
		if c.UpstreamBaseURL != "" {
			if err := validateUpstreamURL("upstream_base_url", c.UpstreamBaseURL, false); err != nil {
				return err
			}
		} else if err := validateUpstreamURL("deepseek.upstream_base_url", c.DeepSeek.UpstreamBaseURL, false); err != nil {
			return err
		}
		if _, err := c.DeepSeek.PathPrefixOrDefault(); err != nil {
			return err
		}
		if _, _, err := c.DeepSeek.ProxyConfig(); err != nil {
			return err
		}
		if err := validateDeepSeekOptions(c.DeepSeek); err != nil {
			return err
		}
	default:
		return fmt.Errorf("invalid upstream_mode %q: must be %q, %q or %q", c.UpstreamMode, ModeDual, ModeChatCompletions, ModeDeepSeekResponses)
	}
	return nil
}

func validateDeepSeekOptions(ds DeepSeek) error {
	switch ds.ConflictStrategyOrDefault() {
	case ConflictStrategyAuto, ConflictStrategyAlwaysWrap, ConflictStrategyNeverWrap:
	default:
		return fmt.Errorf("invalid deepseek.conflict_strategy %q: must be auto, always_wrap or never_wrap", ds.ConflictStrategy)
	}
	if eff := ds.DefaultReasoningEffort; eff != "" {
		switch eff {
		case "none", "minimal", "low", "medium", "high", "xhigh", "ultra", "max":
		default:
			return fmt.Errorf("invalid deepseek.default_reasoning_effort %q", eff)
		}
	}
	if _, err := ds.SessionCache.TTLDuration(); err != nil {
		return err
	}
	if ds.SessionCache.MaxEntries < 0 {
		return fmt.Errorf("invalid deepseek.session_cache.max_entries %d: must be >= 0", ds.SessionCache.MaxEntries)
	}
	if ds.SessionCache.MaxMemoryBytes < 0 {
		return fmt.Errorf("invalid deepseek.session_cache.max_memory_bytes: must be >= 0")
	}
	if ds.SessionCache.MaxHotBytes < 0 {
		return fmt.Errorf("invalid deepseek.session_cache.max_hot_bytes: must be >= 0")
	}
	if ds.SessionCache.MaxDiskBytesOrDefault() < 0 {
		return fmt.Errorf("invalid deepseek.session_cache.max_disk_bytes: must be >= 0")
	}
	return nil
}

func validateUpstreamURL(name, raw string, allowQuery bool) error {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return fmt.Errorf("invalid %s %q: URL must use http or https", name, URLForLog(raw))
	}
	if parsed.User != nil || parsed.Fragment != "" || parsed.ForceQuery || (!allowQuery && parsed.RawQuery != "") {
		return fmt.Errorf("invalid %s %q: user info, fragments and base URL query strings are not supported", name, URLForLog(raw))
	}
	return nil
}

// URLForLog removes credentials and query parameters before a configured URL
// is included in errors or logs.
func URLForLog(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		return "<invalid>"
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	return parsed.String()
}

// WriteTemplate writes the embedded template to path, refusing to touch an
// existing file.
func WriteTemplate(path string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(Template); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return err
	}
	return nil
}

// Migrate appends settings that exist in the bundled template but are
// missing from the file at path, so configs written by older versions pick
// up newly introduced keys. Existing values (including unknown keys) and
// key order are preserved; the file is rewritten only when something was
// missing. It returns the JSON paths that were added.
func Migrate(path string) ([]string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("migrate %s: config must be a regular file", path)
	}
	data, err := readConfigFile(path)
	if err != nil {
		return nil, err
	}
	if !json.Valid(data) {
		return nil, fmt.Errorf("parse %s: invalid JSON", path)
	}
	var added []string
	merged := addMissing(data, gjson.ParseBytes(Template), "", &added)
	if len(added) == 0 {
		return nil, nil
	}
	merged = pretty.PrettyOptions(merged, &pretty.Options{Indent: "  "})
	if err := atomicWriteFile(path, merged, info.Mode().Perm()); err != nil {
		return nil, err
	}
	return added, nil
}

func readConfigFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("config %s must be a regular file", path)
	}
	if info.Size() > maxConfigSize {
		return nil, fmt.Errorf("config %s exceeds %d-byte limit", path, maxConfigSize)
	}
	data, err := io.ReadAll(io.LimitReader(f, maxConfigSize+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxConfigSize {
		return nil, fmt.Errorf("config %s exceeds %d-byte limit", path, maxConfigSize)
	}
	return data, nil
}

func atomicWriteFile(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)

	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	if dirHandle, err := os.Open(dir); err == nil {
		_ = dirHandle.Sync()
		_ = dirHandle.Close()
	}
	return nil
}

// addMissing walks the template object and appends every key absent from
// dst, recursing into objects present on both sides.
func addMissing(dst []byte, tmpl gjson.Result, prefix string, added *[]string) []byte {
	tmpl.ForEach(func(key, value gjson.Result) bool {
		path := key.String()
		if prefix != "" {
			path = prefix + "." + path
		}
		existing := gjson.GetBytes(dst, path)
		switch {
		case !existing.Exists():
			if withKey, err := sjson.SetRawBytes(dst, path, []byte(value.Raw)); err == nil {
				dst = withKey
				*added = append(*added, path)
			}
		case value.IsObject() && existing.IsObject():
			dst = addMissing(dst, value, path, added)
		}
		return true
	})
	return dst
}
