package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/lieyan/responses2chat/internal/config"
	"github.com/lieyan/responses2chat/internal/gateway"
	"github.com/lieyan/responses2chat/internal/toolbridge"
	"github.com/lieyan/responses2chat/internal/updater"
	"github.com/lieyan/responses2chat/internal/version"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "version", "-version", "--version":
			fmt.Printf("responses2chat %s (commit %s, built %s)\n", version.Version, version.Commit, version.BuildTime)
			return
		case "update":
			runUpdate(os.Args[2:])
			return
		}
	}

	configPath := flag.String("config", config.DefaultPath, "path to config.json")
	flag.Parse()

	added, err := config.Migrate(*configPath)
	switch {
	case os.IsNotExist(err):
		if writeErr := config.WriteTemplate(*configPath); writeErr != nil {
			log.Fatalf("config %s not found and writing the bundled template failed: %v", *configPath, writeErr)
		}
		log.Fatalf("first run: wrote config template to %s; set upstream_base_url (for /v1/*) or adjust deepseek settings (for /deepseek/*) and start again", *configPath)
	case err != nil:
		// Missing keys only matter cosmetically: Load falls back to the same
		// defaults, so a read-only config file must not block startup.
		log.Printf("warning: config %s: could not add missing settings: %v", *configPath, err)
	case len(added) > 0:
		log.Printf("config %s: added missing settings: %s", *configPath, strings.Join(added, ", "))
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	if err := cfg.ValidateServer(); err != nil {
		log.Fatalf("config %s: %v", *configPath, err)
	}
	if runtime.GOOS != "windows" {
		if info, statErr := os.Stat(*configPath); statErr == nil && info.Mode().Perm()&0o077 != 0 {
			log.Printf("warning: config %q permissions %04o allow access by other users; use 0600 if it contains proxy credentials", *configPath, info.Mode().Perm())
		}
	}

	handler, startupMsg, err := buildGatewayHandler(cfg, log.Default())
	if err != nil {
		log.Fatalf("config %s: %v", *configPath, err)
	}

	server := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       2 * time.Minute,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    64 << 10,
	}
	log.Print(startupMsg)
	serveErr := serve(server)
	if err := handler.Close(); err != nil {
		log.Printf("shutdown: close session cache: %v", err)
	}
	if serveErr != nil {
		log.Fatal(serveErr)
	}
}

func buildGatewayHandler(cfg config.Config, logger *log.Logger) (*gateway.Handler, string, error) {
	mode := cfg.EffectiveUpstreamMode()

	proxyFunc := http.ProxyFromEnvironment
	proxyURL, err := cfg.ProxyURL()
	if err != nil {
		return nil, "", err
	}
	if proxyURL != nil {
		proxyFunc = http.ProxyURL(proxyURL)
	}
	primaryClient := newUpstreamHTTPClient(proxyFunc)

	var chatUpstream string
	if mode == config.ModeChatCompletions || mode == config.ModeDual {
		chatUpstream = cfg.UpstreamChatCompletionsURL
		if chatUpstream == "" && cfg.UpstreamBaseURL != "" {
			chatUpstream = gateway.ChatCompletionsURL(cfg.UpstreamBaseURL)
		}
	}

	var dsCfg gateway.DeepSeekConfig
	var dsProxyDesc string
	if mode == config.ModeDual || mode == config.ModeDeepSeekResponses {
		prefix, err := cfg.DeepSeek.PathPrefixOrDefault()
		if err != nil {
			return nil, "", err
		}
		dsProxyURL, dsDirect, err := cfg.DeepSeek.ProxyConfig()
		if err != nil {
			return nil, "", err
		}
		var dsClient *http.Client
		switch {
		case dsDirect:
			dsClient = newUpstreamHTTPClient(nil)
			dsProxyDesc = "direct"
		case dsProxyURL != nil:
			dsClient = newUpstreamHTTPClient(http.ProxyURL(dsProxyURL))
			dsProxyDesc = config.URLForLog(dsProxyURL.String())
		}
		var sessStore *toolbridge.SessionStore
		if cache := cfg.DeepSeek.SessionCache; cache.EnabledOrDefault() {
			ttl, err := cache.TTLDuration()
			if err != nil {
				return nil, "", err
			}
			sessStore = toolbridge.NewSessionStoreWithOptions(toolbridge.SessionStoreOptions{
				TTL:            ttl,
				MaxEntries:     cache.MaxEntriesOrDefault(),
				MaxMemoryBytes: cache.MaxMemoryBytes,
				MaxHotBytes:    cache.MaxHotBytes,
				MaxDiskBytes:   cache.MaxDiskBytesOrDefault(),
				DiskDir:        cache.DiskDir,
				Logger:         logger,
			})
		}
		dsCfg = gateway.DeepSeekConfig{
			UpstreamURL:              gateway.DeepSeekRootURL(cfg.EffectiveDeepSeekUpstreamBaseURL()),
			PathPrefix:               prefix,
			HTTPClient:               dsClient,
			TargetModel:              cfg.DeepSeek.TargetModelOrDefault(),
			ModelMap:                 cfg.DeepSeek.ModelMap,
			RestoreResponseModel:     cfg.DeepSeek.RestoreResponseModelEnabled(),
			MapWebSearch:             cfg.DeepSeek.MapWebSearchEnabled(),
			EnableReadURL:            cfg.DeepSeek.EnableReadURLEnabled(),
			ConflictStrategy:         cfg.DeepSeek.ConflictStrategyOrDefault(),
			DisableDSML:              cfg.DeepSeek.DisableDSML,
			MirrorReasoningToSummary: cfg.DeepSeek.MirrorReasoningToSummary,
			DefaultReasoningEffort:   cfg.DeepSeek.DefaultReasoningEffort,
			SessionStore:             sessStore,
		}
	}

	handler, err := gateway.New(gateway.Config{
		UpstreamURL:            chatUpstream,
		UpstreamMode:           mode,
		MaxBodySize:            32 << 20,
		ReasoningPassthrough:   cfg.ReasoningPassthrough,
		RetryUnsupportedParams: cfg.RetryUnsupportedParamsEnabled(),
		BridgeTools:            cfg.BridgeTools,
		DeepSeek:               dsCfg,
		HTTPClient:             primaryClient,
		Logger:                 logger,
	})
	if err != nil {
		_ = dsCfg.SessionStore.Close()
		return nil, "", err
	}

	var parts []string
	parts = append(parts, fmt.Sprintf("responses2chat %s (%s) listening on %s", version.Version, version.Commit, cfg.ListenAddr))
	parts = append(parts, "mode="+mode)
	switch mode {
	case config.ModeDual:
		if chatUpstream != "" {
			parts = append(parts, "chat_upstream="+config.URLForLog(chatUpstream))
		} else {
			parts = append(parts, "chat_upstream=disabled")
		}
		parts = append(parts, "deepseek_prefix="+dsCfg.PathPrefix)
		parts = append(parts, "deepseek_upstream="+config.URLForLog(dsCfg.UpstreamURL))
	case config.ModeDeepSeekResponses:
		parts = append(parts, "deepseek_prefix="+dsCfg.PathPrefix)
		parts = append(parts, "deepseek_upstream="+config.URLForLog(dsCfg.UpstreamURL))
	default:
		parts = append(parts, "upstream="+config.URLForLog(chatUpstream))
	}
	if proxyURL != nil {
		parts = append(parts, "proxy="+config.URLForLog(proxyURL.String()))
	}
	if dsProxyDesc != "" {
		parts = append(parts, "deepseek_proxy="+dsProxyDesc)
	}
	if dsCfg.SessionStore != nil {
		usage := dsCfg.SessionStore.Usage()
		parts = append(parts, fmt.Sprintf("session_cache_memory_bytes=%d, session_cache_hot_bytes=%d, session_cache_disk_bytes=%d", usage.MaxMemoryBytes, usage.MaxHotBytes, usage.MaxDiskBytes))
	}
	return handler, strings.Join(parts, ", "), nil
}

func newUpstreamHTTPClient(proxyFunc func(*http.Request) (*url.URL, error)) *http.Client {
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	return &http.Client{
		Transport: &http.Transport{
			Proxy: proxyFunc,
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				conn, err := dialer.DialContext(ctx, network, address)
				if err != nil {
					return nil, err
				}
				return &writeDeadlineConn{Conn: conn, writeTimeout: time.Minute}, nil
			},
			ForceAttemptHTTP2:      true,
			MaxIdleConns:           100,
			MaxIdleConnsPerHost:    100,
			MaxConnsPerHost:        128,
			IdleConnTimeout:        90 * time.Second,
			TLSHandshakeTimeout:    10 * time.Second,
			ResponseHeaderTimeout:  5 * time.Minute,
			ExpectContinueTimeout:  1 * time.Second,
			MaxResponseHeaderBytes: 64 << 10,
		},
	}
}

func serve(server *http.Server) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() { errCh <- server.ListenAndServe() }()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		log.Printf("shutdown: draining active requests")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		_ = server.Close()
	}
	serveErr := <-errCh
	if shutdownErr != nil {
		return fmt.Errorf("graceful shutdown: %w", shutdownErr)
	}
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return serveErr
	}
	return nil
}

type writeDeadlineConn struct {
	net.Conn
	writeTimeout time.Duration
}

func (c *writeDeadlineConn) Write(p []byte) (int, error) {
	_ = c.Conn.SetWriteDeadline(time.Now().Add(c.writeTimeout))
	defer c.Conn.SetWriteDeadline(time.Time{})
	return c.Conn.Write(p)
}

// runUpdate implements `responses2chat update`: a synchronous self-update
// that checks the signed GitHub release, downloads, verifies, and replaces
// the current binary in place. Defaults come from the update section of
// config.json when present; command-line flags override the file.
func runUpdate(args []string) {
	fs := flag.NewFlagSet("update", flag.ExitOnError)
	configPath := fs.String("config", config.DefaultPath, "path to config.json")
	channel := fs.String("channel", "", "release channel: stable or dev")
	source := fs.String("source", "", "download source: github or proxy")
	proxyURL := fs.String("proxy-url", "", "proxy mirror base URL (source=proxy)")
	repo := fs.String("repo", "", "GitHub repo owner/name")
	checkOnly := fs.Bool("check", false, "only check for a new version, do not install")
	_ = fs.Parse(args)

	// A missing config file is fine for update: built-in defaults apply.
	fileCfg, err := config.Load(*configPath)
	if err != nil && !os.IsNotExist(err) {
		log.Fatal(err)
	}

	upd := fileCfg.Update
	if *channel != "" {
		upd.Channel = *channel
	}
	if *source != "" {
		upd.Source = *source
	}
	if *proxyURL != "" {
		upd.ProxyBaseURL = *proxyURL
	}
	if *repo != "" {
		upd.Repo = *repo
	}

	dataDir, err := os.UserCacheDir()
	if err != nil {
		dataDir = os.TempDir()
	}
	dataDir = filepath.Join(dataDir, "responses2chat")

	cfg := updater.Config{
		Enabled:      true,
		Channel:      upd.Channel,
		Source:       upd.Source,
		ProxyBaseURL: upd.ProxyBaseURL,
		Repo:         upd.Repo,
	}
	if err := updater.ValidateConfig(cfg); err != nil {
		log.Fatalf("update config: %v", err)
	}
	u := updater.New(
		func() updater.Config { return cfg },
		func() string { return dataDir },
		log.Default(),
		updater.RestartHooks{},
	)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *checkOnly {
		result, err := u.CheckOnly(ctx)
		if err != nil {
			log.Fatalf("update check failed: %v", err)
		}
		if result.HasUpdate {
			fmt.Printf("update available: %s (current %s, channel %s)\n", result.LatestVersion, result.CurrentVersion, result.Channel)
		} else {
			fmt.Printf("up to date: %s (channel %s)\n", result.CurrentVersion, result.Channel)
		}
		return
	}
	if err := u.RunOnce(ctx); err != nil {
		log.Fatalf("update failed: %v", err)
	}
}
