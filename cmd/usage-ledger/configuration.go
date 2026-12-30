package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/netip"
	"net/url"
	"time"

	"github.com/switchyard-hq/usage-ledger/internal/platform"
)

const (
	// envProfile picks the config file (configuration-<profile>.yaml).
	envProfile = "PROFILE"
	// defaultProfile is used when PROFILE is unset.
	defaultProfile = "local"
	// configPathFormat locates a profile's config file from the working directory.
	configPathFormat = "resources/config/configuration-%s.yaml"
	// defaultDrainTimeout is how long in-flight requests get on shutdown.
	defaultDrainTimeout = 10 * time.Second
	// maxPort is the highest TCP port.
	maxPort = 65535
	// defaultIdleTimeout closes keep-alive connections left idle this long.
	defaultIdleTimeout = 120 * time.Second
	// defaultReadHeaderTimeout bounds slow clients when the config sets none.
	defaultReadHeaderTimeout = 5 * time.Second
	// defaultMaxConns sizes the database pool when the config does not.
	defaultMaxConns = 10
)

var (
	errInvalidCIDR      = errors.New("is not a CIDR, like 10.0.0.0/8")
	errInvalidPort      = errors.New("server.port must be between 1 and 65535")
	errInvalidDebugPort = errors.New("server.debug_port must be 0 (off) or a port other than server.port")
	errInvalidURL       = errors.New("must be an absolute http or https URL")
	errMissingName      = errors.New("service.name is required")
	errInvalidLevel     = errors.New("log.level must be debug, info, warn or error")
	errUnexpectedArgs   = errors.New("unexpected arguments")
	errNegativeSetting  = errors.New("must not be negative")
	errRequired         = errors.New("is required")
	errPoolSize         = errors.New("database.min_conns must not exceed database.max_conns")
)

// configuration is configuration-<profile>.yaml: every setting of the usage
// ledger, one block per concern. Field names mirror the YAML keys.
type configuration struct {
	source      string                   // the file loaded, logged at startup; not read from YAML
	Service     serviceConfiguration     `yaml:"service"`
	Log         logConfiguration         `yaml:"log"`
	Telemetry   telemetryConfiguration   `yaml:"telemetry"`
	Server      serverConfiguration      `yaml:"server"`
	AdminAPI    adminAPIConfiguration    `yaml:"admin_api"`
	InternalAPI internalAPIConfiguration `yaml:"internal_api"`
	TeamManager teamManagerConfiguration `yaml:"team_manager"`
	Database    databaseConfiguration    `yaml:"database"`
	Kafka       kafkaConfiguration       `yaml:"kafka"`
	Retention   retentionConfiguration   `yaml:"retention"`
}

// serviceConfiguration names the service in logs, metrics and traces.
type serviceConfiguration struct {
	Name string `yaml:"name"`
}

// logConfiguration is the logging block.
type logConfiguration struct {
	Level string `yaml:"level"` // debug, info, warn or error; empty means info
}

// telemetryConfiguration is where traces and logs are sent, over OTLP/HTTP.
// An empty URL turns that signal off; metrics are scraped from /metrics.
type telemetryConfiguration struct {
	TracesURL string `yaml:"traces_url"` // e.g. http://tempo:4318/v1/traces
	LogsURL   string `yaml:"logs_url"`   // e.g. http://loki:3100/otlp/v1/logs
}

// serverConfiguration is the HTTP server block.
type serverConfiguration struct {
	Port int `yaml:"port"` // TCP port, on every interface
	// DebugPort serves pprof, reachable only inside the network (never
	// published); zero turns it off.
	DebugPort         int           `yaml:"debug_port"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"` // zero uses defaultReadHeaderTimeout
	IdleTimeout       time.Duration `yaml:"idle_timeout"`        // zero uses defaultIdleTimeout
	ShutdownDelay     time.Duration `yaml:"shutdown_delay"`      // not ready, still serving, before the drain
	DrainTimeout      time.Duration `yaml:"drain_timeout"`       // zero uses defaultDrainTimeout
	// TrustedProxies are the CIDRs of proxies in front of the service (the
	// nginx edge); from them, X-Real-IP names the client. Empty: none.
	TrustedProxies []string `yaml:"trusted_proxies"`
}

// adminAPIConfiguration guards the spend reports.
type adminAPIConfiguration struct {
	// AdminTokenEnv names the env var holding the admin token (32+ characters).
	AdminTokenEnv string `yaml:"admin_token_env"`
	// MaxFailures is the bad admin tokens a client IP may send per minute
	// before it is locked out; zero uses 5.
	MaxFailures int `yaml:"max_failures"`
}

// internalAPIConfiguration guards the API other Switchyard services call.
type internalAPIConfiguration struct {
	// ServiceTokenEnv names the env var holding the service token the
	// services share (32+ characters).
	ServiceTokenEnv string `yaml:"service_token_env"`
}

// teamManagerConfiguration is where console sessions are checked, with the
// service token.
type teamManagerConfiguration struct {
	URL string `yaml:"url"` // e.g. http://team-manager:8080
}

// databaseConfiguration is the PostgreSQL pool. The DSN, which holds the
// password, comes from the env var dsn_env names.
type databaseConfiguration struct {
	DSNEnv   string `yaml:"dsn_env"`
	MaxConns int32  `yaml:"max_conns"` // zero uses defaultMaxConns
	MinConns int32  `yaml:"min_conns"` // connections kept open when idle
	Migrate  bool   `yaml:"migrate"`   // apply new migrations at startup
}

// kafkaConfiguration is where usage events are read from.
type kafkaConfiguration struct {
	Brokers []string `yaml:"brokers"`
}

// retentionConfiguration is how long the ledger keeps raw usage events; the
// daily totals are kept for good.
type retentionConfiguration struct {
	Keep      time.Duration `yaml:"keep"`       // zero uses 90 days (2160h)
	Every     time.Duration `yaml:"every"`      // how often old events are deleted; zero uses 24h
	BatchSize int           `yaml:"batch_size"` // events deleted per statement; zero uses 5000
}

// loadConfiguration reads the file named by -config, or the PROFILE's file.
func loadConfiguration(args []string, getenv func(string) string) (configuration, error) {
	profile := getenv(envProfile)
	if profile == "" {
		profile = defaultProfile
	}
	flags := flag.NewFlagSet(binaryName, flag.ContinueOnError)
	path := flags.String("config", fmt.Sprintf(configPathFormat, profile), "path to the YAML config")
	if err := flags.Parse(args); err != nil {
		return configuration{}, fmt.Errorf("parse flags: %w", err)
	}
	if flags.NArg() > 0 {
		return configuration{}, fmt.Errorf("%w: %v", errUnexpectedArgs, flags.Args())
	}
	loaded := configuration{source: *path}
	if err := platform.LoadYAML(*path, &loaded); err != nil {
		return configuration{}, err
	}
	loaded = loaded.withDefaults()
	if err := loaded.validate(); err != nil {
		return configuration{}, fmt.Errorf("invalid config %s: %w", *path, err)
	}
	return loaded, nil
}

// withDefaults returns c with the settings the file left at zero filled in.
func (c configuration) withDefaults() configuration {
	if c.Server.DrainTimeout == 0 {
		c.Server.DrainTimeout = defaultDrainTimeout
	}
	if c.Server.IdleTimeout == 0 {
		c.Server.IdleTimeout = defaultIdleTimeout
	}
	if c.Server.ReadHeaderTimeout == 0 {
		c.Server.ReadHeaderTimeout = defaultReadHeaderTimeout
	}
	if c.Database.MaxConns == 0 {
		c.Database.MaxConns = defaultMaxConns
	}
	return c
}

// validate reports every invalid setting.
func (c configuration) validate() error {
	var errs []error
	if c.Service.Name == "" {
		errs = append(errs, errMissingName)
	}
	if !validLevel(c.Log.Level) {
		errs = append(errs, errInvalidLevel)
	}
	errs = append(errs, c.Server.validate()...)
	errs = append(errs, c.Telemetry.validate()...)
	errs = append(errs, c.Retention.validate()...)
	if err := checkURL("team_manager.url", c.TeamManager.URL); err != nil {
		errs = append(errs, err)
	}
	if c.Database.MinConns > c.Database.MaxConns {
		errs = append(errs, errPoolSize)
	}
	required := []struct {
		key string
		set bool
	}{
		{"admin_api.admin_token_env", c.AdminAPI.AdminTokenEnv != ""},
		{"internal_api.service_token_env", c.InternalAPI.ServiceTokenEnv != ""},
		{"database.dsn_env", c.Database.DSNEnv != ""},
		{"kafka.brokers", len(c.Kafka.Brokers) > 0},
	}
	for _, setting := range required {
		if !setting.set {
			errs = append(errs, fmt.Errorf("%s %w", setting.key, errRequired))
		}
	}
	return errors.Join(errs...)
}

// endpoints is the telemetry block as the platform takes it.
func (t telemetryConfiguration) endpoints() platform.TelemetryEndpoints {
	return platform.TelemetryEndpoints{Traces: t.TracesURL, Logs: t.LogsURL}
}

// validate checks each URL set is absolute http(s).
func (t telemetryConfiguration) validate() []error {
	var errs []error
	for _, setting := range []struct{ key, value string }{
		{"telemetry.traces_url", t.TracesURL}, {"telemetry.logs_url", t.LogsURL},
	} {
		if setting.value == "" {
			continue
		}
		if err := checkURL(setting.key, setting.value); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

// validate reports every negative setting in the retention block.
func (r retentionConfiguration) validate() []error {
	var errs []error
	for name, negative := range map[string]bool{
		"keep": r.Keep < 0, "every": r.Every < 0, "batch_size": r.BatchSize < 0,
	} {
		if negative {
			errs = append(errs, fmt.Errorf("retention.%s %w", name, errNegativeSetting))
		}
	}
	return errs
}

// trustedProxies parses TrustedProxies; validate has checked them.
func (s serverConfiguration) trustedProxies() []netip.Prefix {
	prefixes := make([]netip.Prefix, 0, len(s.TrustedProxies))
	for _, cidr := range s.TrustedProxies {
		if prefix, err := netip.ParsePrefix(cidr); err == nil {
			prefixes = append(prefixes, prefix.Masked())
		}
	}
	return prefixes
}

// validate reports every invalid setting in the server block.
func (s serverConfiguration) validate() []error {
	var errs []error
	if s.Port < 1 || s.Port > maxPort {
		errs = append(errs, errInvalidPort)
	}
	if s.DebugPort < 0 || s.DebugPort > maxPort || s.DebugPort == s.Port {
		errs = append(errs, errInvalidDebugPort)
	}
	for key, value := range map[string]time.Duration{
		"drain_timeout": s.DrainTimeout, "idle_timeout": s.IdleTimeout,
		"shutdown_delay": s.ShutdownDelay, "read_header_timeout": s.ReadHeaderTimeout,
	} {
		if value < 0 {
			errs = append(errs, fmt.Errorf("server.%s %w", key, errNegativeSetting))
		}
	}
	for _, cidr := range s.TrustedProxies {
		if _, err := netip.ParsePrefix(cidr); err != nil {
			errs = append(errs, fmt.Errorf("server.trusted_proxies %q: %w", cidr, errInvalidCIDR))
		}
	}
	return errs
}

// validLevel reports whether level is a log level slog knows, or empty.
func validLevel(level string) bool {
	if level == "" {
		return true
	}
	var parsed slog.Level
	return parsed.UnmarshalText([]byte(level)) == nil
}

// checkURL reports a value that is not an absolute http(s) URL.
func checkURL(key, value string) error {
	parsed, err := url.Parse(value)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return fmt.Errorf("%s %q: %w", key, value, errInvalidURL)
	}
	return nil
}
