package main

import (
	"errors"
	"fmt"
	"time"

	"github.com/hammadallauddin/go-service-kit/config"
)

const (
	// defaultMaxConns sizes the database pool when the config does not.
	defaultMaxConns = 10
)

var (
	errNegativeSetting = errors.New("must not be negative")
	errRequired        = errors.New("is required")
	errPoolSize        = errors.New("database.min_conns must not exceed database.max_conns")
)

// configuration is configuration-<profile>.yaml: every setting of the usage
// ledger, one block per concern. Field names mirror the YAML keys.
type configuration struct {
	config.CommonSettings `yaml:",inline"`

	source string // the file loaded, logged at startup; not read from YAML

	AdminAPI    adminAPIConfiguration    `yaml:"admin_api"`
	InternalAPI internalAPIConfiguration `yaml:"internal_api"`
	TeamManager teamManagerConfiguration `yaml:"team_manager"`
	Database    databaseConfiguration    `yaml:"database"`
	Kafka       kafkaConfiguration       `yaml:"kafka"`
	Retention   retentionConfiguration   `yaml:"retention"`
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
	var loaded configuration
	path, err := config.Load(binaryName, args, getenv, &loaded)
	if err != nil {
		return configuration{}, err
	}
	loaded.source = path
	loaded = loaded.withDefaults()
	if err := loaded.validate(); err != nil {
		return configuration{}, fmt.Errorf("invalid config %s: %w", path, err)
	}
	return loaded, nil
}

// withDefaults returns c with the settings the file left at zero filled in.
func (c configuration) withDefaults() configuration {
	c.CommonSettings = c.WithDefaults()
	if c.Database.MaxConns == 0 {
		c.Database.MaxConns = defaultMaxConns
	}
	return c
}

// validate reports every invalid setting.
func (c configuration) validate() error {
	errs := []error{c.Validate()}
	errs = append(errs, c.Retention.validate()...)
	if err := config.CheckURL("team_manager.url", c.TeamManager.URL); err != nil {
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
