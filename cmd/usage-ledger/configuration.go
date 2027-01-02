package main

import (
	"errors"
	"fmt"
	"time"

	"github.com/hammadallauddin/go-service-kit/config"
)

var (
	errNegativeSetting = errors.New("must not be negative")
	errRequired        = errors.New("is required")
)

// configuration is configuration-<profile>.yaml: every setting of the usage
// ledger, one block per concern. Field names mirror the YAML keys.
type configuration struct {
	config.CommonSettings `yaml:",inline"`

	AdminAPI    adminAPIConfiguration    `yaml:"admin_api"`
	InternalAPI internalAPIConfiguration `yaml:"internal_api"`
	TeamManager teamManagerConfiguration `yaml:"team_manager"`
	Database    config.Database          `yaml:"database"`
	Kafka       config.Kafka             `yaml:"kafka"`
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

// retentionConfiguration is how long the ledger keeps raw usage events; the
// daily totals are kept for good.
type retentionConfiguration struct {
	Keep      time.Duration `yaml:"keep"`       // zero uses 90 days (2160h)
	Every     time.Duration `yaml:"every"`      // how often old events are deleted; zero uses 24h
	BatchSize int           `yaml:"batch_size"` // events deleted per statement; zero uses 5000
}

// WithDefaults returns c with the settings the file left at zero filled in.
func (c configuration) WithDefaults() configuration {
	c.CommonSettings = c.CommonSettings.WithDefaults()
	c.Database, c.Kafka = c.Database.WithDefaults(), c.Kafka.WithDefaults()
	return c
}

// Validate reports every invalid setting.
func (c configuration) Validate() error {
	errs := append(c.Retention.validate(), c.CommonSettings.Validate(), c.Database.Validate(), c.Kafka.Validate(),
		config.CheckURL("team_manager.url", c.TeamManager.URL))
	if c.AdminAPI.AdminTokenEnv == "" {
		errs = append(errs, fmt.Errorf("admin_api.admin_token_env %w", errRequired))
	}
	if c.InternalAPI.ServiceTokenEnv == "" {
		errs = append(errs, fmt.Errorf("internal_api.service_token_env %w", errRequired))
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
