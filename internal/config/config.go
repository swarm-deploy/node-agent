package config

import (
	"fmt"
	"time"

	"github.com/caarlos0/env/v11"
)

type Config struct {
	Cleaner Cleaner `envPrefix:"CLEANER_"`
	Journal Journal `envPrefix:"JOURNAL_"`
}

type Cleaner struct {
	Interval               time.Duration `env:"INTERVAL" envDefault:"4h"`
	ImageUnusedGracePeriod time.Duration `env:"IMAGE_UNUSED_GRACE_PERIOD" envDefault:"24h"`
}

type Journal struct {
	Endpoint          string        `env:"ENDPOINT"`
	SpoolPath         string        `env:"SPOOL_PATH" envDefault:"/data/journal-spool.db"`
	MaxSpoolBytes     int64         `env:"MAX_SPOOL_BYTES" envDefault:"268435456"`
	BatchSize         int           `env:"BATCH_SIZE" envDefault:"100"`
	HeartbeatInterval time.Duration `env:"HEARTBEAT_INTERVAL" envDefault:"30s"`
	RequestTimeout    time.Duration `env:"REQUEST_TIMEOUT" envDefault:"10s"`
}

func Load() (Config, error) {
	cfg, err := env.ParseAsWithOptions[Config](env.Options{
		Prefix: "NODE_AGENT_",
	})
	if err != nil {
		return Config{}, err
	}
	if cfg.Cleaner.ImageUnusedGracePeriod < 0 {
		return Config{}, fmt.Errorf(
			"NODE_AGENT_CLEANER_IMAGE_UNUSED_GRACE_PERIOD must not be negative: %s",
			cfg.Cleaner.ImageUnusedGracePeriod,
		)
	}
	if cfg.Journal.Endpoint == "" {
		return cfg, nil
	}
	if cfg.Journal.SpoolPath == "" {
		return Config{}, fmt.Errorf("NODE_AGENT_JOURNAL_SPOOL_PATH must not be empty")
	}
	if cfg.Journal.MaxSpoolBytes <= 0 {
		return Config{}, fmt.Errorf("NODE_AGENT_JOURNAL_MAX_SPOOL_BYTES must be positive: %d", cfg.Journal.MaxSpoolBytes)
	}
	if cfg.Journal.BatchSize <= 0 || cfg.Journal.BatchSize > 500 {
		return Config{}, fmt.Errorf("NODE_AGENT_JOURNAL_BATCH_SIZE must be in 1..500: %d", cfg.Journal.BatchSize)
	}
	if cfg.Journal.HeartbeatInterval <= 0 {
		return Config{}, fmt.Errorf(
			"NODE_AGENT_JOURNAL_HEARTBEAT_INTERVAL must be positive: %s",
			cfg.Journal.HeartbeatInterval,
		)
	}
	if cfg.Journal.RequestTimeout <= 0 {
		return Config{}, fmt.Errorf("NODE_AGENT_JOURNAL_REQUEST_TIMEOUT must be positive: %s", cfg.Journal.RequestTimeout)
	}
	return cfg, nil
}
