package config

import (
	"fmt"
	"time"

	"github.com/caarlos0/env/v11"
)

type Config struct {
	Cleaner Cleaner `envPrefix:"CLEANER_"`
}

type Cleaner struct {
	Interval               time.Duration `env:"INTERVAL" envDefault:"4h"`
	ImageUnusedGracePeriod time.Duration `env:"IMAGE_UNUSED_GRACE_PERIOD" envDefault:"24h"`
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
	return cfg, nil
}
