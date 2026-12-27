package config

import (
	"fmt"
	"path/filepath"
	"time"

	"github.com/caarlos0/env/v11"
)

type Config struct {
	Cleaner Cleaner `envPrefix:"CLEANER_"`
	Journal Journal `envPrefix:"JOURNAL_"`
	Metrics Metrics `envPrefix:"METRICS_"`
	Storage Storage `envPrefix:"STORAGE_"`
}

type Storage struct {
	Enabled  bool          `env:"ENABLED" envDefault:"false"`
	HostRoot string        `env:"HOST_ROOT" envDefault:"/host/root"`
	Interval time.Duration `env:"INTERVAL" envDefault:"2m"`
	// ActiveScanInterval is the baseline between size scans of volumes used by running containers.
	ActiveScanInterval time.Duration `env:"ACTIVE_SCAN_INTERVAL" envDefault:"20m"`
	// InactiveScanInterval applies to unused volumes and those attached only to stopped containers.
	InactiveScanInterval time.Duration `env:"INACTIVE_SCAN_INTERVAL" envDefault:"8h"`
}

func (s Storage) validate(endpoint, procRoot string) error {
	if !s.Enabled {
		return nil
	}
	const maxInterval = 5 * time.Minute
	switch {
	case endpoint == "":
		return fmt.Errorf("NODE_AGENT_STORAGE_ENABLED requires NODE_AGENT_JOURNAL_ENDPOINT")
	case s.Interval < time.Minute || s.Interval > maxInterval:
		return fmt.Errorf("NODE_AGENT_STORAGE_INTERVAL must be between 1m and 5m")
	case s.ActiveScanInterval <= 0:
		return fmt.Errorf("NODE_AGENT_STORAGE_ACTIVE_SCAN_INTERVAL must be positive")
	case s.InactiveScanInterval <= 0:
		return fmt.Errorf("NODE_AGENT_STORAGE_INACTIVE_SCAN_INTERVAL must be positive")
	case !filepath.IsAbs(s.HostRoot) || filepath.Clean(s.HostRoot) == "/" || filepath.Clean(s.HostRoot) != s.HostRoot:
		return fmt.Errorf("NODE_AGENT_STORAGE_HOST_ROOT must be a clean absolute path below /")
	case !filepath.IsAbs(procRoot):
		return fmt.Errorf("NODE_AGENT_METRICS_PROC_ROOT must be absolute")
	}
	return nil
}

type Cleaner struct {
	Interval               time.Duration `env:"INTERVAL" envDefault:"4h"`
	ImageUnusedGracePeriod time.Duration `env:"IMAGE_UNUSED_GRACE_PERIOD" envDefault:"24h"`
}

type Metrics struct {
	Enabled     bool          `env:"ENABLED" envDefault:"false"`
	Interval    time.Duration `env:"INTERVAL" envDefault:"15s"`
	CgroupRoot  string        `env:"CGROUP_ROOT" envDefault:"/sys/fs/cgroup"`
	ProcRoot    string        `env:"PROC_ROOT" envDefault:"/proc"`
	BufferSize  int           `env:"BUFFER_SIZE" envDefault:"40"`
	PushTimeout time.Duration `env:"PUSH_TIMEOUT" envDefault:"5s"`
}

func (m Metrics) validate(endpoint string) error {
	if !m.Enabled {
		return nil
	}
	switch {
	case endpoint == "":
		return fmt.Errorf("NODE_AGENT_METRICS_ENABLED requires NODE_AGENT_JOURNAL_ENDPOINT")
	case m.Interval <= 0:
		return fmt.Errorf("NODE_AGENT_METRICS_INTERVAL must be positive")
	case m.BufferSize <= 0:
		return fmt.Errorf("NODE_AGENT_METRICS_BUFFER_SIZE must be positive")
	case m.PushTimeout <= 0:
		return fmt.Errorf("NODE_AGENT_METRICS_PUSH_TIMEOUT must be positive")
	case m.ProcRoot == "" || m.CgroupRoot == "":
		return fmt.Errorf("NODE_AGENT_METRICS_PROC_ROOT and NODE_AGENT_METRICS_CGROUP_ROOT must not be empty")
	}
	return nil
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
	if err = cfg.Metrics.validate(cfg.Journal.Endpoint); err != nil {
		return Config{}, err
	}
	if err = cfg.Storage.validate(cfg.Journal.Endpoint, cfg.Metrics.ProcRoot); err != nil {
		return Config{}, err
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
