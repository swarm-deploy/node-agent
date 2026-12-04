package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadCleanerDefaults(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cleaner.Interval != 4*time.Hour {
		t.Fatalf("Cleaner.Interval = %s, want 4h", cfg.Cleaner.Interval)
	}
	if cfg.Cleaner.ImageUnusedGracePeriod != 24*time.Hour {
		t.Fatalf(
			"Cleaner.ImageUnusedGracePeriod = %s, want 24h",
			cfg.Cleaner.ImageUnusedGracePeriod,
		)
	}
}

func TestLoadCleanerImageUnusedGracePeriod(t *testing.T) {
	t.Setenv("NODE_AGENT_CLEANER_IMAGE_UNUSED_GRACE_PERIOD", "0")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cleaner.ImageUnusedGracePeriod != 0 {
		t.Fatalf(
			"Cleaner.ImageUnusedGracePeriod = %s, want 0",
			cfg.Cleaner.ImageUnusedGracePeriod,
		)
	}
}

func TestLoadRejectsNegativeCleanerImageUnusedGracePeriod(t *testing.T) {
	t.Setenv("NODE_AGENT_CLEANER_IMAGE_UNUSED_GRACE_PERIOD", "-1s")

	_, err := Load()
	if err == nil {
		t.Fatal("Load() error = nil, want negative grace period error")
	}
	if !strings.Contains(err.Error(), "NODE_AGENT_CLEANER_IMAGE_UNUSED_GRACE_PERIOD") {
		t.Fatalf("Load() error = %q, want environment variable name", err)
	}
}
