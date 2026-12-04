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
	if cfg.Journal.Endpoint != "" || cfg.Journal.SpoolPath != "/data/journal-spool.db" {
		t.Fatalf("Journal defaults = %+v, want disabled endpoint and default spool path", cfg.Journal)
	}
}

func TestLoadJournal(t *testing.T) {
	t.Setenv("NODE_AGENT_JOURNAL_ENDPOINT", "node-journal:9090")
	t.Setenv("NODE_AGENT_JOURNAL_BATCH_SIZE", "25")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Journal.Endpoint != "node-journal:9090" || cfg.Journal.BatchSize != 25 {
		t.Fatalf("Journal = %+v", cfg.Journal)
	}
	if cfg.Journal.MaxSpoolBytes != 256<<20 ||
		cfg.Journal.HeartbeatInterval != 30*time.Second ||
		cfg.Journal.RequestTimeout != 10*time.Second {
		t.Fatalf("Journal defaults = %+v", cfg.Journal)
	}
}

func TestLoadRejectsInvalidJournalConfig(t *testing.T) {
	t.Setenv("NODE_AGENT_JOURNAL_ENDPOINT", "node-journal:9090")
	t.Setenv("NODE_AGENT_JOURNAL_BATCH_SIZE", "501")

	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "NODE_AGENT_JOURNAL_BATCH_SIZE") {
		t.Fatalf("Load() error = %v, want batch size error", err)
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
