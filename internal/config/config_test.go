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

func TestMetricsConfig(t *testing.T) {
	cfg, err := Load()
	want := Metrics{
		Interval:    15 * time.Second,
		ProcRoot:    "/proc",
		CgroupRoot:  "/sys/fs/cgroup",
		BufferSize:  40,
		PushTimeout: 5 * time.Second,
	}
	if err != nil || cfg.Metrics != want {
		t.Fatalf("defaults: %+v, %v", cfg.Metrics, err)
	}
	t.Setenv("NODE_AGENT_METRICS_ENABLED", "true")
	if _, err = Load(); err == nil {
		t.Fatal("enabled metrics require a journal endpoint")
	}
	t.Setenv("NODE_AGENT_JOURNAL_ENDPOINT", "journal:9090")
	t.Setenv("NODE_AGENT_METRICS_PROC_ROOT", "/host/proc")
	t.Setenv("NODE_AGENT_METRICS_CGROUP_ROOT", "/host/cgroup")
	cfg, err = Load()
	if err != nil || !cfg.Metrics.Enabled || cfg.Metrics.ProcRoot != "/host/proc" ||
		cfg.Metrics.CgroupRoot != "/host/cgroup" {
		t.Fatal(cfg.Metrics, err)
	}
	for _, key := range []string{"BUFFER_SIZE", "INTERVAL", "PUSH_TIMEOUT"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv("NODE_AGENT_METRICS_"+key, "0")
			if _, loadErr := Load(); loadErr == nil || !strings.Contains(loadErr.Error(), key) {
				t.Fatal(loadErr)
			}
		})
	}
}

func TestMetricsRejectsEmptyRoots(t *testing.T) {
	for _, key := range []string{"NODE_AGENT_METRICS_PROC_ROOT", "NODE_AGENT_METRICS_CGROUP_ROOT"} {
		t.Run(key, func(t *testing.T) {
			cfg := Metrics{Enabled: true, Interval: time.Second, PushTimeout: time.Second,
				BufferSize: 1, ProcRoot: "/proc", CgroupRoot: "/sys/fs/cgroup"}
			// The env loader applies defaults to empty variables; test the validator directly.
			if key == "NODE_AGENT_METRICS_PROC_ROOT" {
				cfg.ProcRoot = ""
			} else {
				cfg.CgroupRoot = ""
			}
			if err := cfg.validate("journal:9090"); err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("expected validation error for %s, got %v", key, err)
			}
		})
	}
}

func TestStorageConfig(t *testing.T) {
	cfg, err := Load()
	want := Storage{
		HostRoot:             "/host/root",
		Interval:             2 * time.Minute,
		ActiveScanInterval:   20 * time.Minute,
		InactiveScanInterval: 8 * time.Hour,
	}
	if err != nil || cfg.Storage != want {
		t.Fatal(cfg.Storage, err)
	}
	t.Setenv("NODE_AGENT_STORAGE_ENABLED", "true")
	if _, err = Load(); err == nil {
		t.Fatal("storage without journal")
	}
	t.Setenv("NODE_AGENT_JOURNAL_ENDPOINT", "journal:9090")
	cfg, err = Load()
	if err != nil || cfg.Metrics.Enabled || !cfg.Storage.Enabled {
		t.Fatal(cfg, err)
	}
	for _, value := range []string{"59s", "301s"} {
		t.Setenv("NODE_AGENT_STORAGE_INTERVAL", value)
		if _, err = Load(); err == nil {
			t.Fatal(value)
		}
	}
	t.Setenv("NODE_AGENT_STORAGE_INTERVAL", "5m")
	for _, value := range []string{"/", "root", "/host/../root"} {
		t.Setenv("NODE_AGENT_STORAGE_HOST_ROOT", value)
		if _, err = Load(); err == nil {
			t.Fatal(value)
		}
	}
}

func TestStorageScanIntervals(t *testing.T) {
	t.Setenv("NODE_AGENT_STORAGE_ENABLED", "true")
	t.Setenv("NODE_AGENT_JOURNAL_ENDPOINT", "journal:9090")
	for _, key := range []string{"NODE_AGENT_STORAGE_ACTIVE_SCAN_INTERVAL", "NODE_AGENT_STORAGE_INACTIVE_SCAN_INTERVAL"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, "invalid")
			if _, err := Load(); err == nil {
				t.Fatal("accepted a malformed scan interval")
			}
			for _, value := range []string{"0", "-1m"} {
				t.Setenv(key, value)
				if _, err := Load(); err == nil || !strings.Contains(err.Error(), key) {
					t.Fatalf("%s=%s: expected error naming the setting, got %v", key, value, err)
				}
			}
		})
	}
}
