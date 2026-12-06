package resourcemetrics

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/swarm-deploy/node-agent/internal/config"
)

func captureWarnings(t *testing.T) *bytes.Buffer {
	t.Helper()
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &logs
}

func TestCollectorChecksCgroupV2Mount(t *testing.T) {
	for _, mounted := range []bool{false, true} {
		name := "missing controllers"
		if mounted {
			name = "v2 mount"
		}
		t.Run(name, func(t *testing.T) {
			logs := captureWarnings(t)
			cfg := config.Metrics{CgroupRoot: t.TempDir(), Interval: time.Second, BufferSize: 1}
			if mounted {
				writeFiles(t, cfg.CgroupRoot, map[string]string{"cgroup.controllers": "cpu memory\n"})
			}
			c := New(cfg, "node", &fakeDocker{}, nil)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := c.Run(ctx); err != nil {
				t.Fatal(err)
			}
			warned := strings.Contains(logs.String(), "require a host cgroups v2 mount")
			if warned == mounted {
				t.Fatalf("unexpected mount diagnostics: %s", logs)
			}
			if !mounted && !strings.Contains(logs.String(), cfg.CgroupRoot) {
				t.Fatal("warning must identify the configured cgroup root")
			}
		})
	}
}

func TestMissingCgroupsWarningResetsAfterSuccess(t *testing.T) {
	logs := captureWarnings(t)
	s := sampler{procRoot: t.TempDir(), cgroupRoot: t.TempDir()}
	procFiles(t, s.procRoot, "cpu 1 0 0 2 0")
	containers := map[string]*containerMeta{"missing": {workload: "app"}}
	at := time.Now()
	s.collect(t.Context(), at, nil)
	if logs.Len() != 0 {
		t.Fatal("empty container set must not warn", logs)
	}
	s.collect(t.Context(), at.Add(time.Second), containers)
	s.collect(t.Context(), at.Add(2*time.Second), containers)
	if count := strings.Count(logs.String(), "cannot find cgroups"); count != 1 {
		t.Fatal("missing cgroups must warn once", count, logs)
	}
	writeFiles(t, filepath.Join(s.cgroupRoot, "docker", "found"), map[string]string{
		"cpu.stat": "usage_usec 0\n", "memory.current": "1", "memory.events": "oom_kill 0\n",
	})
	containers["found"] = &containerMeta{workload: "app"}
	s.collect(t.Context(), at.Add(3*time.Second), containers)
	if s.missingCgroups {
		t.Fatal("a successful cgroup read must reset the warning flag")
	}
	delete(containers, "found")
	s.collect(t.Context(), at.Add(4*time.Second), containers)
	if count := strings.Count(logs.String(), "cannot find cgroups"); count != 2 {
		t.Fatal("missing cgroups after recovery must warn again", count, logs)
	}
}
