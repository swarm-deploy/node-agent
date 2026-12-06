package resourcemetrics

import (
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func writeFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func procFiles(t *testing.T, root, aggregate string) {
	t.Helper()
	writeFiles(t, root, map[string]string{
		"meminfo": "MemTotal:    1024 kB\nMemFree: 1 kB\nMemAvailable: 600 kB\n",
		"stat":    aggregate + "\ncpu0 0 0 0 10\ncpu7 0 0 0 20\nintr 0\n",
	})
}

func TestCollectTwoSnapshots(t *testing.T) {
	for driver, path := range map[string]string{
		"systemd":  "system.slice/docker-container.scope",
		"cgroupfs": "docker/container",
	} {
		t.Run(driver, func(t *testing.T) { checkSnapshots(t, path) })
	}
}

func checkSnapshots(t *testing.T, path string) {
	t.Helper()
	s := sampler{nodeID: "node", cgroupRoot: t.TempDir(), procRoot: t.TempDir()}
	id := "container"
	dir := filepath.Join(s.cgroupRoot, path)
	meta := map[string]*containerMeta{id: {kind: pb.ContainerKind_STANDALONE, workload: "app"}}
	at := time.Unix(100, 0)
	procFiles(t, s.procRoot, "cpu 100 0 0 120 30 0 0 0 10 0")
	writeFiles(t, dir, map[string]string{
		"cpu.stat":       "user_usec 10\nusage_usec 3000000\nthrottled_usec 400000\nnr_periods 100\nnr_throttled 20\n",
		"memory.current": "240\n",
		"memory.peak":    "360\n",
		"memory.events":  "oom 8\noom_kill 4\n",
	})
	if batch := s.collect(t.Context(), at, meta); batch != nil {
		t.Fatal("unexpected batch during warmup", batch)
	}
	// Of 100 new ticks, 40 are idle and 20 are iowait. Guest ticks are included in user time.
	procFiles(t, s.procRoot, "cpu 140 0 0 160 50 0 0 0 20 0")
	writeFiles(t, dir, map[string]string{
		"cpu.stat":      "usage_usec 7000000\nthrottled_usec 3400000\nnr_periods 140\nnr_throttled 30\n",
		"memory.events": "oom 12\noom_kill 7\n",
	})
	batch := s.collect(t.Context(), at.Add(2*time.Second), meta)
	want := &pb.PushMetricsBatchRequest{
		NodeId: "node", CollectedAt: timestamppb.New(at.Add(2 * time.Second)),
		Headroom: &pb.NodeHeadroom{
			TotalCpuCores: 2, FreeCpuCores: 1.2,
			TotalMemBytes: 1024 * 1024, AvailableMemBytes: 600 * 1024,
		},
		Samples: []*pb.ContainerSample{{
			ContainerId: id, WorkloadName: "app", Kind: pb.ContainerKind_STANDALONE,
			CpuCores: 2, CpuThrottledRatio: 0.25, OomKillsDelta: 3, MemCurrentBytes: 240, MemPeakBytes: 240,
		}},
	}
	if !proto.Equal(batch, want) {
		t.Fatalf("got %v, want %v", batch, want)
	}
	if err := os.Remove(filepath.Join(dir, "memory.peak")); err != nil {
		t.Fatal(err)
	}
	got := s.collect(t.Context(), at.Add(3*time.Second), meta).Samples[0]
	if got.MemPeakBytes != 240 || got.CpuCores != 0 || got.CpuThrottledRatio != 0 ||
		got.OomKillsDelta != 0 {
		t.Error(got)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	disappeared := s.collect(t.Context(), at.Add(4*time.Second), meta)
	if len(disappeared.GetSamples()) != 0 || len(s.previous) != 0 {
		t.Fatal(disappeared)
	}
}

func TestCounterDeltas(t *testing.T) {
	at := time.Now()
	meta := &containerMeta{}
	prev := counters{at: at, usage: 100, nrPeriods: 100, nrThrottled: 50, oom: 3}
	for _, tc := range []struct {
		name                          string
		usage, periods, throttle, oom uint64
		cores, ratio                  float64
		kills                         uint32
	}{
		{"reset", 3, 3, 2, 1, 0, 0, 0},
		{"zero usage", 100, 160, 80, 4, 0, 0.5, 1},
		{"zero periods", 102, 100, 80, 4, 2, 0, 1},
		{"clamp", 101, 110, 80, 5, 1, 1, 2},
		{"throttled reset", 102, 110, 1, 1, 2, 0, 0},
		{"periods reset", 102, 1, 80, 4, 2, 0, 1},
		{"large oom delta", 100, 100, 50, math.MaxUint64, 0, 0, math.MaxUint32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := sample(
				"id",
				meta,
				prev,
				counters{at: at.Add(time.Microsecond), usage: tc.usage,
					nrPeriods: tc.periods, nrThrottled: tc.throttle, oom: tc.oom},
			)
			if got.CpuCores != tc.cores || got.CpuThrottledRatio != tc.ratio || got.OomKillsDelta != tc.kills {
				t.Error(got)
			}
		})
	}
	if sample("id", meta, counters{}, prev) != nil || sample("id", meta, prev, prev) != nil {
		t.Fatal("expected baseline without a sample")
	}
}

func TestReadThrottlingCounters(t *testing.T) {
	for _, tc := range []struct {
		name, cpu          string
		periods, throttled uint64
		wantErr            bool
	}{
		{"enabled", "nr_periods 40\nnr_throttled 10\n", 40, 10, false},
		{"disabled", "", 0, 0, false},
		{"missing periods", "nr_throttled 10\n", 0, 10, false},
		{"missing throttled", "nr_periods 40\n", 40, 0, false},
		{"invalid periods", "nr_periods bad\n", 0, 0, true},
		{"invalid throttled", "nr_periods 40\nnr_throttled bad\n", 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			writeFiles(t, filepath.Join(root, "docker", "id"), map[string]string{
				"cpu.stat":       "usage_usec 100\n" + tc.cpu,
				"memory.current": "10", "memory.events": "oom_kill 0\n",
			})
			now, err := readCounters(root, "id", time.Now())
			if (err != nil) != tc.wantErr {
				t.Fatalf("readCounters error: %v", err)
			}
			if !tc.wantErr && (now.nrPeriods != tc.periods || now.nrThrottled != tc.throttled) {
				t.Fatalf("unexpected counters: %+v", now)
			}
			if tc.name == "disabled" {
				prev := counters{at: now.at.Add(-time.Second)}
				if got := sample("id", &containerMeta{}, prev, now); got.CpuThrottledRatio != 0 {
					t.Fatal("disabled controller must report zero throttling", got)
				}
			}
		})
	}
}

func TestMemoryPeakPerInterval(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		previous, peak, current, want uint64
	}{
		{"new peak", 300, 360, 240, 360},
		{"unchanged lifetime peak", 360, 360, 240, 240},
		{"peak reset", 360, 200, 150, 150},
		{"current above new peak", 300, 360, 400, 400},
		{"current above unchanged peak", 360, 360, 400, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := time.Now()
			prev := counters{at: at, peak: tc.previous}
			now := counters{at: at.Add(time.Second), peak: tc.peak, current: tc.current}
			got := sample("id", &containerMeta{}, prev, now)
			if got.MemPeakBytes != tc.want || got.MemCurrentBytes != tc.current {
				t.Fatal(got)
			}
		})
	}
}

func TestHeadroomMemoryFailurePreservesWarmup(t *testing.T) {
	s := sampler{procRoot: t.TempDir(), cgroupRoot: t.TempDir()}
	procFiles(t, s.procRoot, "cpu 100 0 0 200 0")
	if err := os.Remove(filepath.Join(s.procRoot, "meminfo")); err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	if got := s.collect(t.Context(), at, nil); got != nil || s.cpu.cores != 0 {
		t.Fatal("failed memory read consumed CPU warmup", got, s.cpu)
	}
	procFiles(t, s.procRoot, "cpu 200 0 0 300 0")
	if got := s.collect(t.Context(), at.Add(time.Second), nil); got != nil || s.cpu.cores != 2 {
		t.Fatal("first successful tick must establish a baseline", got, s.cpu)
	}
	prev := s.cpu
	writeFiles(t, s.procRoot, map[string]string{"stat": "cpu 300 0 0 400 0\ncpu0 0\ncpu1 0\n", "meminfo": "bad"})
	if _, err := s.headroom(); err == nil || s.cpu != prev {
		t.Fatal("failed memory read changed CPU baseline", err, s.cpu)
	}
	procFiles(t, s.procRoot, "cpu 250 0 0 450 0")
	got := s.collect(t.Context(), at.Add(3*time.Second), nil)
	if got == nil || got.Headroom.FreeCpuCores != 1.5 {
		t.Fatal("next tick did not use the successful baseline", got)
	}
}

func TestReadCPUParseErrors(t *testing.T) {
	for name, data := range map[string]string{
		"missing aggregate": "intr 10\ncpu0 1\n",
		"short aggregate":   "cpu 1 2 3\ncpu0 1\n",
		"invalid counter":   "cpu 1 bad 3 4\ncpu0 1\n",
		"negative counter":  "cpu 1 2 3 -4\ncpu0 1\n",
		"overflow counter":  "cpu 18446744073709551616 0 0 1\ncpu0 1\n",
		"no cores":          "cpu 1 2 3 4\nintr 10\n",
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			writeFiles(t, root, map[string]string{"stat": data})
			if _, err := readCPU(root); err == nil {
				t.Fatal("expected invalid proc/stat error")
			}
		})
	}
}

func TestReadMemoryParseErrors(t *testing.T) {
	for name, data := range map[string]string{
		"missing total":           "MemAvailable: 1 kB\n",
		"missing available":       "MemTotal: 10 kB\n",
		"invalid total":           "MemTotal: bad kB\nMemAvailable: 1 kB\n",
		"invalid available":       "MemTotal: 10 kB\nMemAvailable: bad kB\n",
		"missing unit":            "MemTotal: 10\nMemAvailable: 1 kB\n",
		"wrong unit":              "MemTotal: 10 MB\nMemAvailable: 1 kB\n",
		"overflow bytes":          "MemTotal: 18014398509481984 kB\nMemAvailable: 1 kB\n",
		"overflow number":         "MemTotal: 18446744073709551616 kB\nMemAvailable: 1 kB\n",
		"negative":                "MemTotal: 10 kB\nMemAvailable: -1 kB\n",
		"available exceeds total": "MemTotal: 10 kB\nMemAvailable: 11 kB\n",
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			writeFiles(t, root, map[string]string{"meminfo": data})
			if _, _, err := readMemory(root); err == nil {
				t.Fatal("expected invalid proc/meminfo error")
			}
		})
	}
}
