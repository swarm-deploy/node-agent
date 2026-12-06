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
		"cpu.stat":       "user_usec 10\nusage_usec 3000000\nthrottled_usec 400000\n",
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
		"cpu.stat":      "usage_usec 7000000\nthrottled_usec 1400000\n",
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
			CpuCores: 2, CpuThrottledRatio: 0.25, OomKillsDelta: 3, MemCurrentBytes: 240, MemPeakBytes: 360,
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
	prev := counters{at: at, usage: 100, throttled: 50, oom: 3}
	for _, tc := range []struct {
		name                 string
		usage, throttle, oom uint64
		cores, ratio         float64
		kills                uint32
	}{
		{"reset", 3, 2, 1, 0, 0, 0},
		{"zero usage", 100, 80, 4, 0, 0, 1},
		{"clamp", 101, 80, 5, 1, 1, 2},
		{"independent resets", 102, 1, 1, 2, 0, 0},
		{"large oom delta", 100, 50, math.MaxUint64, 0, 0, math.MaxUint32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := sample(
				"id",
				meta,
				prev,
				counters{at: at.Add(time.Microsecond), usage: tc.usage, throttled: tc.throttle, oom: tc.oom},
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
