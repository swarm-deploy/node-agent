package resourcemetrics

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
)

type counters struct {
	at                                                time.Time
	usage, nrPeriods, nrThrottled, oom, current, peak uint64
}

func readNumber(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
}

var errMissingCounter = errors.New("missing counter")

func statValue(data []byte, key string) (uint64, error) {
	for line := range strings.SplitSeq(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == key {
			return strconv.ParseUint(fields[1], 10, 64)
		}
	}
	return 0, fmt.Errorf("%w: %s", errMissingCounter, key)
}

func readCounters(root, id string, at time.Time) (counters, error) {
	if !filepath.IsLocal(id) || id == "." || filepath.Base(id) != id {
		return counters{}, fmt.Errorf("invalid container id %q", id)
	}
	dir := filepath.Join(root, "system.slice", "docker-"+id+".scope")
	cpu, err := os.ReadFile(filepath.Join(dir, "cpu.stat"))
	if errors.Is(err, fs.ErrNotExist) {
		dir = filepath.Join(root, "docker", id)
		cpu, err = os.ReadFile(filepath.Join(dir, "cpu.stat"))
	}
	if err != nil {
		return counters{}, err
	}
	c := counters{at: at}
	if c.usage, err = statValue(cpu, "usage_usec"); err != nil {
		return counters{}, err
	}
	// The kernel omits throttling counters when the CPU controller is disabled.
	if c.nrPeriods, err = statValue(cpu, "nr_periods"); err != nil && !errors.Is(err, errMissingCounter) {
		return counters{}, err
	}
	if c.nrThrottled, err = statValue(cpu, "nr_throttled"); err != nil && !errors.Is(err, errMissingCounter) {
		return counters{}, err
	}
	if c.current, err = readNumber(filepath.Join(dir, "memory.current")); err != nil {
		return counters{}, err
	}
	c.peak, err = readNumber(filepath.Join(dir, "memory.peak"))
	if errors.Is(err, fs.ErrNotExist) {
		c.peak = c.current
	} else if err != nil {
		return counters{}, err
	}
	events, err := os.ReadFile(filepath.Join(dir, "memory.events"))
	if err != nil {
		return counters{}, err
	}
	c.oom, err = statValue(events, "oom_kill")
	return c, err
}

func delta(now, prev uint64) uint64 {
	if now < prev {
		return 0
	}
	return now - prev
}

func sample(id string, meta *containerMeta, prev, now counters) *pb.ContainerSample {
	elapsed := now.at.Sub(prev.at).Microseconds()
	if prev.at.IsZero() || elapsed <= 0 {
		return nil
	}
	usage := delta(now.usage, prev.usage)
	var ratio float64
	if periods := delta(now.nrPeriods, prev.nrPeriods); periods > 0 {
		ratio = min(1, float64(delta(now.nrThrottled, prev.nrThrottled))/float64(periods))
	}
	peak := now.current
	if now.peak > prev.peak {
		peak = max(now.peak, now.current)
	}
	return &pb.ContainerSample{
		ContainerId:       id,
		Kind:              meta.kind,
		WorkloadName:      meta.workload,
		TaskId:            meta.task,
		Slot:              meta.slot,
		CpuCores:          float64(usage) / float64(elapsed),
		CpuThrottledRatio: ratio,
		MemCurrentBytes:   now.current,
		MemPeakBytes:      peak,
		OomKillsDelta:     uint32(min(delta(now.oom, prev.oom), math.MaxUint32)),
	}
}
