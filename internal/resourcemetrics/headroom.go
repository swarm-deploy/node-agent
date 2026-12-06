package resourcemetrics

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
)

type cpuTimes struct {
	total, idle uint64
	cores       int
}

func readCPU(root string) (cpuTimes, error) {
	data, err := os.ReadFile(filepath.Join(root, "stat"))
	if err != nil {
		return cpuTimes{}, err
	}
	first, rest, _ := strings.Cut(string(data), "\n")
	fields := strings.Fields(first)
	const idleIndex = 4
	const iowaitIndex = 5
	const stealIndex = 8
	if len(fields) <= idleIndex || fields[0] != "cpu" {
		return cpuTimes{}, errors.New("invalid aggregate CPU line in proc/stat")
	}
	var cpu cpuTimes
	// guest and guest_nice are already included in user and nice.
	for i := 1; i < len(fields) && i <= stealIndex; i++ {
		v, parseErr := strconv.ParseUint(fields[i], 10, 64)
		if parseErr != nil {
			return cpuTimes{}, parseErr
		}
		cpu.total += v
		if i == idleIndex || i == iowaitIndex {
			cpu.idle += v
		}
	}
	for line := range strings.SplitSeq(rest, "\n") {
		suffix, ok := strings.CutPrefix(line, "cpu")
		if !ok {
			continue
		}
		name := strings.Fields(suffix)
		if len(name) > 0 {
			if _, err = strconv.ParseUint(name[0], 10, 32); err == nil {
				cpu.cores++
			}
		}
	}
	if cpu.cores == 0 {
		return cpuTimes{}, errors.New("no logical CPUs in proc/stat")
	}
	return cpu, nil
}

func freeCores(prev, now cpuTimes) float64 {
	elapsed := delta(now.total, prev.total)
	if elapsed == 0 {
		return 0
	}
	return float64(now.cores) * float64(min(delta(now.idle, prev.idle), elapsed)) / float64(elapsed)
}

func readMemory(root string) (uint64, uint64, error) {
	data, err := os.ReadFile(filepath.Join(root, "meminfo"))
	if err != nil {
		return 0, 0, err
	}
	values := map[string]uint64{}
	for line := range strings.SplitSeq(string(data), "\n") {
		key, raw, _ := strings.Cut(line, ":")
		if key != "MemTotal" && key != "MemAvailable" {
			continue
		}
		fields := strings.Fields(raw)
		if len(fields) != 2 || fields[1] != "kB" {
			return 0, 0, fmt.Errorf("invalid %s in proc/meminfo", key)
		}
		kb, parseErr := strconv.ParseUint(fields[0], 10, 64)
		const kibibyte = 1024
		if parseErr != nil || kb > math.MaxUint64/kibibyte {
			return 0, 0, fmt.Errorf("invalid %s in proc/meminfo: %q", key, raw)
		}
		values[key] = kb * kibibyte
	}
	total, totalOK := values["MemTotal"]
	available, availableOK := values["MemAvailable"]
	if !totalOK || !availableOK || available > total {
		return 0, 0, errors.New("invalid or missing memory totals in proc/meminfo")
	}
	return total, available, nil
}

func (s *sampler) headroom() (*pb.NodeHeadroom, error) {
	now, err := readCPU(s.procRoot)
	if err != nil {
		return nil, err
	}
	prev := s.cpu
	total, available, err := readMemory(s.procRoot)
	if err != nil {
		return nil, err
	}
	s.cpu = now

	return &pb.NodeHeadroom{
		TotalCpuCores:     float64(now.cores),
		FreeCpuCores:      freeCores(prev, now),
		TotalMemBytes:     total,
		AvailableMemBytes: available,
	}, nil
}
