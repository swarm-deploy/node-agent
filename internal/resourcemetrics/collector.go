package resourcemetrics

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/swarm-deploy/node-agent/internal/config"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type previousReading struct {
	meta     *containerMeta
	counters counters
}

type sampler struct {
	procRoot, cgroupRoot, nodeID string
	previous                     map[string]previousReading
	cpu                          cpuTimes
	missingCgroups               bool
}

func (s *sampler) collect(
	ctx context.Context,
	at time.Time,
	containers map[string]*containerMeta,
) *pb.PushMetricsBatchRequest {
	warmingUp := s.cpu.cores == 0
	headroom, err := s.headroom()
	if err != nil {
		slog.Warn("failed to read node headroom", slog.Any("err", err))
		return nil
	}
	batch := &pb.PushMetricsBatchRequest{NodeId: s.nodeID, CollectedAt: timestamppb.New(at), Headroom: headroom}
	next := make(map[string]previousReading, len(containers))
	missing := 0
	for id, meta := range containers {
		if ctx.Err() != nil {
			return nil
		}
		if meta.workload == "" {
			continue
		}
		now, readErr := readCounters(s.cgroupRoot, id, at)
		if readErr != nil {
			if errors.Is(readErr, fs.ErrNotExist) {
				missing++
			} else {
				slog.Warn(
					"failed to read container resource counters",
					slog.String("container_id", id),
					slog.Any("err", readErr),
				)
			}
			continue
		}
		s.missingCgroups = false
		prev := s.previous[id]
		if prev.meta == meta {
			if observed := sample(id, meta, prev.counters, now); observed != nil {
				batch.Samples = append(batch.Samples, observed)
			}
		}
		next[id] = previousReading{meta: meta, counters: now}
	}
	if missing > 0 && missing == len(containers) && !s.missingCgroups {
		slog.Warn("resource metrics cannot find cgroups for any running container; "+
			"check NODE_AGENT_METRICS_CGROUP_ROOT and mount /sys/fs/cgroup:/host/cgroup:ro from a cgroups v2 host",
			slog.String("cgroup_root", s.cgroupRoot))
		s.missingCgroups = true
	}
	s.previous = next
	if warmingUp {
		return nil
	}
	return batch
}

type Collector struct {
	cache    containerCache
	sampler  sampler
	sender   sender
	interval time.Duration
}

func New(cfg config.Metrics, nodeID string, docker dockerClient, client pb.MetricsIngestServiceClient) *Collector {
	return &Collector{
		cache:   containerCache{docker: docker, byID: make(map[string]*containerMeta)},
		sampler: sampler{procRoot: cfg.ProcRoot, cgroupRoot: cfg.CgroupRoot, nodeID: nodeID},
		sender: sender{
			queue:   newQueue(cfg.BufferSize),
			client:  client,
			timeout: cfg.PushTimeout,
			retry:   cfg.Interval,
			jitter:  func() time.Duration { return sendJitter(cfg.Interval) },
		},
		interval: cfg.Interval,
	}
}

func (c *Collector) Run(ctx context.Context) error {
	if _, err := os.Stat(filepath.Join(c.sampler.cgroupRoot, "cgroup.controllers")); err != nil {
		slog.Warn("resource metrics require a host cgroups v2 mount; "+
			"check NODE_AGENT_METRICS_CGROUP_ROOT and mount /sys/fs/cgroup:/host/cgroup:ro",
			slog.String("cgroup_root", c.sampler.cgroupRoot), slog.Any("err", err))
	}
	// Replay events since the initial list began to cover the subscribe/list gap.
	since := time.Now()
	c.cache.reconcile(ctx)
	var workers sync.WaitGroup
	workers.Go(func() { c.cache.watch(ctx, since) })
	workers.Go(func() { c.sender.run(ctx) })
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if batch := c.sampler.collect(ctx, time.Now(), c.cache.snapshot()); batch != nil {
			c.sender.queue.add(batch)
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	workers.Wait()
	c.sender.flushLatest(ctx)
	return nil
}
