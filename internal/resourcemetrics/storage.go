package resourcemetrics

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/volume"
	"github.com/swarm-deploy/node-agent/internal/config"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type storageDocker interface {
	VolumeList(context.Context, volume.ListOptions) (volume.ListResponse, error)
	ContainerList(context.Context, container.ListOptions) ([]container.Summary, error)
}

type Storage struct {
	cfg              config.Storage
	procRoot, nodeID string
	docker           storageDocker
	journal          pb.StorageIngestServiceClient
	timeout          time.Duration
	scanner          volumeScanner
}

func NewStorage(cfg config.Storage, procRoot, nodeID string, docker storageDocker,
	journal pb.StorageIngestServiceClient, timeout time.Duration) *Storage {
	return &Storage{
		cfg: cfg, procRoot: procRoot, nodeID: nodeID, docker: docker, journal: journal, timeout: timeout,
		scanner: volumeScanner{activeInterval: cfg.ActiveScanInterval, inactiveInterval: cfg.InactiveScanInterval},
	}
}

func (s *Storage) Run(ctx context.Context) error {
	var workers sync.WaitGroup
	workers.Go(func() { s.periodic(ctx, "filesystems", s.reportFilesystems) })
	workers.Go(func() { s.periodic(ctx, "volumes", s.reportVolumes) })
	workers.Go(func() { s.scanner.run(ctx, s.scan) })
	workers.Wait()
	return nil
}

func (s *Storage) periodic(ctx context.Context, kind string, report func(context.Context) error) {
	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := report(ctx); err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "storage report failed", slog.String("kind", kind), slog.Any("err", err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Storage) reportFilesystems(ctx context.Context) error {
	view, err := s.mounts()
	if err != nil {
		return err
	}
	if len(view.ambiguous) > 0 {
		return errors.New("ambiguous host filesystem sources")
	}

	req := &pb.ReportNodeFilesystemsRequest{NodeId: s.nodeID, CollectedAt: timestamppb.Now(), Complete: true}
	for _, mount := range view.primary {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fsSnapshot, readErr := view.filesystem(mount)
		if readErr != nil {
			return fmt.Errorf("read filesystem %q: %w", mount.point, readErr)
		}
		req.Filesystems = append(req.Filesystems, fsSnapshot)
	}
	call, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err = s.journal.ReportNodeFilesystems(call, req)
	return err
}

func (v mountView) filesystem(m hostMount) (*pb.NodeFilesystemSnapshot, error) {
	fd, _, _, err := v.open(m.point)
	if err != nil {
		return nil, err
	}
	defer unix.Close(fd)
	var stats unix.Statfs_t
	if err = unix.Fstatfs(fd, &stats); err != nil {
		return nil, err
	}
	return filesystemSnapshot(m, stats)
}

func filesystemSnapshot(m hostMount, stats unix.Statfs_t) (*pb.NodeFilesystemSnapshot, error) {
	if stats.Bsize <= 0 || stats.Bfree > stats.Blocks || stats.Ffree > stats.Files {
		return nil, errors.New("invalid filesystem counters")
	}
	blockSize := uint64(stats.Bsize)
	return &pb.NodeFilesystemSnapshot{
		Device: m.source, MountPoint: m.point, FsType: m.fsType, ReadOnly: m.readOnly,
		TotalBytes: stats.Blocks * blockSize, UsedBytes: (stats.Blocks - stats.Bfree) * blockSize,
		AvailableBytes: stats.Bavail * blockSize, InodesTotal: stats.Files, InodesFree: stats.Ffree,
		InodesUsed: stats.Files - stats.Ffree,
	}, nil
}
