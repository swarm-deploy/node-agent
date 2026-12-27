package resourcemetrics

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/api/types/volume"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *Storage) reportVolumes(ctx context.Context) error {
	call, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	listed, err := s.docker.VolumeList(call, volume.ListOptions{})
	if err != nil {
		return err
	}
	if len(listed.Warnings) > 0 {
		return fmt.Errorf("incomplete volume list: %v", listed.Warnings)
	}
	containers, err := s.docker.ContainerList(call, container.ListOptions{All: true})
	if err != nil {
		return err
	}
	view, err := s.mounts()
	if err != nil {
		return err
	}
	req := &pb.ReportNodeVolumesRequest{NodeId: s.nodeID, CollectedAt: timestamppb.Now(), Complete: true}
	volumes := make(map[string]*pb.NodeVolumeSnapshot)
	for _, v := range listed.Volumes {
		if v == nil || v.Name == "" {
			return errors.New("invalid Docker volume")
		}
		if _, anonymous := v.Labels["com.docker.volume.anonymous"]; anonymous || v.Driver != "local" || len(v.Options) > 0 {
			continue
		}
		if volumes[v.Name] != nil {
			return fmt.Errorf("duplicate volume %q", v.Name)
		}
		snapshot := volumeSnapshot(v)
		volumes[v.Name] = snapshot
		req.Volumes = append(req.Volumes, snapshot)
	}
	attachVolumes(volumes, containers)
	targets := make(map[scanTarget]*pb.NodeVolumeSnapshot)
	for _, v := range req.Volumes {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		target, targetErr := view.target(s.nodeID, v)
		if targetErr != nil {
			v.SizingStatus = scanError(targetErr)
			continue
		}
		v.FilesystemDevice = &target.device
		if v.CreatedAt != nil {
			targets[target] = v
		}
	}
	s.scanner.update(targets)
	push, stop := context.WithTimeout(ctx, s.timeout)
	defer stop()
	_, err = s.journal.ReportNodeVolumes(push, req)
	return err
}

func volumeSnapshot(v *volume.Volume) *pb.NodeVolumeSnapshot {
	snapshot := &pb.NodeVolumeSnapshot{
		VolumeName: v.Name, Driver: v.Driver, Mountpoint: v.Mountpoint, Labels: v.Labels,
		Status:       pb.VolumeStatus_VOLUME_STATUS_UNUSED,
		SizingStatus: pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_PENDING,
	}
	if at, err := time.Parse(time.RFC3339Nano, v.CreatedAt); err == nil && at.After(time.Unix(0, 0)) &&
		at.UnixNano() > 0 && time.Unix(0, at.UnixNano()).Equal(at) {
		snapshot.CreatedAt = timestamppb.New(at)
	}
	return snapshot
}

func attachVolumes(volumes map[string]*pb.NodeVolumeSnapshot, containers []container.Summary) {
	for _, c := range containers {
		var name string
		if len(c.Names) > 0 {
			name = strings.TrimPrefix(c.Names[0], "/")
		}
		meta := classify(name, c.Labels)
		var stack, service string
		//nolint:exhaustive // Standalone containers have no service or stack.
		switch meta.kind {
		case pb.ContainerKind_SWARM_TASK:
			stack = c.Labels["com.docker.stack.namespace"]
			service = meta.workload
		case pb.ContainerKind_COMPOSE:
			stack = c.Labels["com.docker.compose.project"]
			service = meta.workload
		}
		for _, m := range c.Mounts {
			v := volumes[m.Name]
			if m.Type != mount.TypeVolume || v == nil {
				continue
			}
			running := c.State == container.StateRunning
			v.Attachments = append(v.Attachments, &pb.VolumeAttachment{
				ContainerId: c.ID, ContainerName: name, Kind: meta.kind, StackName: stack, ServiceName: service,
				Destination: m.Destination, Rw: m.RW, ContainerRunning: running,
			})
			if running {
				v.Status = pb.VolumeStatus_VOLUME_STATUS_IN_USE
			} else if v.Status == pb.VolumeStatus_VOLUME_STATUS_UNUSED {
				v.Status = pb.VolumeStatus_VOLUME_STATUS_ATTACHED_STOPPED
			}
		}
	}
}

type scanTarget struct {
	nodeID, name, path, device string
	createdAt                  int64
	dev, inode                 uint64
}

func (v mountView) target(nodeID string, snapshot *pb.NodeVolumeSnapshot) (scanTarget, error) {
	path := filepath.Clean(snapshot.Mountpoint)
	if !filepath.IsAbs(path) || path == "/" {
		return scanTarget{}, errors.New("invalid Docker mountpoint")
	}
	fd, m, stat, err := v.open(path)
	if err != nil {
		return scanTarget{}, err
	}
	_ = unix.Close(fd)
	target := scanTarget{nodeID: nodeID, name: snapshot.VolumeName, path: path, device: m.source,
		dev: stat.Dev, inode: stat.Ino}
	if snapshot.CreatedAt != nil {
		target.createdAt = snapshot.CreatedAt.AsTime().UnixNano()
	}
	return target, nil
}
