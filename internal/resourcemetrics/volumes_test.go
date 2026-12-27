package resourcemetrics

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/api/types/volume"
	"github.com/swarm-deploy/node-agent/internal/config"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"google.golang.org/grpc"
)

type inventoryDocker struct {
	listed                volume.ListResponse
	containers            []container.Summary
	listErr, containerErr error
	all                   bool
}

func (d *inventoryDocker) VolumeList(context.Context, volume.ListOptions) (volume.ListResponse, error) {
	return d.listed, d.listErr
}

func (d *inventoryDocker) ContainerList(_ context.Context, opts container.ListOptions) ([]container.Summary, error) {
	d.all = opts.All
	return d.containers, d.containerErr
}

type storageSink struct {
	pb.StorageIngestServiceClient
	filesystems *pb.ReportNodeFilesystemsRequest
	volumes     *pb.ReportNodeVolumesRequest
}

func (s *storageSink) ReportNodeVolumes(_ context.Context, req *pb.ReportNodeVolumesRequest,
	_ ...grpc.CallOption) (*pb.ReportStorageResponse, error) {
	s.volumes = req
	return &pb.ReportStorageResponse{}, nil
}

func (s *storageSink) ReportNodeFilesystems(_ context.Context, req *pb.ReportNodeFilesystemsRequest,
	_ ...grpc.CallOption) (*pb.ReportStorageResponse, error) {
	s.filesystems = req
	return &pb.ReportStorageResponse{}, nil
}

func testStorage(t *testing.T, docker *inventoryDocker, sink *storageSink) *Storage {
	t.Helper()
	root := t.TempDir()
	proc := filepath.Join(root, "1")
	if err := os.Mkdir(proc, 0700); err != nil {
		t.Fatal(err)
	}
	// The host mount is intentionally absent from the agent's namespace.
	fixture := "1 1 8:1 / / rw - ext4 /dev/sda1 rw\n"
	if err := os.WriteFile(filepath.Join(proc, "mountinfo"), []byte(fixture), 0600); err != nil {
		t.Fatal(err)
	}
	return NewStorage(config.Storage{HostRoot: root}, root, "node", docker, sink, time.Second)
}

func TestVolumeInventory(t *testing.T) {
	docker := &inventoryDocker{
		listed: volume.ListResponse{Volumes: []*volume.Volume{
			{Name: "data", Driver: "local", CreatedAt: "2026-01-01T00:00:00Z", Mountpoint: "/custom/data"},
			{Name: "unused", Driver: "local", Mountpoint: "/custom/unused"},
			{Name: "stopped", Driver: "local", CreatedAt: "invalid", Mountpoint: "/custom/stopped"},
			{Name: "anonymous", Driver: "local", Labels: map[string]string{"com.docker.volume.anonymous": ""}},
			{Name: "plugin", Driver: "plugin"},
			{Name: "nfs", Driver: "local", Options: map[string]string{"type": "nfs"}},
			{Name: "bind", Driver: "local", Options: map[string]string{"o": "bind"}},
		}},
		containers: []container.Summary{
			{ID: "a", Names: []string{"/running"}, State: container.StateRunning, Labels: map[string]string{
				"com.docker.swarm.task.id": "task", "com.docker.swarm.service.name": "stack_api",
				"com.docker.stack.namespace": "stack",
			}, Mounts: []container.MountPoint{
				{Name: "data", Type: mount.TypeVolume, Destination: "/a", RW: true},
				{Name: "data", Type: mount.TypeVolume, Destination: "/b"},
				{Name: "unused", Type: mount.TypeBind, Destination: "/bind"},
			}},
			{ID: "b", Names: []string{"/stopped"}, State: container.StateExited, Labels: map[string]string{
				"com.docker.compose.project": "project", "com.docker.compose.service": "db",
			}, Mounts: []container.MountPoint{
				{Name: "data", Type: mount.TypeVolume, Destination: "/c"},
				{Name: "stopped", Type: mount.TypeVolume, Destination: "/d"},
			}},
		},
	}
	sink := &storageSink{}
	storage := testStorage(t, docker, sink)
	if err := storage.reportVolumes(t.Context()); err != nil {
		t.Fatal(err)
	}
	req := sink.volumes
	const expected = 3
	if !docker.all || req.NodeId != "node" || !req.Complete || len(req.Volumes) != expected {
		t.Fatal(req)
	}
	data, unused, stopped := req.Volumes[0], req.Volumes[1], req.Volumes[2]
	if data.Status != pb.VolumeStatus_VOLUME_STATUS_IN_USE || data.CreatedAt == nil ||
		data.SizeBytes != nil || data.FilesystemDevice != nil || len(data.Attachments) != expected {
		t.Fatal(data)
	}
	a, b, c := data.Attachments[0], data.Attachments[1], data.Attachments[2]
	if a.ContainerName != "running" || a.StackName != "stack" || a.ServiceName != "stack_api" ||
		!a.Rw || !a.ContainerRunning || b.Destination != "/b" || b.Rw ||
		c.ContainerRunning || c.ServiceName != "project_db" || c.Kind != pb.ContainerKind_COMPOSE {
		t.Fatal(data)
	}
	if unused.Status != pb.VolumeStatus_VOLUME_STATUS_UNUSED ||
		stopped.Status != pb.VolumeStatus_VOLUME_STATUS_ATTACHED_STOPPED ||
		stopped.CreatedAt != nil {
		t.Fatal(unused, stopped)
	}
	if err := storage.reportFilesystems(t.Context()); err == nil || sink.filesystems != nil {
		t.Fatal("missing host mount should prevent filesystem report")
	}
}

func TestIncompleteVolumeInventory(t *testing.T) {
	failure := errors.New("Docker failed")
	for _, docker := range []*inventoryDocker{
		{listErr: failure}, {containerErr: failure}, {listed: volume.ListResponse{Warnings: []string{"incomplete"}}},
	} {
		sink := &storageSink{}
		if err := testStorage(t, docker, sink).reportVolumes(t.Context()); err == nil || sink.volumes != nil {
			t.Fatal("partial report sent")
		}
	}
	sink := &storageSink{}
	if err := testStorage(t, &inventoryDocker{}, sink).reportVolumes(t.Context()); err != nil ||
		!sink.volumes.Complete || len(sink.volumes.Volumes) != 0 {
		t.Fatal(err, sink.volumes)
	}
}
