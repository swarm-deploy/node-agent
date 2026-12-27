package resourcemetrics

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/swarm-deploy/node-agent/internal/config"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"golang.org/x/sys/unix"
)

func testWalk(t *testing.T, ctx context.Context, root string, boundaries map[string]bool) (measurement, error) {
	t.Helper()
	fd, err := unix.Open(root, unix.O_PATH|unix.O_DIRECTORY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		t.Fatal(err)
	}
	return walkVolume(ctx, fd, root, st.Dev, boundaries)
}

func TestWalkVolume(t *testing.T) {
	root := t.TempDir()
	ctx := t.Context()
	empty, err := testWalk(t, ctx, root, nil)
	if err != nil || empty.inodes != 1 {
		t.Fatal(empty, err)
	}
	data := filepath.Join(root, "data")
	file := filepath.Join(data, "file")
	nested := filepath.Join(root, "bound")
	if err = os.Mkdir(data, 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(file, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Truncate(file, 1<<30); err != nil {
		t.Fatal(err)
	}
	if err = os.Link(file, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(root, filepath.Join(root, "cycle")); err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(nested, 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(nested, "ignored"), []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	ignored := filepath.Join(root, "file-bind")
	if err = os.WriteFile(ignored, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	const blocks = 512
	want := measurement{}
	for _, name := range []string{root, data, file, filepath.Join(root, "cycle")} {
		var st unix.Stat_t
		if err = unix.Lstat(name, &st); err != nil {
			t.Fatal(err)
		}
		want.bytes += uint64(st.Blocks) * blocks
		want.inodes++
	}
	got, err := testWalk(t, ctx, root, map[string]bool{nested: true, ignored: true})
	if err != nil || got != want {
		t.Fatalf("got %+v, want %+v (%v)", got, want, err)
	}
}

func TestWalkCancellation(t *testing.T) {
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	got, err := testWalk(t, ctx, t.TempDir(), nil)
	if err != context.DeadlineExceeded || got != (measurement{}) ||
		scanError(err) != pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_TIMEOUT {
		t.Fatal(got, err)
	}
}

func TestScanCache(t *testing.T) {
	scanner := volumeScanner{activeInterval: time.Hour}
	req := &pb.ReportNodeVolumesRequest{}
	target := scanTarget{nodeID: "node", name: "data", createdAt: 1}
	snapshot := &pb.NodeVolumeSnapshot{Status: pb.VolumeStatus_VOLUME_STATUS_IN_USE}
	scanner.update(req, map[scanTarget]*pb.NodeVolumeSnapshot{target: snapshot})
	_, state := scanner.next()
	if state == nil {
		t.Fatal("missing initial scan")
	}
	result := scanResult{finished: time.Now(), status: pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_OK}
	scanner.store(target, state, result)
	scanner.update(req, map[scanTarget]*pb.NodeVolumeSnapshot{target: snapshot})
	if req.CollectedAt.AsTime().Before(result.finished) {
		t.Fatal("scan newer than inventory")
	}
	if snapshot.SizeBytes == nil || *snapshot.SizeBytes != 0 || snapshot.InodeCount == nil ||
		snapshot.SizedAt == nil || state.due().Sub(result.finished) != time.Hour {
		t.Fatal(snapshot)
	}
	if _, next := scanner.next(); next != nil {
		t.Fatal("scan repeated too early")
	}
	result.status = pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_TIMEOUT
	scanner.store(target, state, result)
	failed := &pb.NodeVolumeSnapshot{}
	scanner.update(req, map[scanTarget]*pb.NodeVolumeSnapshot{target: failed})
	if failed.SizeBytes != nil || failed.SizedAt != nil || state.due().Sub(result.finished) != timeoutInterval {
		t.Fatal(failed)
	}
	replacement := target
	replacement.createdAt++
	scanner.update(req, map[scanTarget]*pb.NodeVolumeSnapshot{replacement: {}})
	scanner.update(req, map[scanTarget]*pb.NodeVolumeSnapshot{target: {}})
	scanner.store(target, state, result)
	_, next := scanner.next()
	if next == nil || next == state || !next.result.finished.IsZero() {
		t.Fatal("late scan was accepted")
	}
	scanner.update(req, nil)
	if _, next = scanner.next(); next != nil {
		t.Fatal("deleted volume retained")
	}
}

func TestVolumeScanIntervals(t *testing.T) {
	t.Setenv("NODE_AGENT_JOURNAL_ENDPOINT", "journal:9090")
	t.Setenv("NODE_AGENT_STORAGE_ENABLED", "true")
	t.Setenv("NODE_AGENT_STORAGE_ACTIVE_SCAN_INTERVAL", "5m")
	t.Setenv("NODE_AGENT_STORAGE_INACTIVE_SCAN_INTERVAL", "1h30m")
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		storage := NewStorage(cfg.Storage, "/proc", "node", &inventoryDocker{}, &storageSink{}, time.Second)
		scanner := &storage.scanner
		target := scanTarget{nodeID: "node", name: "data", createdAt: 1}
		update := func(status pb.VolumeStatus) {
			scanner.update(&pb.ReportNodeVolumesRequest{}, map[scanTarget]*pb.NodeVolumeSnapshot{target: {Status: status}})
		}
		update(pb.VolumeStatus_VOLUME_STATUS_IN_USE)
		_, state := scanner.next()
		if state == nil {
			t.Fatal("missing initial scan")
		}
		checkDue := func(want bool) {
			t.Helper()
			_, next := scanner.next()
			if (next != nil) != want {
				t.Fatalf("scan due after %s = %t, want %t", time.Since(state.result.finished), next != nil, want)
			}
		}
		scanner.store(target, state, scanResult{finished: time.Now(), status: pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_OK})
		time.Sleep(5*time.Minute - time.Second)
		checkDue(false)
		time.Sleep(time.Second)
		checkDue(true)

		update(pb.VolumeStatus_VOLUME_STATUS_ATTACHED_STOPPED)
		checkDue(false)
		update(pb.VolumeStatus_VOLUME_STATUS_UNUSED)
		checkDue(false)
		time.Sleep(85 * time.Minute)
		checkDue(true)

		// Switching back to active uses the shorter interval, subject to the slow-scan floor.
		update(pb.VolumeStatus_VOLUME_STATUS_IN_USE)
		scanner.store(target, state, scanResult{
			finished: time.Now(), duration: 10 * time.Second, status: pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_OK,
		})
		time.Sleep(5 * time.Minute)
		checkDue(false)
		time.Sleep(5 * time.Minute)
		checkDue(true)
	})
}
