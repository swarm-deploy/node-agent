package cleaner

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
)

func TestImageCleanupRejectsImageMountCapableAndUnknownAPIs(t *testing.T) {
	for _, apiVersion := range []string{
		"1.48", "1.51", "1.100", "2.0", "", "unknown", "1", "1.47.0", "1.+47", "1.047", "1.-1", "1.24",
	} {
		t.Run(apiVersion, func(t *testing.T) {
			docker := dockerWithUnusedImage()
			docker.serverAPIVersion = &apiVersion
			docker.containers = []container.Summary{{ID: "job", ImageID: imageTwoID}}
			docker.containerPruneReport = container.PruneReport{ContainersDeleted: []string{"job"}, SpaceReclaimed: 123}
			cleaner := New(time.Hour, 0, docker)
			cleaner.firstSeenUnusedAt[imageOneID] = time.Now().Add(-time.Hour)
			cleaner.firstSeenUnusedAt[imageTwoID] = time.Now().Add(-time.Hour)

			report, err := cleaner.Clean(context.Background())
			if !errors.Is(err, ErrImageCleanupUnsupported) {
				t.Fatalf("Clean() error = %v, want unsupported image cleanup", err)
			}
			want := Report{ContainersDeleted: 1, ContainersReclaimedBytes: 123}
			if report != want {
				t.Fatalf("Clean() report = %+v, want %+v", report, want)
			}
			assertNoImageDiscoveryOrTimers(t, cleaner, docker)
		})
	}
}

func assertNoImageDiscoveryOrTimers(t *testing.T, cleaner *Cleaner, docker *fakeDockerClient) {
	t.Helper()
	wantCalls := []string{"containers-list", "containers-prune", "server-version"}
	if !reflect.DeepEqual(docker.calls, wantCalls) {
		t.Fatalf("cleanup calls = %v, want %v", docker.calls, wantCalls)
	}
	if len(docker.imageRemoveCalls) != 0 || len(cleaner.firstSeenUnusedAt) != 0 {
		t.Fatalf("image removal calls = %v, timers = %v, want neither", docker.imageRemoveCalls, cleaner.firstSeenUnusedAt)
	}
}

func TestImageCleanupSupportsAPIsWithoutImageMounts(t *testing.T) {
	for _, apiVersion := range []string{"1.25", "1.39", "1.47"} {
		t.Run(apiVersion, func(t *testing.T) {
			docker := dockerWithUnusedImage()
			docker.serverAPIVersion = &apiVersion
			assertImagesDeleted(t, New(time.Hour, 0, docker), 1)
			assertRemovedReferences(t, docker, []string{imageOneID})
		})
	}
}

func TestImageCleanupRestartsGraceAfterServerVersionFailure(t *testing.T) {
	now := time.Date(2026, time.December, 3, 0, 0, 0, 0, time.UTC)
	docker := dockerWithUnusedImage()
	cleaner := New(time.Hour, time.Hour, docker)
	cleaner.now = func() time.Time { return now }
	assertImagesDeleted(t, cleaner, 0)

	now = now.Add(time.Hour)
	docker.calls = nil
	versionErr := errors.New("version lookup failed")
	docker.serverVersionErr = versionErr
	report, err := cleaner.Clean(context.Background())
	if !errors.Is(err, versionErr) || report.ImagesDeleted != 0 {
		t.Fatalf("Clean() report = %+v, error = %v", report, err)
	}
	assertNoImageDiscoveryOrTimers(t, cleaner, docker)

	docker.serverVersionErr = nil
	assertImagesDeleted(t, cleaner, 0)
	now = now.Add(time.Hour - time.Nanosecond)
	assertImagesDeleted(t, cleaner, 0)
	now = now.Add(time.Nanosecond)
	assertImagesDeleted(t, cleaner, 1)
}

func TestImageCleanupRechecksServerSupportAndRestartsGrace(t *testing.T) {
	now := time.Date(2026, time.December, 3, 0, 0, 0, 0, time.UTC)
	docker := dockerWithUnusedImage()
	cleaner := New(time.Hour, time.Hour, docker)
	cleaner.now = func() time.Time { return now }
	assertImagesDeleted(t, cleaner, 0)

	// An upgraded daemon can create image mounts even if a client pins API 1.47.
	now = now.Add(time.Hour)
	apiVersion := "1.48"
	docker.serverAPIVersion = &apiVersion
	docker.calls = nil
	report, err := cleaner.Clean(context.Background())
	if !errors.Is(err, ErrImageCleanupUnsupported) || report.ImagesDeleted != 0 {
		t.Fatalf("Clean() report = %+v, error = %v", report, err)
	}
	assertNoImageDiscoveryOrTimers(t, cleaner, docker)

	apiVersion = "1.47"
	assertImagesDeleted(t, cleaner, 0)
	now = now.Add(time.Hour - time.Nanosecond)
	assertImagesDeleted(t, cleaner, 0)
	now = now.Add(time.Nanosecond)
	assertImagesDeleted(t, cleaner, 1)
}
