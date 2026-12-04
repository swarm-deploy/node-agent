package cleaner

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/errdefs"
)

func TestImageCleanupDoesNotFollowMovedTag(t *testing.T) {
	start := time.Date(2026, time.December, 3, 0, 0, 0, 0, time.UTC)
	now := start
	docker := &retaggingDockerClient{
		fakeDockerClient: dockerWithUnusedImage(),
		tagImageID:       imageOneID,
	}
	docker.imageRemoveResponses[imageOneID] = []image.DeleteResponse{{Deleted: imageOneID}}
	docker.imageRemoveResponses[imageTwoID] = []image.DeleteResponse{{Deleted: imageTwoID}}
	cleaner := New(4*time.Hour, 24*time.Hour, docker)
	cleaner.now = func() time.Time { return now }
	assertImagesDeleted(t, cleaner, 0)

	// A pull moves the tag to a new image after the eligible image is listed.
	now = start.Add(24 * time.Hour)
	docker.retagAfterList = true
	report, err := cleaner.Clean(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(docker.deletedImageIDs, []string{imageOneID}) {
		t.Fatalf("deleted image IDs = %v, want only the original candidate %s", docker.deletedImageIDs, imageOneID)
	}
	if report.ImagesDeleted != 1 {
		t.Fatalf("ImagesDeleted = %d, want 1", report.ImagesDeleted)
	}
}

func TestImageCleanupRestartsGraceAfterDiscoveryError(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*fakeDockerClient, error)
	}{
		{
			name: "container list fails",
			configure: func(docker *fakeDockerClient, err error) {
				docker.containerListErr = err
			},
		},
		{
			name: "container list fails after prune",
			configure: func(docker *fakeDockerClient, err error) {
				docker.afterContainerPrune = func() { docker.containerListErr = err }
			},
		},
		{
			name: "image list fails after observing use",
			configure: func(docker *fakeDockerClient, err error) {
				docker.containers = []container.Summary{{ImageID: imageOneID, State: container.StateRunning}}
				docker.imageListErr = err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start := time.Date(2026, time.December, 3, 0, 0, 0, 0, time.UTC)
			now := start
			docker := dockerWithUnusedImage()
			cleaner := New(4*time.Hour, 24*time.Hour, docker)
			cleaner.now = func() time.Time { return now }
			assertImagesDeleted(t, cleaner, 0)

			now = start.Add(20 * time.Hour)
			discoveryErr := errors.New("temporary discovery failure")
			tt.configure(docker, discoveryErr)
			if _, err := cleaner.Clean(context.Background()); !errors.Is(err, discoveryErr) {
				t.Fatalf("Clean() error = %v, want discovery error", err)
			}
			if len(docker.imageRemoveCalls) != 0 {
				t.Fatal("image removal attempted after discovery error")
			}

			// Successful discovery must start a full new grace period.
			now = start.Add(24 * time.Hour)
			docker.containers = nil
			docker.afterContainerPrune = nil
			docker.containerListErr = nil
			docker.imageListErr = nil
			assertImagesDeleted(t, cleaner, 0)
			now = start.Add(47 * time.Hour)
			assertImagesDeleted(t, cleaner, 0)
			if len(docker.imageRemoveCalls) != 0 {
				t.Fatal("image removed before the restarted grace period elapsed")
			}
			now = start.Add(48 * time.Hour)
			assertImagesDeleted(t, cleaner, 1)
		})
	}
}

func TestImageCleanupRestartsGraceAfterPruningLastContainer(t *testing.T) {
	start := time.Now()
	now := start
	docker := dockerWithUnusedImage()
	cleaner := New(4*time.Hour, 24*time.Hour, docker)
	cleaner.now = func() time.Time { return now }
	assertImagesDeleted(t, cleaner, 0)

	now = start.Add(24 * time.Hour)
	docker.containers = []container.Summary{{ID: "job", State: container.StateExited, ImageID: imageOneID}}
	docker.containerPruneReport.ContainersDeleted = []string{"job"}
	report, err := cleaner.Clean(context.Background())
	if err != nil || report.ContainersDeleted != 1 || len(docker.containers) != 0 {
		t.Fatalf("pruning last container: report = %+v, remaining = %v, error = %v", report, docker.containers, err)
	}
	if len(docker.imageRemoveCalls) != 0 {
		t.Fatalf("removed image in the same pass as its last container: %v", docker.imageRemoveCalls)
	}

	now = start.Add(28 * time.Hour)
	assertImagesDeleted(t, cleaner, 0)
	now = start.Add(48 * time.Hour)
	assertImagesDeleted(t, cleaner, 0)
	now = start.Add(52 * time.Hour)
	assertImagesDeleted(t, cleaner, 1)
}

func TestImageCleanupRestartsOnlyAffectedGraceAfterRemovalError(t *testing.T) {
	for _, removeErr := range []error{
		errdefs.NotFound(errors.New("image disappeared")),
		errdefs.Conflict(errors.New("container started")),
	} {
		t.Run(removeErr.Error(), func(t *testing.T) {
			start := time.Now()
			now := start
			docker := dockerWithUnusedImage()
			cleaner := New(4*time.Hour, 24*time.Hour, docker)
			cleaner.now = func() time.Time { return now }
			assertImagesDeleted(t, cleaner, 0)

			now = start.Add(4 * time.Hour)
			docker.images = append(docker.images, image.Summary{ID: imageTwoID})
			docker.imageRemoveResponses[imageTwoID] = []image.DeleteResponse{{Deleted: imageTwoID}}
			assertImagesDeleted(t, cleaner, 0)

			now = start.Add(24 * time.Hour)
			delete(docker.imageRemoveResponses, imageOneID)
			docker.imageRemoveErrors = map[string]error{imageOneID: removeErr}
			report, err := cleaner.Clean(context.Background())
			if !errors.Is(err, removeErr) || report.ImagesDeleted != 0 {
				t.Fatalf("failed removal: report = %+v, error = %v", report, err)
			}

			now = start.Add(28 * time.Hour)
			docker.imageRemoveErrors = nil
			docker.imageRemoveResponses[imageOneID] = []image.DeleteResponse{{Deleted: imageOneID}}
			assertImagesDeleted(t, cleaner, 1)
			assertRemovedReferences(t, docker, []string{imageOneID, imageTwoID})

			docker.images = docker.images[:1]
			now = start.Add(48 * time.Hour)
			assertImagesDeleted(t, cleaner, 0)
			now = start.Add(52 * time.Hour)
			assertImagesDeleted(t, cleaner, 1)
		})
	}
}

func TestImageCleanupSkipsImagesWhenPruneReportsAnUnseenContainer(t *testing.T) {
	now := time.Now()
	docker := dockerWithUnusedImage()
	cleaner := New(time.Hour, 24*time.Hour, docker)
	cleaner.now = func() time.Time { return now }
	assertImagesDeleted(t, cleaner, 0)

	now = now.Add(24 * time.Hour)
	docker.containerPruneReport.ContainersDeleted = []string{"short-lived-job"}
	report, err := cleaner.Clean(context.Background())
	if err == nil || !strings.Contains(err.Error(), "short-lived-job") {
		t.Fatalf("expected an error identifying the unseen container, got %v", err)
	}
	if report.ContainersDeleted != 1 || len(docker.imageRemoveCalls) != 0 {
		t.Fatalf("pruned unseen container: report = %+v, image removal calls = %v", report, docker.imageRemoveCalls)
	}
	now = now.Add(time.Hour)
	assertImagesDeleted(t, cleaner, 0)
	now = now.Add(24 * time.Hour)
	assertImagesDeleted(t, cleaner, 1)
}

const mountedImageID = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestImageCleanupProtectsImageMountedDuringContainerPrune(t *testing.T) {
	for _, source := range []string{
		mountedImageID,
		strings.TrimPrefix(mountedImageID, "sha256:"),
		"example/assets:v1@" + mountedImageID,
	} {
		t.Run(source, func(t *testing.T) {
			docker := dockerWithUnusedImage()
			docker.images = append(docker.images, image.Summary{ID: mountedImageID}, image.Summary{ID: imageTwoID})
			docker.afterContainerPrune = func() {
				docker.containers = []container.Summary{{
					ID: "app", ImageID: imageTwoID, State: container.StateRunning,
					Mounts: []container.MountPoint{
						{Type: mount.TypeImage, Name: source, Source: "/var/lib/docker/rootfs/assets", Destination: "/assets"},
						{Type: mount.TypeVolume, Name: "app-data"},
					},
				}}
			}
			assertImagesDeleted(t, New(time.Hour, 0, docker), 1)
			assertRemovedReferences(t, docker, []string{imageOneID})
		})
	}
}

func TestImageCleanupRestartsGraceAfterUnresolvedMount(t *testing.T) {
	for _, source := range []string{"", "example/app:old", "example/assets@" + mountedImageID} {
		t.Run(source, func(t *testing.T) {
			start := time.Now()
			now := start
			docker := dockerWithUnusedImage()
			// A tag can move, and a repository manifest digest can differ from the mounted local image ID.
			docker.images[0].RepoDigests = []string{"example/assets@" + mountedImageID}
			cleaner := New(4*time.Hour, 24*time.Hour, docker)
			cleaner.now = func() time.Time { return now }
			assertImagesDeleted(t, cleaner, 0)

			now = start.Add(24 * time.Hour)
			docker.containers = []container.Summary{{
				ID: "job", ImageID: imageTwoID, State: container.StateExited,
				Mounts: []container.MountPoint{{Type: mount.TypeImage, Name: source, Destination: "/assets"}},
			}}
			docker.containerPruneReport.ContainersDeleted = []string{"job"}
			report, err := cleaner.Clean(context.Background())
			if err == nil || !strings.Contains(err.Error(), "job") || !strings.Contains(err.Error(), "/assets") {
				t.Fatalf("expected an error identifying the unresolved mount, got %v", err)
			}
			if report.ContainersDeleted != 1 || len(docker.imageRemoveCalls) != 0 {
				t.Fatalf("unresolved mount: report = %+v, image removal calls = %v", report, docker.imageRemoveCalls)
			}

			now = start.Add(28 * time.Hour)
			assertImagesDeleted(t, cleaner, 0)
			now = start.Add(52 * time.Hour)
			assertImagesDeleted(t, cleaner, 1)
		})
	}
}

func TestImageCleanupSkipsReferenceConflictAndContinues(t *testing.T) {
	conflictErr := errdefs.Conflict(errors.New("image is referenced in multiple repositories"))
	docker := &fakeDockerClient{
		images: []image.Summary{
			{
				ID:          imageOneID,
				RepoTags:    []string{"example/app:old", "example/app:legacy"},
				RepoDigests: []string{"example/app@sha256:manifest"},
			},
			{ID: imageTwoID, RepoTags: []string{"example/other:old"}},
		},
		imageRemoveErrors: map[string]error{imageOneID: conflictErr},
		imageRemoveResponses: map[string][]image.DeleteResponse{
			imageTwoID: {{Deleted: imageTwoID}},
		},
	}
	cleaner := New(time.Hour, 0, docker)

	report, err := cleaner.Clean(context.Background())
	if !errors.Is(err, conflictErr) {
		t.Fatalf("Clean() error = %v, want conflict", err)
	}
	if report.ImagesDeleted != 1 {
		t.Fatalf("ImagesDeleted = %d, want only the other candidate counted", report.ImagesDeleted)
	}
	assertRemovedReferences(t, docker, []string{imageOneID, imageTwoID})
	for _, call := range docker.imageRemoveCalls {
		if call.options.Force || call.options.PruneChildren {
			t.Fatalf("ImageRemove() options = %#v, want no forced deletion or parent pruning", call.options)
		}
	}
}

// Models Docker resolving a tag at deletion time, independently of ImageList.
type retaggingDockerClient struct {
	*fakeDockerClient
	retagAfterList  bool
	tagImageID      string
	deletedImageIDs []string
}

func (c *retaggingDockerClient) ImageList(ctx context.Context, options image.ListOptions) ([]image.Summary, error) {
	images, err := c.fakeDockerClient.ImageList(ctx, options)
	if c.retagAfterList {
		c.tagImageID = imageTwoID
	}
	return images, err
}

func (c *retaggingDockerClient) ImageRemove(
	ctx context.Context,
	reference string,
	options image.RemoveOptions,
) ([]image.DeleteResponse, error) {
	if reference == "example/app:old" {
		reference = c.tagImageID
	}
	response, err := c.fakeDockerClient.ImageRemove(ctx, reference, options)
	for _, item := range response {
		if item.Deleted != "" {
			c.deletedImageIDs = append(c.deletedImageIDs, item.Deleted)
		}
	}
	return response, err
}
