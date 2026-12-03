package cleaner

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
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
