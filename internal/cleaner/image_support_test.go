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
)

const (
	testDigestReference      = "example/app@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	testOtherDigestReference = "example/other@sha256:2222222222222222222222222222222222222222222222222222222222222222"
)

func TestAPISupportsImageMounts(t *testing.T) {
	tests := []struct {
		version string
		want    bool
	}{
		{version: "1.25", want: false},
		{version: "1.47", want: false},
		{version: "1.48", want: true},
		{version: "1.100", want: true},
		{version: "2.0", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.version, func(t *testing.T) {
			got, err := apiSupportsImageMounts(tt.version)
			if err != nil {
				t.Fatalf("apiSupportsImageMounts() error = %v", err)
			}
			if got != tt.want {
				t.Fatalf("apiSupportsImageMounts() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestAPISupportsImageMountsRejectsInvalidVersions(t *testing.T) {
	for _, version := range []string{"", "unknown", "1", "1.47.0", "1.+47", "1.047", "1.-1", "0.99"} {
		t.Run(version, func(t *testing.T) {
			if _, err := apiSupportsImageMounts(version); err == nil {
				t.Fatalf("apiSupportsImageMounts(%q) error = nil", version)
			}
		})
	}
}

func TestImageCleanupUsesDigestReferenceWhenImageMountsAreSupported(t *testing.T) {
	apiVersion := "1.48"
	tests := []struct {
		name     string
		repoTags []string
	}{
		{name: "classic image store"},
		{name: "containerd image store", repoTags: []string{testDigestReference}},
		{name: "normalized digest reference", repoTags: []string{"docker.io/" + testDigestReference}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			docker := &fakeDockerClient{
				serverAPIVersion: &apiVersion,
				images: []image.Summary{{
					ID:          imageOneID,
					RepoTags:    tt.repoTags,
					RepoDigests: []string{testDigestReference},
				}},
				imageRemoveResponses: map[string][]image.DeleteResponse{
					testDigestReference: {{Deleted: imageOneID}},
				},
			}

			report, err := New(time.Hour, 0, docker).Clean(context.Background())
			if err != nil {
				t.Fatalf("Clean() error = %v", err)
			}
			if report.ImagesDeleted != 1 {
				t.Fatalf("Clean() ImagesDeleted = %d, want 1", report.ImagesDeleted)
			}
			wantCalls := []string{
				"containers-list",
				"containers-prune",
				"server-version",
				"containers-list",
				"images-list",
				"image-remove:" + testDigestReference,
			}
			if !reflect.DeepEqual(docker.calls, wantCalls) {
				t.Fatalf("cleanup calls = %v, want %v", docker.calls, wantCalls)
			}
			for _, call := range docker.imageRemoveCalls {
				if call.options.Force || call.options.PruneChildren {
					t.Fatalf("ImageRemove() options = %#v, want no forced deletion or parent pruning", call.options)
				}
			}
		})
	}
}

func TestImageCleanupSkipsUnsafeReferencesWhenImageMountsAreSupported(t *testing.T) {
	apiVersion := "1.48"
	tests := []struct {
		name  string
		image image.Summary
	}{
		{name: "dangling", image: image.Summary{ID: imageOneID}},
		{name: "tag only", image: image.Summary{ID: imageOneID, RepoTags: []string{"example/app:old"}}},
		{
			name: "tag and digest",
			image: image.Summary{
				ID:          imageOneID,
				RepoTags:    []string{"example/app:old"},
				RepoDigests: []string{testDigestReference},
			},
		},
		{
			name: "containerd digest and mutable tag",
			image: image.Summary{
				ID:          imageOneID,
				RepoTags:    []string{testDigestReference, "example/app:old"},
				RepoDigests: []string{testDigestReference},
			},
		},
		{
			name: "different digest in RepoTags",
			image: image.Summary{
				ID:          imageOneID,
				RepoTags:    []string{testOtherDigestReference},
				RepoDigests: []string{testDigestReference},
			},
		},
		{
			name: "same digest in another repository",
			image: image.Summary{
				ID:          imageOneID,
				RepoTags:    []string{strings.Replace(testDigestReference, "example/app", "example/other", 1)},
				RepoDigests: []string{testDigestReference},
			},
		},
		{
			name: "invalid reference in RepoTags",
			image: image.Summary{
				ID:          imageOneID,
				RepoTags:    []string{"<none>:<none>"},
				RepoDigests: []string{testDigestReference},
			},
		},
		{
			name: "multiple digests",
			image: image.Summary{
				ID:          imageOneID,
				RepoDigests: []string{testDigestReference, testOtherDigestReference},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			docker := &fakeDockerClient{
				serverAPIVersion: &apiVersion,
				images:           []image.Summary{tt.image},
			}
			cleaner := New(time.Hour, 0, docker)

			report, err := cleaner.Clean(context.Background())
			if err != nil {
				t.Fatalf("Clean() error = %v", err)
			}
			if report.ImagesDeleted != 0 || len(docker.imageRemoveCalls) != 0 {
				t.Fatalf("Clean() report = %+v, removal calls = %v", report, docker.imageRemoveCalls)
			}
			if len(cleaner.firstSeenUnusedAt) != 0 {
				t.Fatalf("tracked images = %v, want none", cleaner.firstSeenUnusedAt)
			}
		})
	}
}

func TestImageCleanupUsesImageIDBeforeImageMountAPI(t *testing.T) {
	apiVersion := "1.47"
	docker := dockerWithUnusedImage()
	docker.serverAPIVersion = &apiVersion

	assertImagesDeleted(t, New(time.Hour, 0, docker), 1)
	assertRemovedReferences(t, docker, []string{imageOneID})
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
	if len(cleaner.firstSeenUnusedAt) != 0 {
		t.Fatalf("tracked images = %v, want none", cleaner.firstSeenUnusedAt)
	}

	docker.serverVersionErr = nil
	assertImagesDeleted(t, cleaner, 0)
	now = now.Add(time.Hour - time.Nanosecond)
	assertImagesDeleted(t, cleaner, 0)
	now = now.Add(time.Nanosecond)
	assertImagesDeleted(t, cleaner, 1)
}

func TestImageCleanupRestartsGraceWhenCandidateBecomesUnsafe(t *testing.T) {
	now := time.Date(2026, time.December, 3, 0, 0, 0, 0, time.UTC)
	docker := dockerWithUnusedImage()
	cleaner := New(time.Hour, time.Hour, docker)
	cleaner.now = func() time.Time { return now }
	assertImagesDeleted(t, cleaner, 0)

	now = now.Add(time.Hour)
	apiVersion := "1.48"
	docker.serverAPIVersion = &apiVersion
	report, err := cleaner.Clean(context.Background())
	if err != nil || report.ImagesDeleted != 0 {
		t.Fatalf("Clean() report = %+v, error = %v", report, err)
	}
	if len(cleaner.firstSeenUnusedAt) != 0 {
		t.Fatalf("tracked images = %v, want none", cleaner.firstSeenUnusedAt)
	}

	apiVersion = "1.47"
	assertImagesDeleted(t, cleaner, 0)
	now = now.Add(time.Hour - time.Nanosecond)
	assertImagesDeleted(t, cleaner, 0)
	now = now.Add(time.Nanosecond)
	assertImagesDeleted(t, cleaner, 1)
}

func TestImageCleanupInvalidServerVersionFailsClosed(t *testing.T) {
	apiVersion := "invalid"
	docker := dockerWithUnusedImage()
	docker.serverAPIVersion = &apiVersion

	_, err := New(time.Hour, 0, docker).Clean(context.Background())
	if err == nil || !strings.Contains(err.Error(), "invalid Docker API version") {
		t.Fatalf("Clean() error = %v, want invalid Docker API version", err)
	}
}

func TestImageCleanupStillReportsContainerCleanupWhenVersionIsInvalid(t *testing.T) {
	apiVersion := "invalid"
	docker := dockerWithUnusedImage()
	docker.serverAPIVersion = &apiVersion
	docker.containers = []container.Summary{{ID: "job", ImageID: imageTwoID}}
	docker.containerPruneReport = container.PruneReport{ContainersDeleted: []string{"job"}, SpaceReclaimed: 123}

	report, err := New(time.Hour, 0, docker).Clean(context.Background())
	if err == nil {
		t.Fatal("Clean() error = nil")
	}
	want := Report{ContainersDeleted: 1, ContainersReclaimedBytes: 123}
	if report != want {
		t.Fatalf("Clean() report = %+v, want %+v", report, want)
	}
}
