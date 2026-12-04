package cleaner

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/docker/docker/api/types"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/image"
)

const (
	imageOneID = "sha256:image-one"
	imageTwoID = "sha256:image-two"
)

func TestCleanerClean(t *testing.T) {
	docker := &fakeDockerClient{
		containerPruneReport: container.PruneReport{
			ContainersDeleted: []string{"container-1", "container-2"},
			SpaceReclaimed:    1024,
		},
		containers: []container.Summary{{ID: "container-1", ImageID: imageTwoID}, {ID: "container-2", ImageID: imageTwoID}},
		images:     []image.Summary{{ID: imageOneID, RepoTags: []string{"example/app:old"}}},
		imageRemoveResponses: map[string][]image.DeleteResponse{
			imageOneID: {{Deleted: imageOneID}, {Deleted: "sha256:parent-layer"}},
		},
	}

	report, err := New(time.Hour, 0, docker).Clean(context.Background())
	if err != nil {
		t.Fatalf("Clean() error = %v", err)
	}

	wantReport := Report{
		ContainersDeleted:        2,
		ContainersReclaimedBytes: 1024,
		ImagesDeleted:            1,
		ImagesReclaimedBytes:     0,
	}
	if !reflect.DeepEqual(report, wantReport) {
		t.Fatalf("Clean() report = %#v, want %#v", report, wantReport)
	}
	wantCalls := []string{
		"containers-list",
		"containers-prune",
		"server-version",
		"containers-list",
		"images-list",
		"image-remove:" + imageOneID,
	}
	if !reflect.DeepEqual(docker.calls, wantCalls) {
		t.Fatalf("cleanup calls = %v, want %v", docker.calls, wantCalls)
	}
	if docker.containerPruneFilters.Len() != 0 {
		t.Fatalf("container filters = %v, want no filters", docker.containerPruneFilters)
	}
	if !docker.containerListOptions.All {
		t.Fatal("ContainerList() All = false, want true")
	}
	if !docker.imageListOptions.All {
		t.Fatal("ImageList() All = false, want true")
	}
}

func TestCleanerSkipsImagesAndRestartsGraceAfterContainerPruneError(t *testing.T) {
	start := time.Date(2026, time.December, 4, 0, 0, 0, 0, time.UTC)
	now := start
	containerErr := errors.New("container prune failed")
	docker := dockerWithUnusedImage()
	cleaner := New(time.Hour, 24*time.Hour, docker)
	cleaner.now = func() time.Time { return now }
	assertImagesDeleted(t, cleaner, 0)

	now = start.Add(24 * time.Hour)
	docker.containerPruneErr = containerErr
	docker.calls = nil
	report, err := cleaner.Clean(context.Background())
	if !errors.Is(err, containerErr) {
		t.Fatalf("Clean() error = %v, want container error", err)
	}
	if report.ImagesDeleted != 0 {
		t.Fatalf("Clean() ImagesDeleted = %d, want 0", report.ImagesDeleted)
	}
	if len(docker.imageRemoveCalls) != 0 {
		t.Fatalf("ImageRemove() calls = %d, want 0", len(docker.imageRemoveCalls))
	}
	if len(cleaner.firstSeenUnusedAt) != 0 {
		t.Fatalf("tracked images = %v, want none", cleaner.firstSeenUnusedAt)
	}
	if !reflect.DeepEqual(docker.calls, []string{"containers-list", "containers-prune"}) {
		t.Fatalf("cleanup calls = %v, want only container list and prune", docker.calls)
	}

	docker.containerPruneErr = nil
	assertImagesDeleted(t, cleaner, 0)
	now = start.Add(48 * time.Hour)
	assertImagesDeleted(t, cleaner, 1)
}

func TestCleanerReturnsImageDiscoveryErrorAndContainerReport(t *testing.T) {
	imageErr := errors.New("image list failed")
	docker := &fakeDockerClient{
		containerPruneReport: container.PruneReport{
			ContainersDeleted: []string{"container-1"},
			SpaceReclaimed:    8192,
		},
		containers:   []container.Summary{{ID: "container-1", ImageID: imageOneID}},
		imageListErr: imageErr,
	}

	report, err := New(time.Hour, time.Hour, docker).Clean(context.Background())
	if !errors.Is(err, imageErr) {
		t.Fatalf("Clean() error = %v, want image error", err)
	}
	wantReport := Report{ContainersDeleted: 1, ContainersReclaimedBytes: 8192}
	if !reflect.DeepEqual(report, wantReport) {
		t.Fatalf("Clean() report = %#v, want partial %#v", report, wantReport)
	}
}

func TestCleanerJoinsContainerAndImageErrors(t *testing.T) {
	containerErr := errors.New("container prune failed")
	imageErr := errors.New("container list failed")
	docker := &fakeDockerClient{
		containerPruneErr: containerErr,
		containerListErr:  imageErr,
	}

	report, err := New(time.Hour, time.Hour, docker).Clean(context.Background())
	if !errors.Is(err, containerErr) || !errors.Is(err, imageErr) {
		t.Fatalf("Clean() error = %v, want joined container and image errors", err)
	}
	if report != (Report{}) {
		t.Fatalf("Clean() report = %#v, want empty report", report)
	}
}

func TestImageCleanupWaitsForGracePeriod(t *testing.T) {
	start := time.Date(2026, time.December, 3, 10, 0, 0, 0, time.UTC)
	now := start
	docker := dockerWithUnusedImage()
	cleaner := New(time.Hour, 24*time.Hour, docker)
	cleaner.now = func() time.Time { return now }

	assertImagesDeleted(t, cleaner, 0)
	if len(docker.imageRemoveCalls) != 0 {
		t.Fatal("image removed on first observation")
	}

	now = start.Add(23 * time.Hour)
	assertImagesDeleted(t, cleaner, 0)
	if len(docker.imageRemoveCalls) != 0 {
		t.Fatal("image removed before grace period elapsed")
	}

	now = start.Add(24 * time.Hour)
	assertImagesDeleted(t, cleaner, 1)
	if len(docker.imageRemoveCalls) != 1 {
		t.Fatalf("ImageRemove() calls = %d, want 1", len(docker.imageRemoveCalls))
	}
}

func TestImageCleanupZeroGracePeriodRemovesOnFirstObservation(t *testing.T) {
	docker := dockerWithUnusedImage()

	assertImagesDeleted(t, New(time.Hour, 0, docker), 1)
}

func TestImageCleanupKeepsImagesUsedByAnyContainer(t *testing.T) {
	tests := []struct {
		name  string
		state container.ContainerState
	}{
		{name: "running", state: container.StateRunning},
		{name: "stopped", state: container.StateExited},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			docker := dockerWithUnusedImage()
			docker.containers = []container.Summary{{ImageID: imageOneID, State: tt.state}}
			cleaner := New(time.Hour, 0, docker)

			assertImagesDeleted(t, cleaner, 0)
			if len(cleaner.firstSeenUnusedAt) != 0 {
				t.Fatalf("tracked images = %v, want none", cleaner.firstSeenUnusedAt)
			}
			if len(docker.imageRemoveCalls) != 0 {
				t.Fatal("used image was removed")
			}
		})
	}
}

func TestImageCleanupResetsGracePeriodWhenImageBecomesUsed(t *testing.T) {
	start := time.Date(2026, time.December, 3, 10, 0, 0, 0, time.UTC)
	now := start
	docker := dockerWithUnusedImage()
	cleaner := New(time.Hour, 2*time.Hour, docker)
	cleaner.now = func() time.Time { return now }

	assertImagesDeleted(t, cleaner, 0)
	now = start.Add(time.Hour)
	docker.containers = []container.Summary{{ImageID: imageOneID}}
	assertImagesDeleted(t, cleaner, 0)
	if len(cleaner.firstSeenUnusedAt) != 0 {
		t.Fatal("used image retained its unused timer")
	}

	now = start.Add(3 * time.Hour)
	docker.containers = nil
	assertImagesDeleted(t, cleaner, 0)
	now = start.Add(4*time.Hour + 59*time.Minute)
	assertImagesDeleted(t, cleaner, 0)
	now = start.Add(5 * time.Hour)
	assertImagesDeleted(t, cleaner, 1)
}

func TestNewCleanerDoesNotInheritTrackingState(t *testing.T) {
	start := time.Date(2026, time.December, 3, 10, 0, 0, 0, time.UTC)
	docker := dockerWithUnusedImage()
	first := New(time.Hour, time.Hour, docker)
	first.now = func() time.Time { return start }
	assertImagesDeleted(t, first, 0)

	second := New(time.Hour, time.Hour, docker)
	second.now = func() time.Time { return start.Add(2 * time.Hour) }
	assertImagesDeleted(t, second, 0)
	if len(docker.imageRemoveCalls) != 0 {
		t.Fatal("new cleaner inherited tracking state")
	}
}

func TestImageCleanupDropsDisappearedImagesFromTracking(t *testing.T) {
	docker := dockerWithUnusedImage()
	cleaner := New(time.Hour, time.Hour, docker)
	assertImagesDeleted(t, cleaner, 0)

	docker.images = nil
	assertImagesDeleted(t, cleaner, 0)
	if len(cleaner.firstSeenUnusedAt) != 0 {
		t.Fatalf("tracked images = %v, want none", cleaner.firstSeenUnusedAt)
	}
}

func TestImageCleanupDefersParentUntilChildIsGone(t *testing.T) {
	docker := &fakeDockerClient{
		images: []image.Summary{
			{ID: imageOneID, RepoTags: []string{"example/parent:old"}},
			{ID: imageTwoID, ParentID: imageOneID, RepoTags: []string{"example/child:old"}},
		},
		imageRemoveResponses: map[string][]image.DeleteResponse{
			imageOneID: {{Deleted: imageOneID}},
			imageTwoID: {{Deleted: imageTwoID}},
		},
	}
	cleaner := New(time.Hour, 0, docker)

	assertImagesDeleted(t, cleaner, 1)
	assertRemovedReferences(t, docker, []string{imageTwoID})

	docker.images = []image.Summary{{ID: imageOneID, RepoTags: []string{"example/parent:old"}}}
	assertImagesDeleted(t, cleaner, 1)
	assertRemovedReferences(t, docker, []string{imageTwoID, imageOneID})
}

func TestImageCleanupUsesImmutableIDAndSafeOptions(t *testing.T) {
	tests := []struct {
		name  string
		image image.Summary
	}{
		{
			name:  "one tag",
			image: image.Summary{ID: imageOneID, RepoTags: []string{"example/app:old"}},
		},
		{
			name: "digest only",
			image: image.Summary{
				ID:          imageOneID,
				RepoTags:    []string{"", "<none>:<none>"},
				RepoDigests: []string{"example/app@sha256:manifest"},
			},
		},
		{
			name: "fully untagged",
			image: image.Summary{
				ID:          imageOneID,
				RepoTags:    []string{"<none>:<none>"},
				RepoDigests: []string{"<none>@<none>"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			docker := &fakeDockerClient{
				images: []image.Summary{tt.image},
				imageRemoveResponses: map[string][]image.DeleteResponse{
					imageOneID: {{Deleted: imageOneID}},
				},
			}

			assertImagesDeleted(t, New(time.Hour, 0, docker), 1)
			assertRemovedReferences(t, docker, []string{imageOneID})
			for _, call := range docker.imageRemoveCalls {
				if call.options.Force {
					t.Fatal("ImageRemove() Force = true, want false")
				}
				if call.options.PruneChildren {
					t.Fatal("ImageRemove() PruneChildren = true, want false")
				}
			}
		})
	}
}

func TestImageCleanupFailsClosedOnDiscoveryErrors(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*fakeDockerClient, error)
	}{
		{
			name: "container list",
			configure: func(docker *fakeDockerClient, err error) {
				docker.containerListErr = err
			},
		},
		{
			name: "image list",
			configure: func(docker *fakeDockerClient, err error) {
				docker.imageListErr = err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			discoveryErr := errors.New("discovery failed")
			docker := dockerWithUnusedImage()
			tt.configure(docker, discoveryErr)

			_, err := New(time.Hour, 0, docker).Clean(context.Background())
			if !errors.Is(err, discoveryErr) {
				t.Fatalf("Clean() error = %v, want discovery error", err)
			}
			if len(docker.imageRemoveCalls) != 0 {
				t.Fatal("image removal attempted after discovery error")
			}
		})
	}
}

func TestImageCleanupContinuesAndJoinsRemovalErrors(t *testing.T) {
	firstErr := errors.New("first removal failed")
	secondErr := errors.New("second removal failed")
	docker := &fakeDockerClient{
		images: []image.Summary{
			{ID: imageOneID, RepoTags: []string{"example/one:old"}},
			{ID: imageTwoID, RepoTags: []string{"example/two:old"}},
		},
		imageRemoveErrors: map[string]error{
			imageOneID: firstErr,
			imageTwoID: secondErr,
		},
	}
	cleaner := New(time.Hour, 0, docker)

	report, err := cleaner.Clean(context.Background())
	if !errors.Is(err, firstErr) || !errors.Is(err, secondErr) {
		t.Fatalf("Clean() error = %v, want both removal errors", err)
	}
	if report.ImagesDeleted != 0 {
		t.Fatalf("ImagesDeleted = %d, want 0", report.ImagesDeleted)
	}
	assertRemovedReferences(t, docker, []string{imageOneID, imageTwoID})
	if len(cleaner.firstSeenUnusedAt) != 2 {
		t.Fatalf("tracked images = %v, want both failed candidates", cleaner.firstSeenUnusedAt)
	}
	if !strings.Contains(err.Error(), imageOneID) || !strings.Contains(err.Error(), imageTwoID) {
		t.Fatalf("error %q does not identify both images", err)
	}
}

func TestImageCleanupCountsOnlyCandidateDeletionOnce(t *testing.T) {
	tests := []struct {
		name     string
		response []image.DeleteResponse
		want     int
	}{
		{
			name:     "untagged only",
			response: []image.DeleteResponse{{Untagged: "example/app:old"}},
			want:     0,
		},
		{
			name: "candidate and layers deleted",
			response: []image.DeleteResponse{
				{Deleted: imageOneID},
				{Deleted: "sha256:parent-layer-one"},
				{Deleted: "sha256:parent-layer-two"},
			},
			want: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			docker := &fakeDockerClient{
				images: []image.Summary{{ID: imageOneID, RepoTags: []string{"example/app:old"}}},
				imageRemoveResponses: map[string][]image.DeleteResponse{
					imageOneID: tt.response,
				},
			}

			assertImagesDeleted(t, New(time.Hour, 0, docker), tt.want)
		})
	}
}

func TestCleanerRunStopsAfterContextCancellation(t *testing.T) {
	docker := &fakeDockerClient{}
	cleaner := New(time.Hour, time.Hour, docker)
	ft := newFakeTicker()
	created := make(chan struct{})
	cleaner.newTicker = func(time.Duration) ticker {
		close(created)
		return ft
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		cleaner.Run(ctx, nil)
		close(done)
	}()

	<-created
	if calls := docker.callCount(); calls != 0 {
		t.Fatalf("cleanup calls before first tick = %d, want 0", calls)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run() did not exit after context cancellation")
	}
	if !ft.isStopped() {
		t.Fatal("Run() did not stop ticker")
	}
}

func TestCleanerRunDisabled(t *testing.T) {
	cleaner := New(0, time.Hour, &fakeDockerClient{})
	tickerCreated := false
	cleaner.newTicker = func(time.Duration) ticker {
		tickerCreated = true
		return newFakeTicker()
	}

	cleaner.Run(context.Background(), nil)

	if tickerCreated {
		t.Fatal("Run() created ticker for disabled cleaner")
	}
}

func TestCleanerRunContinuesAfterCleanupError(t *testing.T) {
	docker := &fakeDockerClient{
		containerPruneErr: errors.New("container prune failed"),
		containerListErr:  errors.New("container list failed"),
	}
	cleaner := New(time.Hour, time.Hour, docker)
	ft := newFakeTicker()
	ft.ch = make(chan time.Time, 2)
	cleaner.newTicker = func(time.Duration) ticker { return ft }

	recorded := make(chan Report, 2)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		cleaner.Run(ctx, func(report Report) { recorded <- report })
		close(done)
	}()

	ft.ch <- time.Now()
	ft.ch <- time.Now()
	for range 2 {
		select {
		case <-recorded:
		case <-time.After(time.Second):
			t.Fatal("Run() stopped scheduling after a cleanup error")
		}
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run() did not exit after context cancellation")
	}
}

func assertImagesDeleted(t *testing.T, cleaner *Cleaner, want int) {
	t.Helper()
	report, err := cleaner.Clean(context.Background())
	if err != nil {
		t.Fatalf("Clean() error = %v", err)
	}
	if report.ImagesDeleted != want {
		t.Fatalf("Clean() ImagesDeleted = %d, want %d", report.ImagesDeleted, want)
	}
	if report.ImagesReclaimedBytes != 0 {
		t.Fatalf("Clean() ImagesReclaimedBytes = %d, want 0", report.ImagesReclaimedBytes)
	}
}

func assertRemovedReferences(t *testing.T, docker *fakeDockerClient, want []string) {
	t.Helper()
	got := make([]string, 0, len(docker.imageRemoveCalls))
	for _, call := range docker.imageRemoveCalls {
		got = append(got, call.reference)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("removed references = %v, want %v", got, want)
	}
}

func dockerWithUnusedImage() *fakeDockerClient {
	return &fakeDockerClient{
		images: []image.Summary{{ID: imageOneID, RepoTags: []string{"example/app:old"}}},
		imageRemoveResponses: map[string][]image.DeleteResponse{
			imageOneID: {{Deleted: imageOneID}},
		},
	}
}

type imageRemoveCall struct {
	reference string
	options   image.RemoveOptions
}

type fakeDockerClient struct {
	mu sync.Mutex

	serverAPIVersion *string
	serverVersionErr error

	containerPruneReport  container.PruneReport
	containerPruneErr     error
	containerPruneFilters filters.Args
	afterContainerPrune   func()
	containers            []container.Summary
	containerListErr      error
	containerListOptions  container.ListOptions
	images                []image.Summary
	imageListErr          error
	imageListOptions      image.ListOptions
	imageRemoveResponses  map[string][]image.DeleteResponse
	imageRemoveErrors     map[string]error
	imageRemoveCalls      []imageRemoveCall
	calls                 []string
}

func (c *fakeDockerClient) ServerVersion(_ context.Context) (types.Version, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "server-version")
	apiVersion := "1.47"
	if c.serverAPIVersion != nil {
		apiVersion = *c.serverAPIVersion
	}
	return types.Version{APIVersion: apiVersion}, c.serverVersionErr
}

func (c *fakeDockerClient) ContainersPrune(
	_ context.Context,
	pruneFilters filters.Args,
) (container.PruneReport, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "containers-prune")
	c.containerPruneFilters = pruneFilters
	report := c.containerPruneReport
	if c.containerPruneErr == nil {
		c.containers = slices.DeleteFunc(c.containers, func(ctr container.Summary) bool {
			return slices.Contains(report.ContainersDeleted, ctr.ID)
		})
		c.containerPruneReport = container.PruneReport{}
		if c.afterContainerPrune != nil {
			c.afterContainerPrune()
		}
	}
	return report, c.containerPruneErr
}

func (c *fakeDockerClient) ContainerList(
	_ context.Context,
	options container.ListOptions,
) ([]container.Summary, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "containers-list")
	c.containerListOptions = options
	return slices.Clone(c.containers), c.containerListErr
}

func (c *fakeDockerClient) ImageList(
	_ context.Context,
	options image.ListOptions,
) ([]image.Summary, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "images-list")
	c.imageListOptions = options
	return c.images, c.imageListErr
}

func (c *fakeDockerClient) ImageRemove(
	_ context.Context,
	reference string,
	options image.RemoveOptions,
) ([]image.DeleteResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "image-remove:"+reference)
	c.imageRemoveCalls = append(c.imageRemoveCalls, imageRemoveCall{
		reference: reference,
		options:   options,
	})
	return c.imageRemoveResponses[reference], c.imageRemoveErrors[reference]
}

func (c *fakeDockerClient) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.calls)
}

type fakeTicker struct {
	ch chan time.Time

	mu      sync.Mutex
	stopped bool
}

func newFakeTicker() *fakeTicker {
	return &fakeTicker{ch: make(chan time.Time)}
}

func (t *fakeTicker) Chan() <-chan time.Time {
	return t.ch
}

func (t *fakeTicker) Stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stopped = true
}

func (t *fakeTicker) isStopped() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.stopped
}
