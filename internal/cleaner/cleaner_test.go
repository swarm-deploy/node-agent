package cleaner

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/image"
)

func TestCleanerClean(t *testing.T) {
	docker := &fakeDockerClient{
		containerReport: container.PruneReport{
			ContainersDeleted: []string{"container-1", "container-2"},
			SpaceReclaimed:    1024,
		},
		imageReport: image.PruneReport{
			ImagesDeleted: []image.DeleteResponse{
				{Deleted: "image-1"},
				{Untagged: "image-2"},
				{Deleted: "image-2"},
			},
			SpaceReclaimed: 2048,
		},
	}

	report, err := New(time.Hour, docker).Clean(context.Background())
	if err != nil {
		t.Fatalf("Clean() error = %v", err)
	}

	wantReport := Report{
		ContainersDeleted:        2,
		ContainersReclaimedBytes: 1024,
		ImagesDeleted:            3,
		ImagesReclaimedBytes:     2048,
	}
	if !reflect.DeepEqual(report, wantReport) {
		t.Fatalf("Clean() report = %#v, want %#v", report, wantReport)
	}
	if !reflect.DeepEqual(docker.calls, []string{"containers", "images"}) {
		t.Fatalf("cleanup calls = %v, want containers followed by images", docker.calls)
	}
	if docker.containerFilters.Len() != 0 {
		t.Fatalf("container filters = %v, want no filters", docker.containerFilters)
	}
	if values := docker.imageFilters.Get("dangling"); !reflect.DeepEqual(values, []string{"false"}) {
		t.Fatalf("image dangling filter = %v, want [false]", values)
	}
}

func TestCleanerContinuesImagesAfterContainerError(t *testing.T) {
	containerErr := errors.New("container prune failed")
	docker := &fakeDockerClient{
		containerErr: containerErr,
		imageReport: image.PruneReport{
			ImagesDeleted:  []image.DeleteResponse{{Deleted: "image-1"}},
			SpaceReclaimed: 4096,
		},
	}

	report, err := New(time.Hour, docker).Clean(context.Background())
	if !errors.Is(err, containerErr) {
		t.Fatalf("Clean() error = %v, want container error", err)
	}
	if !reflect.DeepEqual(docker.calls, []string{"containers", "images"}) {
		t.Fatalf("cleanup calls = %v, want images attempted after containers", docker.calls)
	}
	wantReport := Report{ImagesDeleted: 1, ImagesReclaimedBytes: 4096}
	if !reflect.DeepEqual(report, wantReport) {
		t.Fatalf("Clean() report = %#v, want partial %#v", report, wantReport)
	}
}

func TestCleanerReturnsImageErrorAndContainerReport(t *testing.T) {
	imageErr := errors.New("image prune failed")
	docker := &fakeDockerClient{
		containerReport: container.PruneReport{
			ContainersDeleted: []string{"container-1"},
			SpaceReclaimed:    8192,
		},
		imageErr: imageErr,
	}

	report, err := New(time.Hour, docker).Clean(context.Background())
	if !errors.Is(err, imageErr) {
		t.Fatalf("Clean() error = %v, want image error", err)
	}
	wantReport := Report{ContainersDeleted: 1, ContainersReclaimedBytes: 8192}
	if !reflect.DeepEqual(report, wantReport) {
		t.Fatalf("Clean() report = %#v, want partial %#v", report, wantReport)
	}
}

func TestCleanerJoinsErrors(t *testing.T) {
	containerErr := errors.New("container prune failed")
	imageErr := errors.New("image prune failed")
	docker := &fakeDockerClient{
		containerErr: containerErr,
		imageErr:     imageErr,
	}

	report, err := New(time.Hour, docker).Clean(context.Background())
	if !errors.Is(err, containerErr) || !errors.Is(err, imageErr) {
		t.Fatalf("Clean() error = %v, want joined container and image errors", err)
	}
	if report != (Report{}) {
		t.Fatalf("Clean() report = %#v, want empty report", report)
	}
}

func TestCleanerRunStopsAfterContextCancellation(t *testing.T) {
	docker := &fakeDockerClient{}
	cleaner := New(time.Hour, docker)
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
	cleaner := New(0, &fakeDockerClient{})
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
		containerErr: errors.New("container prune failed"),
		imageErr:     errors.New("image prune failed"),
	}
	cleaner := New(time.Hour, docker)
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

type fakeDockerClient struct {
	mu sync.Mutex

	containerReport  container.PruneReport
	containerErr     error
	containerFilters filters.Args
	imageReport      image.PruneReport
	imageErr         error
	imageFilters     filters.Args
	calls            []string
}

func (c *fakeDockerClient) ContainersPrune(
	_ context.Context,
	pruneFilters filters.Args,
) (container.PruneReport, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "containers")
	c.containerFilters = pruneFilters
	return c.containerReport, c.containerErr
}

func (c *fakeDockerClient) ImagesPrune(
	_ context.Context,
	pruneFilters filters.Args,
) (image.PruneReport, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "images")
	c.imageFilters = pruneFilters
	return c.imageReport, c.imageErr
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
