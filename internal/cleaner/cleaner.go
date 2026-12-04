package cleaner

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/docker/docker/api/types"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/image"
)

type dockerClient interface {
	ServerVersion(context.Context) (types.Version, error)
	ContainersPrune(context.Context, filters.Args) (container.PruneReport, error)
	ContainerList(context.Context, container.ListOptions) ([]container.Summary, error)
	ImageList(context.Context, image.ListOptions) ([]image.Summary, error)
	ImageRemove(context.Context, string, image.RemoveOptions) ([]image.DeleteResponse, error)
}

type ticker interface {
	Chan() <-chan time.Time
	Stop()
}

type timeTicker struct {
	*time.Ticker
}

func (t timeTicker) Chan() <-chan time.Time {
	return t.C
}

// Cleaner removes unused Docker containers and images.
type Cleaner struct {
	docker                 dockerClient
	interval               time.Duration
	imageUnusedGracePeriod time.Duration
	firstSeenUnusedAt      map[string]time.Time
	now                    func() time.Time
	newTicker              func(time.Duration) ticker
}

// New creates a Docker cleaner that runs at the provided interval.
func New(interval, imageUnusedGracePeriod time.Duration, docker dockerClient) *Cleaner {
	return &Cleaner{
		docker:                 docker,
		interval:               interval,
		imageUnusedGracePeriod: imageUnusedGracePeriod,
		firstSeenUnusedAt:      map[string]time.Time{},
		now:                    time.Now,
		newTicker: func(interval time.Duration) ticker {
			return timeTicker{Ticker: time.NewTicker(interval)}
		},
	}
}

// Clean removes unused containers first and images second.
func (c *Cleaner) Clean(ctx context.Context) (Report, error) {
	beforePrune, discoveryErr := c.listContainersForImageCleanup(ctx)
	containers, containerErr := c.cleanContainers(ctx)
	report := Report{
		ContainersDeleted:        len(containers.ContainersDeleted),
		ContainersReclaimedBytes: containers.SpaceReclaimed,
	}
	if containerErr != nil || discoveryErr != nil {
		// Docker can prune some containers before returning an error without a
		// partial report. Their image references are then absent from both
		// snapshots, so unused-image continuity can no longer be trusted.
		clear(c.firstSeenUnusedAt)
		return report, errors.Join(containerErr, discoveryErr)
	}
	imageMountsSupported, supportErr := c.imageMountsSupported(ctx)
	if supportErr != nil {
		clear(c.firstSeenUnusedAt)
		return report, supportErr
	}

	discovery, discoveryErr := c.discoverUnusedImages(
		ctx,
		beforePrune,
		containers.ContainersDeleted,
		imageMountsSupported,
	)
	if discoveryErr != nil {
		clear(c.firstSeenUnusedAt)
		return report, discoveryErr
	}

	images, imageErr := c.cleanImages(ctx, discovery)
	report.ImagesDeleted = images.deleted
	return report, imageErr
}

// Run starts scheduled cleanup and blocks until the context is canceled.
func (c *Cleaner) Run(ctx context.Context, record func(Report)) {
	if c.interval <= 0 {
		return
	}

	t := c.newTicker(c.interval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.InfoContext(ctx, "[cleaner] stopped")
			return
		case <-t.Chan():
			report, err := c.Clean(ctx)
			if record != nil {
				record(report)
			}
			if err != nil {
				slog.ErrorContext(ctx, "[cleaner] failed to clean", slog.Any("err", err))
			}
		}
	}
}
