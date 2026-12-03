package cleaner

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/docker/docker/api/types/filters"
)

type imageReport struct {
	deleted        int
	reclaimedBytes uint64
}

func (c *Cleaner) cleanImages(ctx context.Context) (imageReport, error) {
	report, err := c.docker.ImagesPrune(ctx, filters.NewArgs(
		filters.Arg("dangling", "false"),
	))
	if err != nil {
		return imageReport{}, fmt.Errorf("clean images: %w", err)
	}

	slog.InfoContext(
		ctx,
		"[image-cleaner] cleaned images",
		slog.Any("images", report.ImagesDeleted),
		slog.Uint64("reclaimed_space", report.SpaceReclaimed),
	)

	return imageReport{
		deleted:        len(report.ImagesDeleted),
		reclaimedBytes: report.SpaceReclaimed,
	}, nil
}
