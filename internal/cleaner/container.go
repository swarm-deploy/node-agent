package cleaner

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/docker/docker/api/types/filters"
)

type containerReport struct {
	deleted        int
	reclaimedBytes uint64
}

func (c *Cleaner) cleanContainers(ctx context.Context) (containerReport, error) {
	report, err := c.docker.ContainersPrune(ctx, filters.NewArgs())
	if err != nil {
		return containerReport{}, fmt.Errorf("clean containers: %w", err)
	}

	slog.InfoContext(
		ctx,
		"[container-cleaner] cleaned containers",
		slog.Any("containers", report.ContainersDeleted),
		slog.Uint64("reclaimed_space", report.SpaceReclaimed),
	)

	return containerReport{
		deleted:        len(report.ContainersDeleted),
		reclaimedBytes: report.SpaceReclaimed,
	}, nil
}
