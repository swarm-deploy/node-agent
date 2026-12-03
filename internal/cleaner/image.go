package cleaner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
)

type imageReport struct {
	deleted int
}

type imageDiscovery struct {
	total      int
	used       int
	candidates []image.Summary
}

func (c *Cleaner) cleanImages(ctx context.Context) (imageReport, error) {
	discovery, err := c.discoverUnusedImages(ctx)
	if err != nil {
		// Failed discovery breaks the continuity of unused-image observations.
		clear(c.firstSeenUnusedAt)
		return imageReport{}, err
	}

	c.resetNonCandidates(discovery.candidates)

	now := c.now()
	deferred := 0
	deleted := 0
	deleteErrors := make([]error, 0)
	for _, candidate := range discovery.candidates {
		if !c.gracePeriodElapsed(candidate.ID, now) {
			deferred++
			continue
		}

		wasDeleted, removeErr := c.removeImage(ctx, candidate.ID)
		if removeErr != nil {
			deleteErrors = append(deleteErrors, removeErr)
		}
		if wasDeleted {
			deleted++
			delete(c.firstSeenUnusedAt, candidate.ID)
		}
	}

	slog.InfoContext(
		ctx,
		"[image-cleaner] cleaned images",
		slog.Int("discovered_images", discovery.total),
		slog.Int("used_images", discovery.used),
		slog.Int("candidates", len(discovery.candidates)),
		slog.Int("deferred", deferred),
		slog.Int("deleted_images", deleted),
		slog.Int("delete_errors", len(deleteErrors)),
	)

	return imageReport{deleted: deleted}, errors.Join(deleteErrors...)
}

func (c *Cleaner) discoverUnusedImages(ctx context.Context) (imageDiscovery, error) {
	containers, err := c.docker.ContainerList(ctx, container.ListOptions{All: true})
	if err != nil {
		return imageDiscovery{}, fmt.Errorf("list containers for image cleanup: %w", err)
	}

	images, err := c.docker.ImageList(ctx, image.ListOptions{All: true})
	if err != nil {
		return imageDiscovery{}, fmt.Errorf("list images for cleanup: %w", err)
	}

	usedImageIDs := make(map[string]struct{}, len(containers))
	for _, existingContainer := range containers {
		if existingContainer.ImageID != "" {
			usedImageIDs[existingContainer.ImageID] = struct{}{}
		}
	}

	parentImageIDs := make(map[string]struct{}, len(images))
	for _, localImage := range images {
		if localImage.ParentID != "" {
			parentImageIDs[localImage.ParentID] = struct{}{}
		}
	}

	candidates := make([]image.Summary, 0, len(images))
	seenImageIDs := make(map[string]struct{}, len(images))
	for _, localImage := range images {
		if localImage.ID == "" {
			continue
		}
		if _, seen := seenImageIDs[localImage.ID]; seen {
			continue
		}
		seenImageIDs[localImage.ID] = struct{}{}
		if _, used := usedImageIDs[localImage.ID]; used {
			continue
		}
		if _, hasChild := parentImageIDs[localImage.ID]; hasChild {
			continue
		}
		candidates = append(candidates, localImage)
	}
	slices.SortFunc(candidates, func(left, right image.Summary) int {
		return strings.Compare(left.ID, right.ID)
	})

	return imageDiscovery{
		total:      len(images),
		used:       len(usedImageIDs),
		candidates: candidates,
	}, nil
}

func (c *Cleaner) resetNonCandidates(candidates []image.Summary) {
	candidateIDs := make(map[string]struct{}, len(candidates))
	for _, candidate := range candidates {
		candidateIDs[candidate.ID] = struct{}{}
	}
	for imageID := range c.firstSeenUnusedAt {
		if _, candidate := candidateIDs[imageID]; !candidate {
			delete(c.firstSeenUnusedAt, imageID)
		}
	}
}

func (c *Cleaner) gracePeriodElapsed(imageID string, now time.Time) bool {
	firstSeen, tracked := c.firstSeenUnusedAt[imageID]
	if !tracked {
		firstSeen = now
		c.firstSeenUnusedAt[imageID] = firstSeen
	}
	return now.Sub(firstSeen) >= c.imageUnusedGracePeriod
}

func (c *Cleaner) removeImage(ctx context.Context, imageID string) (bool, error) {
	// Tags can move after discovery. Never fall back to a tag or force deletion
	// when Docker rejects an ID because it still has multiple references.
	response, err := c.docker.ImageRemove(ctx, imageID, image.RemoveOptions{
		Force:         false,
		PruneChildren: false,
	})
	if err != nil {
		slog.ErrorContext(
			ctx,
			"[image-cleaner] failed to remove image",
			slog.String("image_id", imageID),
			slog.Any("err", err),
		)
		err = fmt.Errorf("remove image %q: %w", imageID, err)
	}

	return responseDeletesImage(response, imageID), err
}

func responseDeletesImage(response []image.DeleteResponse, imageID string) bool {
	return slices.ContainsFunc(response, func(item image.DeleteResponse) bool {
		return item.Deleted == imageID
	})
}
