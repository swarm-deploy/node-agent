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

		wasDeleted, removeErrors := c.removeImage(ctx, candidate)
		deleteErrors = append(deleteErrors, removeErrors...)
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

func (c *Cleaner) removeImage(ctx context.Context, candidate image.Summary) (bool, []error) {
	deleted := false
	removeErrors := make([]error, 0)
	for _, imageReference := range imageReferences(candidate) {
		response, err := c.docker.ImageRemove(ctx, imageReference, image.RemoveOptions{
			Force:         false,
			PruneChildren: false,
		})
		if err != nil {
			removeErr := fmt.Errorf(
				"remove image %q using reference %q: %w",
				candidate.ID,
				imageReference,
				err,
			)
			removeErrors = append(removeErrors, removeErr)
			slog.ErrorContext(
				ctx,
				"[image-cleaner] failed to remove image reference",
				slog.String("image_id", candidate.ID),
				slog.String("reference", imageReference),
				slog.Any("err", err),
			)
		}
		if responseDeletesImage(response, candidate.ID) {
			deleted = true
		}
	}

	return deleted, removeErrors
}

func imageReferences(candidate image.Summary) []string {
	if tags := usableReferences(candidate.RepoTags, isUsableTag); len(tags) > 0 {
		return tags
	}
	if digests := usableReferences(candidate.RepoDigests, isUsableDigest); len(digests) > 0 {
		return digests
	}
	return []string{candidate.ID}
}

func usableReferences(references []string, usable func(string) bool) []string {
	result := make([]string, 0, len(references))
	seen := make(map[string]struct{}, len(references))
	for _, imageReference := range references {
		if !usable(imageReference) {
			continue
		}
		if _, duplicate := seen[imageReference]; duplicate {
			continue
		}
		seen[imageReference] = struct{}{}
		result = append(result, imageReference)
	}
	return result
}

func isUsableTag(imageReference string) bool {
	return strings.TrimSpace(imageReference) != "" && imageReference != "<none>:<none>"
}

func isUsableDigest(imageReference string) bool {
	trimmed := strings.TrimSpace(imageReference)
	return trimmed != "" && strings.Contains(trimmed, "@") && !strings.Contains(trimmed, "<none>")
}

func responseDeletesImage(response []image.DeleteResponse, imageID string) bool {
	return slices.ContainsFunc(response, func(item image.DeleteResponse) bool {
		return item.Deleted == imageID
	})
}
