package cleaner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/containerd/errdefs"
	"github.com/distribution/reference"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/api/types/mount"
)

type imageReport struct {
	deleted int
}

type imageDiscovery struct {
	total      int
	used       int
	candidates []string
}

func (c *Cleaner) cleanImages(ctx context.Context, discovery imageDiscovery) (imageReport, error) {
	c.resetNonCandidates(discovery.candidates)

	now := c.now()
	deferred := 0
	deleted := 0
	deleteErrors := make([]error, 0)
	for _, imageID := range discovery.candidates {
		if !c.gracePeriodElapsed(imageID, now) {
			deferred++
			continue
		}

		wasDeleted, removeErr := c.removeImage(ctx, imageID)
		if removeErr != nil {
			deleteErrors = append(deleteErrors, removeErr)
		}
		if wasDeleted {
			deleted++
		}
		if wasDeleted || errdefs.IsNotFound(removeErr) || errdefs.IsConflict(removeErr) {
			delete(c.firstSeenUnusedAt, imageID)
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

func (c *Cleaner) listContainersForImageCleanup(ctx context.Context) ([]container.Summary, error) {
	containers, err := c.docker.ContainerList(ctx, container.ListOptions{All: true})
	if err != nil {
		return nil, fmt.Errorf("list containers for image cleanup: %w", err)
	}
	return containers, nil
}

func (c *Cleaner) discoverUnusedImages(
	ctx context.Context,
	beforePrune []container.Summary,
	pruned []string,
) (imageDiscovery, error) {
	if err := checkPrunedContainers(beforePrune, pruned); err != nil {
		return imageDiscovery{}, err
	}
	afterPrune, err := c.listContainersForImageCleanup(ctx)
	if err != nil {
		return imageDiscovery{}, err
	}

	images, err := c.docker.ImageList(ctx, image.ListOptions{All: true})
	if err != nil {
		return imageDiscovery{}, fmt.Errorf("list images for cleanup: %w", err)
	}

	localIDs := make(map[string]struct{}, len(images))
	parentImageIDs := make(map[string]struct{}, len(images))
	for _, localImage := range images {
		if localImage.ID != "" {
			localIDs[localImage.ID] = struct{}{}
		}
		if localImage.ParentID != "" {
			parentImageIDs[localImage.ParentID] = struct{}{}
		}
	}

	usedImageIDs, err := containerImageIDs(slices.Concat(beforePrune, afterPrune), localIDs)
	if err != nil {
		return imageDiscovery{}, err
	}
	candidates := make([]string, 0, len(localIDs))
	for id := range localIDs {
		if _, used := usedImageIDs[id]; used {
			continue
		}
		if _, hasChild := parentImageIDs[id]; hasChild {
			continue
		}
		candidates = append(candidates, id)
	}
	slices.Sort(candidates)

	return imageDiscovery{
		total:      len(images),
		used:       len(usedImageIDs),
		candidates: candidates,
	}, nil
}

func checkPrunedContainers(beforePrune []container.Summary, pruned []string) error {
	if len(pruned) == 0 {
		return nil
	}
	listed := make(map[string]struct{}, len(beforePrune))
	for _, ctr := range beforePrune {
		listed[ctr.ID] = struct{}{}
	}
	for _, id := range pruned {
		if _, ok := listed[id]; !ok {
			return fmt.Errorf("container %q was pruned before its image references were observed", id)
		}
	}
	return nil
}

func containerImageIDs(containers []container.Summary, localIDs map[string]struct{}) (map[string]struct{}, error) {
	used := make(map[string]struct{}, len(containers))
	for _, ctr := range containers {
		if ctr.ImageID != "" {
			used[ctr.ImageID] = struct{}{}
		}
		for _, point := range ctr.Mounts {
			if point.Type != mount.TypeImage {
				continue
			}
			id, ok := resolveMountImageID(point.Name, localIDs)
			if !ok {
				return nil, fmt.Errorf("cannot identify local image for mount %q at %q in container %q",
					point.Name, point.Destination, ctr.ID)
			}
			used[id] = struct{}{}
		}
	}
	return used, nil
}

func resolveMountImageID(name string, localIDs map[string]struct{}) (string, bool) {
	// Docker exposes the original reference in Name and a host path in Source.
	// A tag can move, and a repository manifest digest can differ from the local image ID.
	ref, err := reference.ParseAnyReference(name)
	if err != nil {
		return "", false
	}
	digested, ok := ref.(reference.Digested)
	if !ok {
		return "", false
	}
	id := digested.Digest().String()
	_, listed := localIDs[id]
	return id, listed
}

func (c *Cleaner) resetNonCandidates(candidates []string) {
	candidateIDs := make(map[string]struct{}, len(candidates))
	for _, imageID := range candidates {
		candidateIDs[imageID] = struct{}{}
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
