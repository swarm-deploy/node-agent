package cleaner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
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

type imageCandidate struct {
	id               string
	removalReference string
}

type imageDiscovery struct {
	total         int
	used          int
	skippedUnsafe int
	candidates    []imageCandidate
}

func (c *Cleaner) cleanImages(ctx context.Context, discovery imageDiscovery) (imageReport, error) {
	c.resetNonCandidates(discovery.candidates)

	now := c.now()
	deferred := 0
	deleted := 0
	deleteErrors := make([]error, 0)
	for _, candidate := range discovery.candidates {
		imageID := candidate.id
		if !c.gracePeriodElapsed(imageID, now) {
			deferred++
			continue
		}

		wasDeleted, removeErr := c.removeImage(ctx, candidate)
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
		slog.Int("skipped_unsafe", discovery.skippedUnsafe),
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
	imageMountsSupported bool,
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
	localImages := make(map[string]image.Summary, len(images))
	parentImageIDs := make(map[string]struct{}, len(images))
	for _, localImage := range images {
		if localImage.ID != "" {
			localIDs[localImage.ID] = struct{}{}
			localImages[localImage.ID] = localImage
		}
		if localImage.ParentID != "" {
			parentImageIDs[localImage.ParentID] = struct{}{}
		}
	}

	usedImageIDs, err := containerImageIDs(slices.Concat(beforePrune, afterPrune), localIDs)
	if err != nil {
		return imageDiscovery{}, err
	}
	candidates := make([]imageCandidate, 0, len(localIDs))
	skippedUnsafe := 0
	for id, localImage := range localImages {
		if _, used := usedImageIDs[id]; used {
			continue
		}
		if _, hasChild := parentImageIDs[id]; hasChild {
			continue
		}
		candidate, safe := newImageCandidate(localImage, imageMountsSupported)
		if !safe {
			skippedUnsafe++
			continue
		}
		candidates = append(candidates, candidate)
	}
	slices.SortFunc(candidates, func(a, b imageCandidate) int {
		return strings.Compare(a.id, b.id)
	})

	return imageDiscovery{
		total:         len(images),
		used:          len(usedImageIDs),
		skippedUnsafe: skippedUnsafe,
		candidates:    candidates,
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

func (c *Cleaner) resetNonCandidates(candidates []imageCandidate) {
	candidateIDs := make(map[string]struct{}, len(candidates))
	for _, candidate := range candidates {
		candidateIDs[candidate.id] = struct{}{}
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

func newImageCandidate(localImage image.Summary, imageMountsSupported bool) (imageCandidate, bool) {
	if !imageMountsSupported {
		return imageCandidate{id: localImage.ID, removalReference: localImage.ID}, true
	}
	if len(localImage.RepoDigests) != 1 {
		return imageCandidate{}, false
	}
	parsed, err := reference.ParseNormalizedNamed(localImage.RepoDigests[0])
	if err != nil {
		return imageCandidate{}, false
	}
	if _, ok := parsed.(reference.Digested); !ok {
		return imageCandidate{}, false
	}
	// The containerd image store also lists digest references in RepoTags.
	// Accept only duplicates of the selected digest, never tags or other references.
	for _, repoTag := range localImage.RepoTags {
		tagRef, parseErr := reference.ParseNormalizedNamed(repoTag)
		if parseErr != nil || tagRef.String() != parsed.String() {
			return imageCandidate{}, false
		}
	}
	return imageCandidate{id: localImage.ID, removalReference: localImage.RepoDigests[0]}, true
}

func (c *Cleaner) removeImage(ctx context.Context, candidate imageCandidate) (bool, error) {
	response, err := c.docker.ImageRemove(ctx, candidate.removalReference, image.RemoveOptions{
		Force:         false,
		PruneChildren: false,
	})
	if err != nil {
		slog.ErrorContext(
			ctx,
			"[image-cleaner] failed to remove image",
			slog.String("image_id", candidate.id),
			slog.String("removal_reference", candidate.removalReference),
			slog.Any("err", err),
		)
		err = fmt.Errorf("remove image %q using reference %q: %w", candidate.id, candidate.removalReference, err)
	}

	return responseDeletesImage(response, candidate.id), err
}

func responseDeletesImage(response []image.DeleteResponse, imageID string) bool {
	return slices.ContainsFunc(response, func(item image.DeleteResponse) bool {
		return item.Deleted == imageID
	})
}
