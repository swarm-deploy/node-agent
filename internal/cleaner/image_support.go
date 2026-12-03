package cleaner

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ErrImageCleanupUnsupported indicates that the daemon cannot safely support image cleanup.
var ErrImageCleanupUnsupported = errors.New("image cleanup is disabled on this Docker daemon")

const (
	containerPruneAPIMinor = 25
	imageMountAPIMinor     = 48
)

func (c *Cleaner) checkImageCleanupSupport(ctx context.Context) error {
	// Image mounts were introduced in API 1.48. Docker's ImageRemove-by-ID
	// conflict checks can miss these references, so a mount created after our
	// snapshots can lose its image even with Force=false. Another snapshot
	// cannot close that race. Fail closed until daemon-side protection exists.
	//
	// Query the server's maximum API version on every pass. A pinned/negotiated
	// client API does not prevent other clients from creating image mounts.
	server, err := c.docker.ServerVersion(ctx)
	if err != nil {
		return fmt.Errorf("check Docker API for image cleanup: %w", err)
	}
	if !supportsImageCleanup(server.APIVersion) {
		return fmt.Errorf("%w: server API %q; only API 1.25 through 1.47 is supported because "+
			"image mounts cannot be protected from concurrent deletion by ID", ErrImageCleanupUnsupported, server.APIVersion)
	}
	return nil
}

func supportsImageCleanup(apiVersion string) bool {
	minorText, ok := strings.CutPrefix(apiVersion, "1.")
	if !ok {
		return false
	}
	minor, err := strconv.Atoi(minorText)
	return err == nil && strconv.Itoa(minor) == minorText &&
		minor >= containerPruneAPIMinor && minor < imageMountAPIMinor
}
