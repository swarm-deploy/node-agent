package cleaner

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

const imageMountAPIMinor = 48

func (c *Cleaner) imageMountsSupported(ctx context.Context) (bool, error) {
	server, err := c.docker.ServerVersion(ctx)
	if err != nil {
		return false, fmt.Errorf("check Docker API for image cleanup: %w", err)
	}
	supported, err := apiSupportsImageMounts(server.APIVersion)
	if err != nil {
		return false, fmt.Errorf("check Docker API for image cleanup: %w", err)
	}
	return supported, nil
}

func apiSupportsImageMounts(apiVersion string) (bool, error) {
	majorText, minorText, ok := strings.Cut(apiVersion, ".")
	if !ok {
		return false, fmt.Errorf("invalid Docker API version %q", apiVersion)
	}
	major, majorErr := strconv.Atoi(majorText)
	minor, minorErr := strconv.Atoi(minorText)
	if majorErr != nil || minorErr != nil || minor < 0 ||
		strconv.Itoa(major) != majorText || strconv.Itoa(minor) != minorText {
		return false, fmt.Errorf("invalid Docker API version %q", apiVersion)
	}
	if major > 1 {
		return true, nil
	}
	if major < 1 {
		return false, fmt.Errorf("unsupported Docker API version %q", apiVersion)
	}
	return minor >= imageMountAPIMinor, nil
}
