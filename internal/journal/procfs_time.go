package journal

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Timing is independent of the persisted identity. Clock corrections must not
// cause a restart event or change the source ID of a retry.
type procfsTimes struct {
	boot   time.Time
	daemon time.Time
}

func readProcfsTimes(root fs.FS, startTicks uint64, detected time.Time) (procfsTimes, error) {
	times := procfsTimes{boot: detected, daemon: detected}
	data, err := fs.ReadFile(root, "stat")
	if err != nil {
		return times, fmt.Errorf("read proc/stat for boot time: %w", err)
	}
	for line := range strings.Lines(string(data)) {
		value, ok := strings.CutPrefix(line, "btime ")
		if !ok {
			continue
		}
		boot, parseErr := strconv.ParseInt(strings.TrimSpace(value), decimalBase, 64)
		if parseErr != nil || boot <= 0 || boot > detected.Unix() {
			return times, errors.New("invalid or future proc/stat boot time")
		}
		times.boot = time.Unix(boot, 0).UTC()
		if startTicks == 0 {
			return times, nil
		}
		times.daemon, err = daemonStartTime(boot, startTicks, clockTicksPerSecond(), detected)
		return times, err
	}
	return times, errors.New("missing proc/stat boot time")
}

// Linux supplies sysconf(_SC_CLK_TCK) through AT_CLKTCK, also in CGO-free builds.
func clockTicksPerSecond() uint64 {
	const atClktck = 17 // linux/auxvec.h
	auxv, err := unix.Auxv()
	if err != nil {
		return 0
	}
	for _, entry := range auxv {
		if entry[0] == atClktck {
			return uint64(entry[1])
		}
	}
	return 0
}

func daemonStartTime(boot int64, ticks, hz uint64, detected time.Time) (time.Time, error) {
	if hz == 0 || hz > uint64(time.Second) {
		return detected, errors.New("invalid or unavailable clock tick rate")
	}
	// Split before scaling to retain fractional seconds without overflowing.
	if ticks > math.MaxInt64 {
		return detected, errors.New("invalid dockerd start ticks")
	}
	seconds := int64(ticks) / int64(hz)
	if seconds > detected.Unix()-boot {
		return detected, errors.New("dockerd start time is in the future")
	}
	nanos := (int64(ticks) % int64(hz)) * int64(time.Second) / int64(hz)
	start := time.Unix(boot+seconds, nanos).UTC()
	if start.After(detected) {
		return detected, errors.New("dockerd start time is in the future")
	}
	return start, nil
}
