package resourcemetrics

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"math/rand/v2"
	"runtime"
	"sync"
	"time"

	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	scanBudget      = 45 * time.Second
	timeoutInterval = 3 * time.Hour
	scanCooldown    = 3 * time.Second
)

type measurement struct {
	bytes, inodes uint64
}

type scanResult struct {
	measurement
	status   pb.VolumeSizingStatus
	finished time.Time
	duration time.Duration
}

type scanState struct {
	interval time.Duration
	result   scanResult
}

type volumeScanner struct {
	activeInterval   time.Duration
	inactiveInterval time.Duration

	mu    sync.Mutex
	cache map[scanTarget]*scanState
}

func (s *volumeScanner) update(req *pb.ReportNodeVolumesRequest, targets map[scanTarget]*pb.NodeVolumeSnapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := make(map[scanTarget]*scanState, len(targets))
	for target, v := range targets {
		state := s.cache[target]
		if state == nil {
			state = &scanState{}
		}
		state.interval = s.inactiveInterval
		if v.Status == pb.VolumeStatus_VOLUME_STATUS_IN_USE {
			state.interval = s.activeInterval
		}
		state.result.apply(v)
		next[target] = state
	}
	s.cache = next
	// A scan can finish during inventory. Timestamp the snapshot after copying its measurements.
	req.CollectedAt = timestamppb.Now()
}

func (r scanResult) apply(v *pb.NodeVolumeSnapshot) {
	if r.finished.IsZero() {
		return
	}
	v.SizingStatus = r.status
	// A blocked syscall may outlive the scan budget.
	millis := r.duration.Milliseconds()
	if millis > math.MaxUint32 {
		millis = math.MaxUint32
	}
	if millis > 0 {
		v.ScanDurationMs = uint32(millis)
	}
	if r.status == pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_OK {
		v.SizeBytes = &r.bytes
		v.InodeCount = &r.inodes
		v.SizedAt = timestamppb.New(r.finished)
	}
}

func (s *scanState) due() time.Time {
	const retryFactor = 60
	interval := s.interval
	if s.result.status == pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_TIMEOUT {
		interval = timeoutInterval
	}
	return s.result.finished.Add(max(interval, s.result.duration*retryFactor))
}

func (s *volumeScanner) next() (scanTarget, *scanState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var chosen scanTarget
	var state *scanState
	for target, candidate := range s.cache {
		if state == nil || candidate.due().Before(state.due()) {
			chosen, state = target, candidate
		}
	}
	if state == nil || time.Now().Before(state.due()) {
		return scanTarget{}, nil
	}
	return chosen, state
}

func (s *volumeScanner) store(target scanTarget, state *scanState, result scanResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Even a target with the same key may have disappeared and reappeared.
	if s.cache[target] == state {
		state.result = result
	}
}

func scanError(err error) pb.VolumeSizingStatus {
	switch {
	case err == nil:
		return pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_OK
	case errors.Is(err, context.DeadlineExceeded):
		return pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_TIMEOUT
	case errors.Is(err, fs.ErrNotExist):
		return pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_NOT_FOUND
	default:
		return pb.VolumeSizingStatus_VOLUME_SIZING_STATUS_ERROR
	}
}

func pause(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

func (s *volumeScanner) run(ctx context.Context, scan func(context.Context, scanTarget) (measurement, error)) {
	const startup = 2 * time.Minute
	const jitter = 3 * time.Minute
	if pause(ctx, startup+rand.N(jitter+1)) != nil { //nolint:gosec // Scheduling jitter only.
		return
	}
	// Keep this thread locked until it exits so no other goroutine inherits its I/O priority.
	runtime.LockOSThread()
	lowerIOPriority()
	for ctx.Err() == nil {
		target, state := s.next()
		if state != nil {
			started := time.Now()
			call, cancel := context.WithTimeout(ctx, scanBudget)
			size, err := scan(call, target)
			if call.Err() != nil {
				err = call.Err()
			}
			cancel()
			if ctx.Err() != nil {
				return
			}
			finished := time.Now()
			s.store(target, state, scanResult{
				measurement: size, status: scanError(err), finished: finished, duration: finished.Sub(started),
			})
		}
		if pause(ctx, scanCooldown) != nil {
			return
		}
	}
}

func lowerIOPriority() {
	const (
		whoProcess = 1
		classShift = 13
		idle       = 3 << classShift
		bestEffort = 2<<classShift | 7
	)
	_, _, err := unix.Syscall(unix.SYS_IOPRIO_SET, whoProcess, 0, idle)
	if err != 0 {
		_, _, _ = unix.Syscall(unix.SYS_IOPRIO_SET, whoProcess, 0, bestEffort)
	}
}
