package journal

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	procfsAttempts = 6
	dockerComm     = "dockerd"
	// Field 22, counted from field 3 (state) after the parenthesized comm.
	startTimeIndex = 22 - 3
)

type daemonProcess struct {
	PID       uint64 `json:"pid"`
	StartTime uint64 `json:"starttime"`
}

type procfsSnapshot struct {
	NodeID string        `json:"node_id"`
	BootID string        `json:"boot_id"`
	Daemon daemonProcess `json:"daemon,omitzero"`
}

type procfsObserver struct {
	root     string
	nodeID   string
	engineID string
	triggers chan struct{}
}

// WithProcfs enables local observations for the Unix socket mounted from the
// same host as procRoot. A remote Docker endpoint has no local procfs evidence.
func (c *Collector) WithProcfs(procRoot, dockerHost, nodeID, engineID string) {
	if procRoot != "" && strings.HasPrefix(dockerHost, "unix://") && nodeID != "" && engineID != "" {
		c.procfs = &procfsObserver{procRoot, nodeID, engineID, make(chan struct{}, 1)}
	}
}

func (o *procfsObserver) trigger() {
	select {
	case o.triggers <- struct{}{}:
	default:
	}
}

func (o *procfsObserver) run(ctx context.Context, spool *Spool, metrics *Metrics) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-o.triggers:
			o.observe(ctx, spool, metrics)
		}
	}
}

func (o *procfsObserver) observe(ctx context.Context, spool *Spool, metrics *Metrics) {
	backoff := retryBackoff{}
	for attempt := 1; attempt <= procfsAttempts; attempt++ {
		if ctx.Err() != nil {
			return
		}
		snapshot := readProcfs(os.DirFS(o.root), o.nodeID)
		// In a container's own procfs the kernel boot ID can be readable
		// even though the Docker host's processes are outside its PID view.
		if snapshot.BootID != "" && (snapshot.Daemon.PID != 0 || o.hasSeparateProcMount()) {
			if err := o.record(ctx, spool, metrics, snapshot); err != nil {
				if ctx.Err() == nil {
					slog.ErrorContext(ctx, "cannot persist journal procfs observation", slog.Any("err", err))
				}
			} else if snapshot.Daemon.PID != 0 {
				return
			}
		}
		if attempt == procfsAttempts || backoff.Wait(ctx) != nil {
			return
		}
	}
}

func (o *procfsObserver) hasSeparateProcMount() bool {
	if filepath.Clean(o.root) == "/proc" {
		return false
	}
	configured, configErr := os.Stat(o.root)
	local, localErr := os.Stat("/proc")
	return configErr == nil && localErr == nil && !os.SameFile(configured, local)
}

func (o *procfsObserver) record(
	ctx context.Context,
	spool *Spool,
	metrics *Metrics,
	snapshot procfsSnapshot,
) error {
	times, timingErr := readProcfsTimes(os.DirFS(o.root), snapshot.Daemon.StartTime, time.Now().UTC())
	for {
		inserted, err := spool.recordProcfs(snapshot, o.engineID, times)
		if !errors.Is(err, ErrSpoolFull) {
			if inserted {
				metrics.collected.Inc()
				if timingErr != nil {
					slog.WarnContext(ctx, "incomplete procfs event timing", slog.Any("err", timingErr))
				}
			}
			return err
		}
		// Keep the observed transition and its original timestamp while waiting.
		// ACKs release space independently of collection and wake this worker.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-spool.spaceFreed:
		}
	}
}

func readProcfs(root fs.FS, nodeID string) procfsSnapshot {
	data, err := fs.ReadFile(root, "sys/kernel/random/boot_id")
	if err != nil {
		return procfsSnapshot{}
	}
	value := strings.TrimSpace(string(data))
	bootID, err := uuid.Parse(value)
	if err != nil || bootID == uuid.Nil || bootID.String() != value {
		return procfsSnapshot{}
	}
	return procfsSnapshot{NodeID: nodeID, BootID: value, Daemon: readDockerd(root)}
}

func readDockerd(root fs.FS) daemonProcess {
	entries, dirErr := fs.ReadDir(root, ".")
	if dirErr != nil {
		return daemonProcess{}
	}
	var result daemonProcess
	for _, entry := range entries {
		pid, parseErr := strconv.ParseUint(entry.Name(), decimalBase, 64)
		if !entry.IsDir() || parseErr != nil || pid == 0 {
			continue
		}
		comm, commErr := fs.ReadFile(root, path.Join(entry.Name(), "comm"))
		if commErr != nil || strings.TrimSuffix(string(comm), "\n") != dockerComm {
			continue
		}
		if result.PID != 0 {
			// A process name alone cannot associate multiple daemons with the socket.
			return daemonProcess{}
		}
		data, err := fs.ReadFile(root, path.Join(entry.Name(), "stat"))
		if err != nil {
			return daemonProcess{}
		}
		result = parseDockerdStat(string(data), pid)
		if result.PID == 0 {
			return daemonProcess{}
		}
	}
	return result
}

func parseDockerdStat(stat string, pid uint64) daemonProcess {
	prefix := strconv.FormatUint(pid, decimalBase) + " ("
	end := strings.LastIndexByte(stat, ')')
	if !strings.HasPrefix(stat, prefix) || end < len(prefix) || !strings.HasPrefix(stat[end+1:], " ") ||
		stat[len(prefix):end] != dockerComm {
		return daemonProcess{}
	}
	fields := strings.Fields(stat[end+1:])
	if len(fields) <= startTimeIndex {
		return daemonProcess{}
	}
	startTime, err := strconv.ParseUint(fields[startTimeIndex], decimalBase, 64)
	if err != nil || startTime == 0 {
		return daemonProcess{}
	}
	return daemonProcess{PID: pid, StartTime: startTime}
}
