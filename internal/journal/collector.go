package journal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/docker/docker/api/types/events"
	"github.com/docker/docker/api/types/filters"
)

type dockerEventClient interface {
	Events(context.Context, events.ListOptions) (<-chan events.Message, <-chan error)
}

type Collector struct {
	docker  dockerEventClient
	spool   *Spool
	metrics *Metrics
}

const dockerEventHistoryLimit = 256

const overflowRetryDelay = 250 * time.Millisecond

func NewCollector(docker dockerEventClient, spool *Spool, metrics *Metrics) *Collector {
	return &Collector{docker: docker, spool: spool, metrics: metrics}
}

//nolint:gocognit // Reconnect, overflow recovery, and retry state intentionally share one loop.
func (c *Collector) Run(ctx context.Context) error {
	backoff := retryBackoff{}
	overflow := false
	for {
		if overflow {
			if err := c.recordOverflow(ctx); err != nil {
				if errors.Is(err, context.Canceled) {
					return nil
				}
				return err
			}
			overflow = false
		}

		collected, err := c.collect(ctx)
		if ctx.Err() != nil {
			return nil //nolint:nilerr // The stream error was caused by graceful context cancellation.
		}
		if collected {
			backoff.Reset()
		}
		if errors.Is(err, ErrSpoolFull) {
			c.metrics.spoolFull.Inc()
			overflow = true
			slog.Error("journal spool is full; pausing Docker event collection")
		} else if err != nil {
			c.metrics.collectorErrs.Inc()
			slog.Warn("Docker event stream closed; reconnecting", slog.Any("err", err))
		}
		if err = backoff.Wait(ctx); err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
	}
}

func (c *Collector) collect(ctx context.Context) (bool, error) {
	cursor, err := c.spool.CursorTime()
	if err != nil {
		return false, fmt.Errorf("read Docker event cursor: %w", err)
	}
	if cursor.IsZero() {
		cursor = time.Now().UTC()
		if err = c.spool.InitializeDockerCursor(cursor); err != nil {
			return false, fmt.Errorf("initialize Docker event cursor: %w", err)
		}
	}
	catchUpUntil := time.Now().UTC()
	collected, seen, err := c.collectStream(ctx, cursor, catchUpUntil)
	if err != nil {
		return collected, err
	}
	if err = c.spool.AdvanceDockerCursor(catchUpUntil, []byte("catch-up-boundary")); err != nil {
		return collected, fmt.Errorf("advance Docker event catch-up cursor: %w", err)
	}
	if seen >= dockerEventHistoryLimit {
		if err = c.spool.AppendCollector(CollectorEvent("gap_detected", catchUpUntil)); err != nil {
			return collected, err
		}
		c.metrics.collected.Inc()
	}
	liveCursor, err := c.spool.CursorTime()
	if err != nil {
		return collected, fmt.Errorf("read Docker event cursor after catch-up: %w", err)
	}
	liveCollected, _, err := c.collectStream(ctx, liveCursor, time.Time{})
	return collected || liveCollected, err
}

//nolint:gocognit // Stream and error channels must be coordinated without losing the durable cursor.
func (c *Collector) collectStream(ctx context.Context, since, until time.Time) (bool, int, error) {
	options := events.ListOptions{}
	options.Since = since.Format(time.RFC3339Nano)
	if !until.IsZero() {
		options.Until = until.Format(time.RFC3339Nano)
	} else {
		options.Filters = journaledEventFilters()
	}

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	messages, errs := c.docker.Events(streamCtx, options)
	collected := false
	seen := 0
	for messages != nil || errs != nil {
		select {
		case <-ctx.Done():
			return collected, seen, nil
		case message, open := <-messages:
			if !open {
				messages = nil
				continue
			}
			seen++
			inserted, handleErr := c.handleMessage(message)
			if handleErr != nil {
				return collected, seen, handleErr
			}
			if inserted {
				collected = true
			}
		case streamErr, open := <-errs:
			if !open {
				errs = nil
				continue
			}
			if errors.Is(streamErr, io.EOF) && !until.IsZero() {
				return collected, seen, nil
			}
			if streamErr != nil && !errors.Is(streamErr, context.Canceled) {
				return collected, seen, streamErr
			}
		}
	}
	return collected, seen, errors.New("docker event stream closed without an error")
}

func journaledEventFilters() filters.Args {
	return filters.NewArgs(
		filters.Arg("type", string(events.ContainerEventType)),
		filters.Arg("type", string(events.NetworkEventType)),
		filters.Arg("type", string(events.VolumeEventType)),
		filters.Arg("type", string(events.ImageEventType)),
		filters.Arg("type", string(events.DaemonEventType)),
	)
}

func (c *Collector) handleMessage(message events.Message) (bool, error) {
	event, fingerprint, err := Normalize(message)
	if errors.Is(err, errIgnoredEvent) {
		return false, c.spool.AdvanceDockerCursor(messageTime(message), fingerprint)
	}
	if err != nil {
		c.metrics.collectorErrs.Inc()
		slog.Warn(
			"ignoring invalid Docker event",
			slog.String("type", string(message.Type)),
			slog.String("action", string(message.Action)),
			slog.Any("err", err),
		)
		return false, c.spool.AdvanceDockerCursor(messageTime(message), fingerprint)
	}
	inserted, err := c.spool.AppendDocker(event, fingerprint)
	if inserted {
		c.metrics.collected.Inc()
	}
	return inserted, err
}

func (c *Collector) recordOverflow(ctx context.Context) error {
	for {
		err := c.spool.AppendCollector(CollectorEvent("spool_overflow", time.Now()))
		if err == nil {
			c.metrics.collected.Inc()
			return nil
		}
		if !errors.Is(err, ErrSpoolFull) {
			return fmt.Errorf("record journal spool overflow: %w", err)
		}
		timer := time.NewTimer(overflowRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func messageTime(message events.Message) time.Time {
	if message.TimeNano > 0 {
		return time.Unix(0, message.TimeNano).UTC()
	}
	return time.Unix(message.Time, 0).UTC()
}
