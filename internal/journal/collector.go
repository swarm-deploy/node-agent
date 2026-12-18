package journal

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http/httptrace"
	"time"

	"github.com/docker/docker/api/types/events"
)

type dockerEventClient interface {
	Events(context.Context, events.ListOptions) (<-chan events.Message, <-chan error)
}

type Collector struct {
	docker  dockerEventClient
	spool   *Spool
	metrics *Metrics
	procfs  *procfsObserver
}

const dockerEventHistoryLimit = 256

const overflowRetryDelay = 250 * time.Millisecond

func NewCollector(docker dockerEventClient, spool *Spool, metrics *Metrics) *Collector {
	return &Collector{docker: docker, spool: spool, metrics: metrics}
}

//nolint:gocognit // Reconnect, overflow recovery, and retry state intentionally share one loop.
func (c *Collector) Run(ctx context.Context) error {
	if c.procfs != nil {
		procCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.procfs.run(procCtx, c.spool, c.metrics)
		}()
		c.procfs.trigger()
		defer func() {
			cancel()
			<-done
		}()
	}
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
			return nil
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
	checkpoint, err := c.spool.DockerFingerprint()
	if err != nil {
		return false, fmt.Errorf("read Docker event fingerprint: %w", err)
	}
	// Start with the entire retained ring, including on the first run, so every
	// subsequent replay can recognize its prefix even after clock corrections.
	return c.collectStream(ctx, time.Unix(0, 0).UTC(), checkpoint)
}

// collectStream uses one unfiltered subscription for both replay and live events.
// The fingerprint cache covers Docker's retained ring, including ignored events.
//
//nolint:gocognit // Stream errors, cancellation, and replay checkpoints share one ordered loop.
func (c *Collector) collectStream(ctx context.Context, since time.Time, checkpoint []byte) (bool, error) {
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if c.procfs != nil {
		// The SDK waits for an HTTP response before exposing the stream. Its
		// message channel need not receive anything on a quiet node.
		streamCtx = httptrace.WithClientTrace(streamCtx, &httptrace.ClientTrace{
			GotFirstResponseByte: c.procfs.trigger,
		})
	}
	messages, errs := c.docker.Events(streamCtx, events.ListOptions{Since: since.Format(time.RFC3339Nano)})
	collected := false
	for messages != nil || errs != nil {
		select {
		case <-ctx.Done():
			return collected, ctx.Err()
		case message, open := <-messages:
			if !open {
				messages = nil
				continue
			}
			if err := ctx.Err(); err != nil {
				return collected, err
			}
			if len(checkpoint) > 0 {
				reached, err := c.checkReplay(message, checkpoint)
				if err != nil {
					return collected, err
				}
				if reached {
					checkpoint = nil
				}
			}
			inserted, err := c.handleMessage(message)
			if err != nil {
				return collected, err
			}
			collected = collected || inserted
		case streamErr, open := <-errs:
			if !open {
				errs = nil
				continue
			}
			if streamErr != nil {
				return collected, streamErr
			}
		}
	}
	return collected, errors.New("docker event stream closed without an error")
}

// An unseen event before the saved checkpoint means continuity cannot be proven.
// Record that fact before advancing the checkpoint, even if the ring is not full
// (for example after a daemon restart).
func (c *Collector) checkReplay(message events.Message, checkpoint []byte) (bool, error) {
	fingerprint := dockerEventFingerprint(message)
	if string(fingerprint) == string(checkpoint) {
		return true, nil
	}
	known, err := c.spool.HasDockerFingerprint(fingerprint)
	if err != nil || known {
		return false, err
	}
	if err = c.spool.AppendCollector(CollectorEvent("gap_detected", time.Now())); err != nil {
		return false, err
	}
	c.metrics.collected.Inc()
	return true, nil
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
