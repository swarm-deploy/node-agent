package resourcemetrics

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const shutdownTimeout = 3 * time.Second

type batchQueue struct {
	mu         sync.Mutex
	slots      []*pb.PushMetricsBatchRequest
	head, size int
	changed    chan struct{}
}

func newQueue(capacity int) *batchQueue {
	return &batchQueue{slots: make([]*pb.PushMetricsBatchRequest, capacity), changed: make(chan struct{}, 1)}
}

func (q *batchQueue) add(b *pb.PushMetricsBatchRequest) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.slots[(q.head+q.size)%len(q.slots)] = b
	if q.size == len(q.slots) {
		q.head = (q.head + 1) % len(q.slots)
	} else {
		q.size++
	}
	select {
	case q.changed <- struct{}{}:
	default:
	}
}

func (q *batchQueue) oldest() *pb.PushMetricsBatchRequest {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.slots[q.head]
}

func (q *batchQueue) latest() *pb.PushMetricsBatchRequest {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.size == 0 {
		return nil
	}
	return q.slots[(q.head+q.size-1)%len(q.slots)]
}

func (q *batchQueue) remove(batch *pb.PushMetricsBatchRequest) {
	q.mu.Lock()
	defer q.mu.Unlock()
	// A long-running push can finish after the collector has evicted its batch.
	if q.slots[q.head] == batch {
		q.slots[q.head] = nil
		q.head = (q.head + 1) % len(q.slots)
		q.size--
	}
}

type sender struct {
	queue          *batchQueue
	client         pb.MetricsIngestServiceClient
	timeout, retry time.Duration
	jitter         func() time.Duration
}

func sendJitter(interval time.Duration) time.Duration {
	const intervalFraction = 4
	const maxJitter = 3 * time.Second
	return rand.N(min(maxJitter, interval/intervalFraction) + 1) //nolint:gosec // Scheduling jitter only.
}

func (s *sender) run(ctx context.Context) {
	jitter := true
	for ctx.Err() == nil {
		if s.queue.oldest() == nil {
			jitter = true
			select {
			case <-ctx.Done():
				return
			case <-s.queue.changed:
			}
			continue
		}
		if jitter {
			select {
			case <-ctx.Done():
				return
			case <-time.After(s.jitter()):
			}
			jitter = false
		}
		batch := s.queue.oldest()
		err := s.push(ctx, batch, s.timeout)
		if err == nil {
			s.queue.remove(batch)
			continue
		}
		// v0.2.0 rejects finalized buckets with FailedPrecondition. Replaying
		// an immutable, rejected batch would block newer observations.
		code := status.Code(err)
		if code == codes.FailedPrecondition || code == codes.InvalidArgument {
			slog.Warn("discarding rejected resource metrics batch", slog.Any("err", err),
				slog.Time("collected_at", batch.CollectedAt.AsTime()))
			s.queue.remove(batch)
			continue
		}
		if ctx.Err() != nil {
			return
		}
		slog.Warn("failed to push resource metrics", slog.Any("err", err))
		jitter = true
		select {
		case <-ctx.Done():
			return
		case <-time.After(s.retry):
		}
	}
}

func (s *sender) push(ctx context.Context, batch *pb.PushMetricsBatchRequest, timeout time.Duration) error {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, err := s.client.PushMetricsBatch(callCtx, batch)
	return err
}

func (s *sender) flushLatest(ctx context.Context) {
	if batch := s.queue.latest(); batch != nil {
		if err := s.push(context.WithoutCancel(ctx), batch, shutdownTimeout); err != nil {
			slog.Warn("final resource metrics push failed", slog.Any("err", err))
		}
	}
}
