package resourcemetrics

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/swarm-deploy/node-agent/internal/config"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestQueueEvictsOldest(t *testing.T) {
	q := newQueue(2)
	a, b, c := &pb.PushMetricsBatchRequest{}, &pb.PushMetricsBatchRequest{}, &pb.PushMetricsBatchRequest{}
	q.add(a)
	q.add(b)
	q.add(c)
	q.remove(a)
	if q.oldest() != b || q.latest() != c {
		t.Fatal("lost retained batches after eviction")
	}
	q.remove(b)
	q.remove(c)
	if q.oldest() != nil || q.latest() != nil {
		t.Fatal("expected empty queue")
	}
}

type ingestServer struct {
	pb.UnimplementedMetricsIngestServiceServer
	attempts chan string
	replies  chan error
}

func (s *ingestServer) PushMetricsBatch(
	ctx context.Context,
	b *pb.PushMetricsBatchRequest,
) (*pb.PushMetricsBatchResponse, error) {
	select {
	case s.attempts <- b.NodeId:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case err := <-s.replies:
		return &pb.PushMetricsBatchResponse{}, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestSendAfterGRPCRecovery(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	ingest := &ingestServer{attempts: make(chan string), replies: make(chan error)}
	pb.RegisterMetricsIngestServiceServer(srv, ingest)
	go func() { _ = srv.Serve(listener) }()
	defer srv.Stop()
	conn, err := grpc.NewClient(
		"passthrough:///node-journal",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(
			func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) },
		),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	s := sender{
		queue:   newQueue(3),
		client:  pb.NewMetricsIngestServiceClient(conn),
		timeout: 5 * time.Second,
		retry:   time.Millisecond,
		jitter:  func() time.Duration { return 0 },
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	done := make(chan struct{})
	go func() { defer close(done); s.run(ctx) }()
	defer func() { cancel(); <-done }()
	s.queue.add(&pb.PushMetricsBatchRequest{NodeId: "a"})
	for i, want := range []string{"a", "a", "b", "c"} {
		select {
		case got := <-ingest.attempts:
			if got != want {
				t.Fatalf("push %d: got %q, want %q", i, got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		var reply error
		if i == 0 {
			s.queue.add(&pb.PushMetricsBatchRequest{NodeId: "b"})
			s.queue.add(&pb.PushMetricsBatchRequest{NodeId: "c"})
			reply = status.Error(codes.Unavailable, "temporarily offline")
		} else if want == "b" {
			reply = status.Error(codes.FailedPrecondition, "metrics bucket already finalized")
		}
		select {
		case ingest.replies <- reply:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

type pushFunc func(context.Context, *pb.PushMetricsBatchRequest) (*pb.PushMetricsBatchResponse, error)

func (f pushFunc) PushMetricsBatch(
	ctx context.Context,
	b *pb.PushMetricsBatchRequest,
	_ ...grpc.CallOption,
) (*pb.PushMetricsBatchResponse, error) {
	return f(ctx, b)
}

func TestShutdownPushesLatestOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config.Metrics{
			Interval:    time.Second,
			BufferSize:  3,
			PushTimeout: 5 * time.Second,
			ProcRoot:    t.TempDir(),
			CgroupRoot:  t.TempDir(),
		}
		procFiles(t, cfg.ProcRoot, "cpu 1 0 0 2 0")
		at := time.Now()
		var deadlines []time.Duration
		var collected []time.Time
		client := pushFunc(
			func(ctx context.Context, b *pb.PushMetricsBatchRequest) (*pb.PushMetricsBatchResponse, error) {
				deadline, _ := ctx.Deadline()
				deadlines = append(deadlines, time.Until(deadline))
				collected = append(collected, b.CollectedAt.AsTime())
				<-ctx.Done()
				return nil, ctx.Err()
			},
		)
		c := New(cfg, "node", &fakeDocker{}, client)
		c.sender.jitter = func() time.Duration { return 0 }
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- c.Run(ctx) }()
		time.Sleep(3 * time.Second)
		synctest.Wait()
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if len(deadlines) != 2 || deadlines[0] != 5*time.Second || deadlines[1] != 3*time.Second {
			t.Fatal("push deadlines", deadlines)
		}
		if !collected[0].Equal(at.Add(time.Second)) || !collected[1].Equal(at.Add(3*time.Second)) {
			t.Fatal("push timestamps", collected)
		}
		if time.Since(at) != 6*time.Second {
			t.Fatal("shutdown exceeded deadline")
		}
	})
}

func TestSenderDrainsWithoutRepeatedJitter(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    codes.Code
		retries int
	}{
		{"healthy", codes.OK, 0},
		{"invalid batch", codes.InvalidArgument, 0},
		{"closed bucket", codes.FailedPrecondition, 0},
		{"recovery", codes.Unavailable, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				checkSenderDrain(t, tc.code, tc.retries)
			})
		})
	}
}

func checkSenderDrain(t *testing.T, code codes.Code, retries int) {
	t.Helper()
	const delay = 250 * time.Millisecond
	const retry = time.Second
	q := newQueue(40)
	var batches []*pb.PushMetricsBatchRequest
	for range 40 {
		batch := &pb.PushMetricsBatchRequest{}
		batches = append(batches, batch)
		q.add(batch)
	}
	type sentBatch struct {
		batch *pb.PushMetricsBatchRequest
		at    time.Time
	}
	sent := make(chan sentBatch, 50)
	attempts := 0
	var jitterCalls atomic.Int32
	s := sender{
		queue: q, timeout: time.Second, retry: retry,
		jitter: func() time.Duration { jitterCalls.Add(1); return delay },
		client: pushFunc(func(_ context.Context, b *pb.PushMetricsBatchRequest) (*pb.PushMetricsBatchResponse, error) {
			sent <- sentBatch{batch: b, at: time.Now()}
			attempts++
			if attempts == 1 {
				return nil, status.Error(code, "first attempt")
			}
			return &pb.PushMetricsBatchResponse{}, nil
		}),
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	start := time.Now()
	go s.run(ctx)
	synctest.Wait()
	if len(sent) != 0 || int(jitterCalls.Load()) != 1 {
		t.Fatal("expected initial jitter before sending", len(sent), jitterCalls.Load())
	}
	time.Sleep(delay)
	synctest.Wait()
	if retries > 0 {
		time.Sleep(retry + delay)
		synctest.Wait()
	}
	if len(sent) != len(batches)+retries || int(jitterCalls.Load()) != 1+retries || q.oldest() != nil {
		t.Fatal("queue did not drain immediately", len(sent), jitterCalls.Load())
	}
	finishedAt := start.Add(delay + time.Duration(retries)*(retry+delay))
	if retries > 0 {
		first := <-sent
		if first.batch != batches[0] || !first.at.Equal(start.Add(delay)) {
			t.Fatal("unexpected first attempt", first)
		}
	}
	for i, batch := range batches {
		got := <-sent
		if got.batch != batch || !got.at.Equal(finishedAt) {
			t.Fatal("batch order or drain time", i, got.at)
		}
	}
	// After the queue becomes empty, the next batch should incur jitter again.
	time.Sleep(time.Second)
	q.add(&pb.PushMetricsBatchRequest{})
	synctest.Wait()
	if len(sent) != 0 || int(jitterCalls.Load()) != 2+retries {
		t.Fatal("expected jitter after idle", len(sent), jitterCalls.Load())
	}
	time.Sleep(delay)
	synctest.Wait()
	if q.oldest() != nil || len(sent) != 1 {
		t.Fatal("batch after idle was not sent")
	}
}

func TestCollectorJitterBound(t *testing.T) {
	for _, tc := range []struct {
		interval, maxJitter time.Duration
	}{
		{time.Nanosecond, 0},
		{time.Millisecond, 250 * time.Microsecond},
		{time.Second, 250 * time.Millisecond},
		{3 * time.Second, 750 * time.Millisecond},
		{15 * time.Second, 3 * time.Second},
	} {
		t.Run(tc.interval.String(), func(t *testing.T) {
			c := New(config.Metrics{Interval: tc.interval, BufferSize: 1}, "node", &fakeDocker{}, nil)
			for range 100 {
				if got := c.sender.jitter(); got < 0 || got > tc.maxJitter {
					t.Fatalf("jitter %s outside [0, %s]", got, tc.maxJitter)
				}
			}
		})
	}
}
