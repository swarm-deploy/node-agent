package journal

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type boundedJournalServer struct {
	pb.UnimplementedJournalWriteServiceServer
	mu       sync.Mutex
	sequence uint64
	batches  int
	maxBytes int
}

func (s *boundedJournalServer) AppendEvents(
	_ context.Context,
	r *pb.AppendEventsRequest,
) (*pb.AppendEventsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if proto.Size(r) > s.maxBytes {
		return nil, status.Error(codes.ResourceExhausted, "request exceeds max_request_bytes")
	}
	for _, event := range r.Events {
		if event.Sequence != s.sequence+1 {
			return nil, status.Error(codes.FailedPrecondition, "event lost or duplicated")
		}
		s.sequence = event.Sequence
	}
	s.batches++
	return &pb.AppendEventsResponse{AcknowledgedSequence: s.sequence, Ingested: uint32(len(r.Events))}, nil
}

func newBoundedJournalClient(t *testing.T, maxBytes int) (pb.JournalWriteServiceClient, *boundedJournalServer) {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer(grpc.MaxRecvMsgSize(maxBytes))
	service := &boundedJournalServer{maxBytes: maxBytes}
	pb.RegisterJournalWriteServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	connection, err := grpc.NewClient("passthrough:///journal-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := connection.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	return pb.NewJournalWriteServiceClient(connection), service
}

func TestSenderDrainsLargeBatchesWithinServerLimits(t *testing.T) {
	for _, maxBytes := range []int{defaultMaxRequestBytes, 128 << 10} {
		t.Run(fmt.Sprint(maxBytes), func(t *testing.T) {
			spool := openTestSpool(t)
			appendLargeEvents(t, spool)
			client, service := newBoundedJournalClient(t, maxBytes)
			sender := NewSender(client, spool, ProducerMetadata{NodeID: "node"}, 500,
				time.Minute, time.Second, NewMetrics("limits", spool))
			rejected := drainSender(t, sender, spool)
			stats, err := spool.Stats()
			if err != nil || stats.PendingEvents != 0 {
				t.Fatalf("oversized batch blocked delivery: %+v, %v", stats, err)
			}
			service.mu.Lock()
			defer service.mu.Unlock()
			if service.sequence != 500 || service.batches < 2 {
				t.Fatalf("delivery lost events or did not split batches: %+v", service)
			}
			if maxBytes == defaultMaxRequestBytes && rejected != 0 {
				t.Fatalf("default size limit must be respected before sending: %d rejections", rejected)
			}
			if maxBytes < defaultMaxRequestBytes && rejected == 0 {
				t.Fatal("smaller server limit was not exercised")
			}
		})
	}
}

func TestSenderKeepsSingleEventOnResourceExhaustion(t *testing.T) {
	spool := openTestSpool(t)
	if _, err := spool.AppendDocker(testEvent(time.Now(), "start"), []byte("event")); err != nil {
		t.Fatal(err)
	}
	client := &fakeJournalClient{appendErr: status.Error(codes.ResourceExhausted, "write queue full")}
	sender := NewSender(client, spool, ProducerMetadata{NodeID: "node"}, 1,
		time.Minute, time.Second, NewMetrics("busy", spool))
	pending, err := spool.Pending(1)
	if err != nil {
		t.Fatal(err)
	}
	if err = sender.send(context.Background(), pending); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("send() = %v", err)
	}
	stats, err := spool.Stats()
	if err != nil || stats.PendingEvents != 1 || sender.batchSize != 1 {
		t.Fatalf("rejected event lost or batch size invalid: %+v, %v, batch=%d", stats, err, sender.batchSize)
	}
}

func appendLargeEvents(t *testing.T, spool *Spool) {
	t.Helper()
	for i := range 500 {
		event := testEvent(time.Now(), "start")
		event.ActorName = strings.Repeat("a", 4096)
		event.Image = strings.Repeat("b", 255)
		if err := validateNormalized(event); err != nil {
			t.Fatal(err)
		}
		if _, err := spool.AppendDocker(event, []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
}

func drainSender(t *testing.T, sender *Sender, spool *Spool) int {
	t.Helper()
	rejected := 0
	for range 100 {
		pending, err := spool.Pending(sender.batchSize)
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) == 0 {
			return rejected
		}
		if err = sender.send(context.Background(), pending); err != nil {
			if status.Code(err) != codes.ResourceExhausted {
				t.Fatal(err)
			}
			rejected++
		}
	}
	t.Fatal("sender did not drain the spool within 100 attempts")
	return rejected
}
