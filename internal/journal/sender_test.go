package journal

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeJournalClient struct {
	appendRequest    *pb.AppendEventsRequest
	heartbeatRequest *pb.HeartbeatRequest
	appendResponse   *pb.AppendEventsResponse
	appendErr        error
}

func (c *fakeJournalClient) AppendEvents(
	_ context.Context,
	request *pb.AppendEventsRequest,
	_ ...grpc.CallOption,
) (*pb.AppendEventsResponse, error) {
	c.appendRequest = request
	if c.appendErr != nil {
		return nil, c.appendErr
	}
	if c.appendResponse != nil {
		return c.appendResponse, nil
	}
	return &pb.AppendEventsResponse{
		AcknowledgedSequence: request.Events[len(request.Events)-1].Sequence,
		Ingested:             uint32(len(request.Events)),
	}, nil
}

func TestSenderReconcilesSequenceFailure(t *testing.T) {
	spool, err := OpenSpool(filepath.Join(t.TempDir(), "spool.db"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	if _, err = spool.AppendDocker(testEvent(time.Now(), "start"), []byte("one")); err != nil {
		t.Fatal(err)
	}
	if _, err = spool.AppendDocker(testEvent(time.Now().Add(time.Second), "stop"), []byte("two")); err != nil {
		t.Fatal(err)
	}
	failureStatus, err := status.New(codes.FailedPrecondition, "sequence gap").WithDetails(&pb.SequenceFailure{
		ExpectedSequence:     2,
		AcknowledgedSequence: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	client := &fakeJournalClient{appendErr: failureStatus.Err()}
	sender := NewSender(
		client,
		spool,
		ProducerMetadata{NodeID: "node-id"},
		100,
		time.Minute,
		time.Second,
		NewMetrics("test_sequence", spool),
	)
	eventsInSpool, _ := spool.Pending(100)
	if err = sender.send(context.Background(), eventsInSpool); err != nil {
		t.Fatal(err)
	}
	eventsInSpool, err = spool.Pending(100)
	if err != nil || len(eventsInSpool) != 1 || eventsInSpool[0].Sequence != 2 {
		t.Fatalf("Pending() = %+v, %v, want sequence 2", eventsInSpool, err)
	}
}

func (c *fakeJournalClient) Heartbeat(
	_ context.Context,
	request *pb.HeartbeatRequest,
	_ ...grpc.CallOption,
) (*pb.HeartbeatResponse, error) {
	c.heartbeatRequest = request
	return &pb.HeartbeatResponse{}, nil
}

func TestSenderSendsAndAcknowledgesBatch(t *testing.T) {
	spool, err := OpenSpool(filepath.Join(t.TempDir(), "spool.db"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	if _, err = spool.AppendDocker(testEvent(time.Now(), "start"), []byte("event")); err != nil {
		t.Fatal(err)
	}
	metrics := NewMetrics("test", spool)
	client := &fakeJournalClient{}
	sender := NewSender(
		client,
		spool,
		ProducerMetadata{NodeID: "node-id", NodeName: "node", EngineID: "engine", AgentVersion: "v1"},
		100,
		time.Minute,
		time.Second,
		metrics,
	)

	events, err := spool.Pending(100)
	if err != nil {
		t.Fatal(err)
	}
	if err = sender.send(context.Background(), events); err != nil {
		t.Fatal(err)
	}
	if client.appendRequest == nil ||
		client.appendRequest.Producer.NodeId != "node-id" ||
		client.appendRequest.Producer.Id == "" {
		t.Fatalf("AppendEvents request = %+v", client.appendRequest)
	}
	stats, err := spool.Stats()
	if err != nil || stats.PendingEvents != 0 {
		t.Fatalf("spool stats = %+v, %v", stats, err)
	}
	if err = sender.heartbeat(context.Background()); err != nil {
		t.Fatal(err)
	}
	if client.heartbeatRequest == nil || client.heartbeatRequest.Producer.Id != client.appendRequest.Producer.Id {
		t.Fatalf("Heartbeat request = %+v", client.heartbeatRequest)
	}
}
