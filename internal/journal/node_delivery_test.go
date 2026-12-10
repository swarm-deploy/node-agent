package journal

import (
	"context"
	"maps"
	"os"
	"testing"
	"time"

	"github.com/docker/docker/api/types/events"
	"github.com/google/uuid"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestNodeDeliveryAcrossManagers(t *testing.T) {
	endpoint := os.Getenv("NODE_JOURNAL_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("set NODE_JOURNAL_TEST_ENDPOINT to an isolated node-journal server")
	}
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	read, write := pb.NewJournalReadServiceClient(conn), pb.NewJournalWriteServiceClient(conn)
	at := time.Now().Add(-time.Minute).UTC()
	id := uuid.NewString()
	messages := []events.Message{
		nodeMessage(id, "ready", "down", at),
		nodeMessage(id, "down", "ready", at.Add(time.Second)),
		nodeMessage(id, "ready", "down", at.Add(2*time.Second)),
		nodeMessage(id, "", "", at.Add(3*time.Second)),
	}
	messages[3].Action = events.ActionRemove
	deliverEventBatch(t, ctx, write, read, "manager-a", messages...)
	other := make([]events.Message, len(messages))
	for i, message := range messages {
		other[i] = message
		other[i].Actor.Attributes = maps.Clone(message.Actor.Attributes)
		other[i].Actor.Attributes["name"] = "different-observation"
		other[i].Actor.Attributes["unrelated-version"] = "999"
	}
	other[3].TimeNano += int64(time.Second)
	deliverEventBatch(t, ctx, write, read, "manager-b", other...)
	page, err := read.SearchEvents(ctx, &pb.SearchEventsRequest{
		From: timestamppb.New(at), NodeIds: []string{id}, SortOrder: pb.SortOrder_SORT_ORDER_ASC,
	})
	if err != nil || len(page.GetEvents()) != len(messages) {
		t.Fatalf("target-node search lost or duplicated events: %v, %v", page, err)
	}
	for i, row := range page.Events {
		want, _, normalizeErr := Normalize(messages[i])
		if normalizeErr != nil {
			t.Fatal(normalizeErr)
		}
		e := row.Event
		severity := pb.Severity_SEVERITY_INFO
		if want.Action == "disconnected" {
			severity = pb.Severity_SEVERITY_ERROR
		}
		if row.NodeId != id || e.ActorId != id || e.Action != want.Action ||
			row.SeverityReason != "node_"+want.Action || row.Severity != severity ||
			e.GetSourceEventId() != want.GetSourceEventId() || !maps.Equal(e.Attributes, want.Attributes) ||
			!e.OccurredAt.AsTime().Equal(want.OccurredAt.AsTime()) {
			t.Fatalf("unexpected authoritative node record: %v", row)
		}
		producer, getErr := read.GetProducer(ctx, &pb.GetProducerRequest{Id: row.ProducerId})
		if getErr != nil || producer.GetProducer().GetMetadata().GetNodeId() != "manager-a" {
			t.Fatalf("observer identity was lost: %v, %v", producer, getErr)
		}
	}
}
