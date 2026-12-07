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

// CI runs this against the released journal server with a temporary SQLite database.
func TestServiceDeliveryAcrossManagers(t *testing.T) {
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

	read := pb.NewJournalReadServiceClient(conn)
	write := pb.NewJournalWriteServiceClient(conn)
	at := time.Now().Add(-time.Minute)
	name := "web_" + uuid.NewString()
	update := serviceMessage(events.ActionUpdate)
	update.Time, update.TimeNano = at.Unix(), at.UnixNano()
	update.Actor.ID, update.Actor.Attributes["name"] = uuid.NewString(), name
	create := update
	create.Action, create.TimeNano = events.ActionCreate, update.TimeNano-1
	remove := update
	remove.Action, remove.TimeNano = events.ActionRemove, update.TimeNano+1
	laterRemove := remove
	laterRemove.Time++
	laterRemove.TimeNano += int64(time.Second)
	laterRemove.Actor.Attributes = map[string]string{"name": name, "manager-local": "different"}

	deliverServiceBatch(t, ctx, write, read, "manager-a", create, update, remove)
	deliverServiceBatch(t, ctx, write, read, "manager-b", update, laterRemove)

	for _, tc := range []struct {
		action   string
		reason   string
		severity pb.Severity
		message  events.Message
	}{
		{"update", "service_update_paused", pb.Severity_SEVERITY_ERROR, update},
		{"remove", "service_removed", pb.Severity_SEVERITY_INFO, remove},
	} {
		result, searchErr := read.SearchEvents(ctx, &pb.SearchEventsRequest{
			From:         timestamppb.New(at),
			ObjectTypes:  []string{"service"},
			Actions:      []string{tc.action},
			ServiceNames: []string{name},
		})
		if searchErr != nil || len(result.GetEvents()) != 1 {
			t.Fatalf("SearchEvents(%s) = %v, %v; want one row", tc.action, result, searchErr)
		}
		row := result.Events[0]
		want, _, normalizeErr := Normalize(tc.message)
		if normalizeErr != nil {
			t.Fatal(normalizeErr)
		}
		e := row.GetEvent()
		if row.NodeId != "manager-a" || row.Severity != tc.severity || row.SeverityReason != tc.reason ||
			e.GetSourceEventId() != want.GetSourceEventId() || e.ActorId != want.ActorId || e.ServiceName != name ||
			e.Action != tc.action || !e.OccurredAt.AsTime().Equal(want.OccurredAt.AsTime()) ||
			!maps.Equal(e.Attributes, want.Attributes) {
			t.Fatalf("unexpected authoritative %s record: %v", tc.action, row)
		}
		t.Logf("%s: one row, source_event_id=%s, reason=%s", tc.action, e.GetSourceEventId(), row.SeverityReason)
	}
}

func deliverServiceBatch(t *testing.T, ctx context.Context, write pb.JournalWriteServiceClient,
	read pb.JournalReadServiceClient, node string, messages ...events.Message,
) {
	t.Helper()
	spool := openTestSpool(t)
	metrics := NewMetrics("service_delivery", spool)
	collector := NewCollector(nil, spool, metrics)
	// Replay the retained stream before delivery. Only the first pass occupies spool positions.
	for pass := range 2 {
		for _, message := range messages {
			inserted, err := collector.handleMessage(message)
			if err != nil || inserted != (pass == 0) {
				t.Fatalf("%s collect %s (pass %d) = %v, %v", node, message.Action, pass, inserted, err)
			}
		}
	}
	batch, err := spool.Pending(10)
	if err != nil || len(batch) != len(messages) {
		t.Fatalf("%s pending = %v, %v", node, batch, err)
	}
	sender := NewSender(write, spool, ProducerMetadata{NodeID: node, EngineID: node + "-engine"},
		10, time.Minute, 20*time.Second, metrics)
	if err = sender.send(ctx, batch); err != nil {
		t.Fatal(err)
	}
	producerID, err := spool.ProducerID()
	if err != nil {
		t.Fatal(err)
	}
	p, err := read.GetProducer(ctx, &pb.GetProducerRequest{Id: producerID})
	if err != nil || p.GetProducer().GetLastSequence() != uint64(len(messages)) {
		t.Fatalf("%s durable producer state = %v, %v", node, p, err)
	}
	ack, _, err := spool.sequences()
	if err != nil || ack != p.Producer.LastSequence {
		t.Fatalf("%s spool acknowledgement = %d, %v", node, ack, err)
	}
	t.Logf("%s acknowledged sequence %d", node, ack)
}
