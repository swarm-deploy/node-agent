package journal

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

//nolint:gocognit // The test follows one durable spool lifecycle end to end.
func TestSpoolPersistsProducerAndOrdersEvents(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spool.db")
	spool, err := OpenSpool(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	producerID, err := spool.ProducerID()
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1_700_000_000, 42).UTC()
	first := testEvent(at, "start")
	first.Raw = []byte(`{"status":"start"}`)
	inserted, err := spool.AppendDocker(first, []byte("first"))
	if err != nil || !inserted {
		t.Fatalf("AppendDocker(first) = %v, %v", inserted, err)
	}
	inserted, err = spool.AppendDocker(first, []byte("first"))
	if err != nil || inserted {
		t.Fatalf("AppendDocker(replay) = %v, %v", inserted, err)
	}
	inserted, err = spool.AppendDocker(testEvent(at, "stop"), []byte("second"))
	if err != nil || !inserted {
		t.Fatalf("AppendDocker(second) = %v, %v", inserted, err)
	}
	inserted, err = spool.AppendDocker(testEvent(at.Add(-time.Nanosecond), "create"), []byte("old"))
	if err != nil || !inserted {
		t.Fatalf("AppendDocker(old) = %v, %v", inserted, err)
	}

	events, err := spool.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 3 || events[0].Sequence != 1 || events[1].Sequence != 2 || events[2].Sequence != 3 {
		t.Fatalf("Pending() = %+v, want sequences 1,2,3", events)
	}
	if string(events[0].Raw) != `{"status":"start"}` {
		t.Fatalf("Pending()[0].Raw = %q", events[0].Raw)
	}
	if err = spool.Acknowledge(1); err != nil {
		t.Fatal(err)
	}
	events, err = spool.Pending(10)
	if err != nil || len(events) != 2 || events[0].Sequence != 2 || events[1].Sequence != 3 {
		t.Fatalf("Pending() after ack = %+v, %v", events, err)
	}
	cursor, err := spool.CursorTime()
	if err != nil || !cursor.Equal(at) {
		t.Fatalf("CursorTime() = %s, %v, want %s", cursor, err, at)
	}
	if err = spool.Close(); err != nil {
		t.Fatal(err)
	}

	spool, err = OpenSpool(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	reopenedID, err := spool.ProducerID()
	if err != nil || reopenedID != producerID {
		t.Fatalf("ProducerID() = %q, %v, want %q", reopenedID, err, producerID)
	}
}

func TestSpoolLimitAndProducerRotation(t *testing.T) {
	spool, err := OpenSpool(filepath.Join(t.TempDir(), "spool.db"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()

	if _, err = spool.AppendDocker(testEvent(time.Now(), "start"), []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err = spool.Acknowledge(1); err != nil {
		t.Fatal(err)
	}
	if _, err = spool.AppendDocker(testEvent(time.Now().Add(time.Second), "stop"), []byte("two")); err != nil {
		t.Fatal(err)
	}
	oldID, _ := spool.ProducerID()
	rotated, err := spool.ReconcileServerAcknowledgement(0)
	if err != nil || !rotated {
		t.Fatalf("ReconcileServerAcknowledgement() = %v, %v", rotated, err)
	}
	newID, _ := spool.ProducerID()
	if oldID == newID {
		t.Fatal("producer id did not change")
	}
	events, err := spool.Pending(10)
	if err != nil || len(events) != 1 || events[0].Sequence != 1 {
		t.Fatalf("Pending() after rotation = %+v, %v", events, err)
	}

	small, err := OpenSpool(filepath.Join(t.TempDir(), "small.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer small.Close()
	_, err = small.AppendDocker(testEvent(time.Now(), "start"), []byte("event"))
	if !errors.Is(err, ErrSpoolFull) {
		t.Fatalf("AppendDocker() error = %v, want ErrSpoolFull", err)
	}
}

func testEvent(at time.Time, action string) *pb.IncomingEvent {
	return &pb.IncomingEvent{
		OccurredAt: timestamppb.New(at),
		Source:     "docker_events",
		Scope:      "local",
		ObjectType: "container",
		Action:     action,
	}
}
