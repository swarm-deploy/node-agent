package journal

import (
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSenderPreservesPendingProducerAcrossRejoin(t *testing.T) {
	db := filepath.Join(t.TempDir(), "spool.db")
	spool := openProcfsSpool(t, db)
	defer func() { _ = spool.Close() }()
	first := ProducerMetadata{NodeID: "original", EngineID: "engine"}
	second := ProducerMetadata{NodeID: "rejoined", EngineID: first.EngineID}
	current := ProducerMetadata{NodeID: second.NodeID, EngineID: "replacement"}
	bind := func(p ProducerMetadata) {
		t.Helper()
		spool = reopenProcfsSpool(t, spool, db)
		if err := spool.BindProducer(p); err != nil {
			t.Fatal(err)
		}
	}
	observe := func(p ProducerMetadata, boot string, pid uint64) {
		t.Helper()
		snapshot := procfsSnapshot{NodeID: p.NodeID, BootID: boot, Daemon: daemonProcess{PID: pid, StartTime: 42}}
		if _, err := spool.recordProcfs(snapshot, p.EngineID, procfsTimes{boot: time.Now(), daemon: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}

	bind(first)
	observe(first, bootA, 10)
	observe(first, bootB, 11)
	observe(first, bootB, 12)
	bind(ProducerMetadata{NodeID: "empty", EngineID: first.EngineID})
	bind(second)
	observe(second, bootB, 12)
	observe(second, bootB, 13)
	bind(current)
	if _, err := spool.AppendDocker(testEvent(time.Now(), "start"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	bind(current)

	client := &fakeJournalClient{appendErr: status.Error(codes.Unavailable, "offline")}
	sender := NewSender(client, spool, current, 10, time.Minute, time.Second, NewMetrics("rejoin", spool))
	if err := sender.send(t.Context(), pendingProcfs(t, spool)); status.Code(err) != codes.Unavailable {
		t.Fatalf("first attempt = %v", err)
	}
	client.appendErr = nil
	for i, tc := range []struct {
		owner  ProducerMetadata
		count  int
		action string
	}{
		{first, 2, "rebooted"},
		{second, 1, "restarted"},
		{current, 1, "start"},
	} {
		if err := sender.send(t.Context(), pendingProcfs(t, spool)); err != nil {
			t.Fatal(err)
		}
		r := client.appendRequest
		if r.Producer.NodeId != tc.owner.NodeID || r.Producer.EngineId != tc.owner.EngineID ||
			len(r.Events) != tc.count || r.Events[0].Action != tc.action {
			t.Fatalf("batch %d: %v", i, r)
		}
	}
	if left := pendingProcfs(t, spool); len(left) != 0 {
		t.Fatalf("undelivered events: %v", left)
	}
}

func TestProducerBoundaryAfterPartialAckAndRotation(t *testing.T) {
	spool := openTestSpool(t)
	old := ProducerMetadata{NodeID: "old"}
	current := ProducerMetadata{NodeID: "new"}
	for _, owner := range []ProducerMetadata{old, current} {
		if err := spool.BindProducer(owner); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := spool.AppendCollector(CollectorEvent("gap_detected", time.Now())); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := spool.Acknowledge(1); err != nil {
		t.Fatal(err)
	}
	if rotated, err := spool.ReconcileServerAcknowledgement(0); !rotated || err != nil {
		t.Fatalf("rotate: %v, %v", rotated, err)
	}
	client := &fakeJournalClient{}
	sender := NewSender(client, spool, current, 10, time.Minute, time.Second, NewMetrics("rotate", spool))
	for _, want := range []struct {
		node  string
		count int
		first uint64
	}{
		{old.NodeID, 1, 1},
		{current.NodeID, 2, 2},
	} {
		if err := sender.send(t.Context(), pendingProcfs(t, spool)); err != nil {
			t.Fatal(err)
		}
		r := client.appendRequest
		if r.Producer.NodeId != want.node || len(r.Events) != want.count || r.Events[0].Sequence != want.first {
			t.Fatalf("expected %+v after rotation, got %v", want, r)
		}
	}
}
