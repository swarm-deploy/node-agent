package journal

import (
	"errors"
	"io"
	"maps"
	"path/filepath"
	"testing"
	"time"

	"github.com/docker/docker/api/types/events"
)

func nodeMessage(id, previous, current string, at time.Time) events.Message {
	return events.Message{
		Type: events.NodeEventType, Action: events.ActionUpdate, Scope: "swarm",
		Time: at.Unix(), TimeNano: at.UnixNano(),
		Actor: events.Actor{ID: id, Attributes: map[string]string{
			"name": id + "-host", "state.old": previous, "state.new": current,
			"private-label": "must-not-be-forwarded",
		}},
	}
}

func TestNormalizeNodeTransitions(t *testing.T) {
	at := time.Unix(1_700_000_000, 42).UTC()
	for _, tc := range []struct{ previous, current, action string }{
		{"ready", "down", "disconnected"},
		{"ready", "unknown", "disconnected"},
		{"ready", "disconnected", "disconnected"},
		{"down", "ready", "connected"},
		{"unknown", "ready", "connected"},
		{"disconnected", "ready", "connected"},
		{"ready", "ready", ""},
		{"down", "unknown", ""},
		{"", "ready", ""},
		{"ready", "", ""},
		{"", "", ""},
		{"invalid", "ready", ""},
		{"ready", "missing", ""},
	} {
		t.Run(tc.previous+"_to_"+tc.current, func(t *testing.T) {
			e, _, err := Normalize(nodeMessage("worker", tc.previous, tc.current, at))
			if tc.action == "" {
				if !errors.Is(err, errIgnoredEvent) {
					t.Fatalf("expected ignored event, got %v, %v", e, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]string{"previous_status": tc.previous, "status": tc.current}
			if e.Action != tc.action || e.ObjectType != "node" || e.Scope != "swarm" ||
				e.ActorId != "worker" || e.ActorName != "worker-host" ||
				!e.OccurredAt.AsTime().Equal(at) || !maps.Equal(want, e.Attributes) {
				t.Fatalf("unexpected normalized node event: %v", e)
			}
		})
	}
}

func TestNodeIdentityUsesTransitionNotObservation(t *testing.T) {
	at := time.Unix(1_700_000_000, 42).UTC()
	first := nodeMessage("worker", "ready", "down", at)
	for _, tc := range []struct {
		name   string
		change func(*events.Message)
		same   bool
	}{
		{"metadata", func(m *events.Message) {
			m.Actor.Attributes["name"] = "renamed"
			m.Actor.Attributes["version"] = "999"
		}, true},
		{"second disconnect", func(m *events.Message) { m.TimeNano++ }, false},
		{"other node", func(m *events.Message) { m.Actor.ID = "other" }, false},
		{"other state", func(m *events.Message) { m.Actor.Attributes["state.new"] = "unknown" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, err := Normalize(first)
			if err != nil {
				t.Fatal(err)
			}
			other := first
			other.Actor.Attributes = maps.Clone(first.Actor.Attributes)
			tc.change(&other)
			b, _, err := Normalize(other)
			if err != nil || (a.GetSourceEventId() == b.GetSourceEventId()) != tc.same {
				t.Fatalf("unexpected identity: %v, %v, %v", a, b, err)
			}
		})
	}
}

func TestNodeRemovalAndInvalidEnvelope(t *testing.T) {
	first := nodeMessage("worker", "", "", time.Now())
	first.Action = events.ActionRemove
	a, _, err := Normalize(first)
	if err != nil || a.Action != "removed" || len(a.Attributes) != 0 {
		t.Fatalf("removal must not imply a disconnect: %v, %v", a, err)
	}
	second := first
	second.TimeNano += int64(time.Second)
	second.Actor.Attributes = map[string]string{"name": "another-observation"}
	b, _, err := Normalize(second)
	if err != nil || a.GetSourceEventId() != b.GetSourceEventId() {
		t.Fatalf("removal identity changed between managers: %v, %v", b, err)
	}
	for _, invalid := range []events.Message{
		{Type: events.NodeEventType, Action: events.ActionRemove, Scope: "local", Actor: first.Actor},
		{Type: events.NodeEventType, Action: events.ActionRemove, Scope: "swarm"},
	} {
		if _, _, normalizeErr := Normalize(invalid); normalizeErr == nil {
			t.Fatal("accepted invalid node envelope")
		}
	}
}

func TestNodeTransitionsSurviveOverflowReplayAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spool.db")
	spool, err := OpenSpool(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := spool.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	at := time.Unix(1_700_000_000, 42).UTC()
	seed := dockerMessage(at, "seed")
	downA := nodeMessage("a", "ready", "down", at.Add(time.Second))
	downB := nodeMessage("b", "ready", "down", at.Add(2*time.Second))
	upA := nodeMessage("a", "down", "ready", at.Add(3*time.Second))
	docker := &fakeDockerEventClient{messages: []events.Message{seed, downA, downB, upA}}
	collector := NewCollector(docker, spool, NewMetrics("nodes", spool))
	if _, err = collector.handleMessage(seed); err != nil {
		t.Fatal(err)
	}
	stats, err := spool.Stats()
	if err != nil {
		t.Fatal(err)
	}
	spool.maxBytes = stats.PendingBytes
	if _, err = collector.handleMessage(downA); !errors.Is(err, ErrSpoolFull) {
		t.Fatalf("expected overflow, got %v", err)
	}
	spool.maxBytes = 1 << 20
	if err = spool.Acknowledge(1); err != nil {
		t.Fatal(err)
	}
	if err = collector.recordOverflow(t.Context()); err != nil {
		t.Fatal(err)
	}
	// The replay already contains recovery. The earlier disconnection must survive.
	if _, err = collector.collect(t.Context()); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if err = spool.Close(); err != nil {
		t.Fatal(err)
	}
	spool, err = OpenSpool(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	collector = NewCollector(docker, spool, NewMetrics("nodes_restarted", spool))
	if _, err = collector.collect(t.Context()); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	pending, err := spool.Pending(10)
	if err != nil || len(pending) != 4 || pending[0].Action != "spool_overflow" {
		t.Fatalf("unexpected replayed events: %v, %v", pending, err)
	}
	for i, message := range []events.Message{downA, downB, upA} {
		want, _, normalizeErr := Normalize(message)
		got := pending[i+1]
		if normalizeErr != nil || got.GetSourceEventId() != want.GetSourceEventId() ||
			!got.OccurredAt.AsTime().Equal(messageTime(message)) || got.Sequence != uint64(i+3) {
			t.Fatalf("lost, duplicated or retimed transition: %v, %v", got, normalizeErr)
		}
	}
}
