package journal

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/docker/docker/api/types/events"
	"github.com/docker/docker/api/types/swarm"
)

type fakeDockerNodeClient struct {
	nodes []swarm.Node
}

func (c *fakeDockerNodeClient) Events(context.Context, events.ListOptions) (<-chan events.Message, <-chan error) {
	return make(chan events.Message), make(chan error)
}

func (c *fakeDockerNodeClient) NodeList(context.Context, swarm.NodeListOptions) ([]swarm.Node, error) {
	return c.nodes, nil
}

func TestNodeCollectorJournalsReadyToNotReadyTransitions(t *testing.T) {
	spool, err := OpenSpool(filepath.Join(t.TempDir(), "spool.db"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	docker := &fakeDockerNodeClient{nodes: []swarm.Node{testNode("worker", "worker-1", swarm.NodeStateReady, 1)}}
	collector := NewNodeCollector(docker, spool, NewMetrics("test_nodes", spool))
	at := time.Unix(1_700_000_000, 42).UTC()
	inserted, err := collector.reconcile(context.Background(), at)
	if err != nil || inserted {
		t.Fatalf("initial reconcile = %v, %v; want baseline only", inserted, err)
	}
	docker.nodes = []swarm.Node{testNode("worker", "worker-1", swarm.NodeStateDown, 2)}
	inserted, err = collector.reconcile(context.Background(), at.Add(time.Second))
	if err != nil || !inserted {
		t.Fatalf("disconnect reconcile = %v, %v", inserted, err)
	}
	inserted, err = collector.reconcile(context.Background(), at.Add(2*time.Second))
	if err != nil || inserted {
		t.Fatalf("repeated down reconcile = %v, %v; want no duplicate", inserted, err)
	}
	pending, err := spool.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 {
		t.Fatalf("Pending() = %d events, want 1", len(pending))
	}
	event := pending[0]
	if event.ObjectType != "node" || event.Action != "disconnected" || event.Scope != "swarm" ||
		event.ActorId != "worker" || event.ActorName != "worker-1" || event.Attributes["status"] != "down" ||
		event.GetSourceEventId() == "" {
		t.Fatalf("unexpected node event: %+v", event)
	}
}

func TestNodeCollectorTreatsMissingReadyNodeAsDisconnected(t *testing.T) {
	spool, err := OpenSpool(filepath.Join(t.TempDir(), "spool.db"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	docker := &fakeDockerNodeClient{nodes: []swarm.Node{testNode("worker", "worker-1", swarm.NodeStateReady, 7)}}
	collector := NewNodeCollector(docker, spool, NewMetrics("test_missing_node", spool))
	if _, err = collector.reconcile(context.Background(), time.Now()); err != nil {
		t.Fatal(err)
	}
	docker.nodes = nil
	if inserted, reconcileErr := collector.reconcile(context.Background(), time.Now()); reconcileErr != nil || !inserted {
		t.Fatalf("missing reconcile = %v, %v", inserted, reconcileErr)
	}
	pending, err := spool.Pending(10)
	if err != nil || len(pending) != 1 || pending[0].Attributes["status"] != "missing" {
		t.Fatalf("Pending() = %+v, %v", pending, err)
	}
}

func TestDisconnectedNodeSourceIDIsStableAcrossManagers(t *testing.T) {
	at := time.Unix(1_700_000_000, 42).UTC()
	first := disconnectedNodeEvent(nodeState{ID: "worker", Name: "worker-1", Status: "down", Version: 9}, at)
	second := disconnectedNodeEvent(
		nodeState{ID: "worker", Name: "worker-1", Status: "down", Version: 9},
		at.Add(time.Second),
	)
	if first.GetSourceEventId() != second.GetSourceEventId() {
		t.Fatalf("source IDs differ: %q != %q", first.GetSourceEventId(), second.GetSourceEventId())
	}
	third := disconnectedNodeEvent(nodeState{ID: "worker", Name: "worker-1", Status: "down", Version: 10}, at)
	if first.GetSourceEventId() == third.GetSourceEventId() {
		t.Fatal("separate node transitions received the same source ID")
	}
}

func testNode(id, hostname string, status swarm.NodeState, version uint64) swarm.Node {
	return swarm.Node{
		ID:          id,
		Meta:        swarm.Meta{Version: swarm.Version{Index: version}},
		Description: swarm.NodeDescription{Hostname: hostname},
		Status:      swarm.NodeStatus{State: status},
	}
}
