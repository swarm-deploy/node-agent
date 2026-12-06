package resourcemetrics

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/events"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
)

func TestClassify(t *testing.T) {
	for _, tc := range []struct {
		name   string
		labels map[string]string
		want   containerMeta
	}{
		{"swarm", map[string]string{
			"com.docker.swarm.task.id":      "task",
			"com.docker.swarm.service.name": "api",
			"com.docker.swarm.task.name":    "api.7.task",
			"com.docker.swarm.node.id":      "node",
			"com.docker.compose.service":    "ignored",
		}, containerMeta{kind: pb.ContainerKind_SWARM_TASK, workload: "api", task: "task", slot: 7}},
		{"compose", map[string]string{
			"com.docker.compose.project": "web",
			"com.docker.compose.service": "api",
		}, containerMeta{kind: pb.ContainerKind_COMPOSE, workload: "web_api"}},
		{"compose without project", map[string]string{
			"com.docker.compose.service": "api",
		}, containerMeta{kind: pb.ContainerKind_COMPOSE, workload: "api"}},
		{"standalone", nil, containerMeta{kind: pb.ContainerKind_STANDALONE, workload: "box"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := classify("/box", tc.labels); got != tc.want {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

type fakeDocker struct {
	mu        sync.Mutex
	running   []container.Summary
	listOpts  container.ListOptions
	eventOpts events.ListOptions
	events    chan events.Message
}

func (d *fakeDocker) ContainerList(_ context.Context, opts container.ListOptions) ([]container.Summary, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.listOpts = opts
	return d.running, nil
}

func (d *fakeDocker) Events(_ context.Context, opts events.ListOptions) (<-chan events.Message, <-chan error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.eventOpts = opts
	return d.events, nil
}

func TestCacheLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		docker := &fakeDocker{
			running: []container.Summary{{ID: "old", Names: []string{"/old"}}},
			events:  make(chan events.Message),
		}
		c := containerCache{docker: docker}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c.reconcile(ctx)
		old := c.snapshot()["old"]
		if old == nil || old.workload != "old" ||
			!slices.Equal(docker.listOpts.Filters.Get("status"), []string{"running"}) {
			t.Fatal("initial running list", old, docker.listOpts)
		}
		docker.running = append(docker.running, container.Summary{ID: "missed", Names: []string{"/missed"}})
		go c.watch(ctx, time.Now())
		synctest.Wait()
		filter := docker.eventOpts.Filters.Get("event")
		slices.Sort(filter)
		if !slices.Equal(filter, []string{"destroy", "die", "start"}) ||
			!slices.Equal(docker.eventOpts.Filters.Get("type"), []string{"container"}) ||
			docker.eventOpts.Since == "" {
			t.Fatal(docker.eventOpts)
		}
		for _, action := range []events.Action{events.ActionDie, events.ActionDestroy} {
			docker.events <- events.Message{
				Action: events.ActionStart,
				Actor:  events.Actor{ID: "new", Attributes: map[string]string{"name": "new"}},
			}
			synctest.Wait()
			if got := c.snapshot()["new"]; got == nil || got.workload != "new" {
				t.Fatal("missing started container")
			}
			docker.events <- events.Message{Action: action, Actor: events.Actor{ID: "new"}}
			synctest.Wait()
			if _, ok := c.snapshot()["new"]; ok {
				t.Fatal("stale container after", action)
			}
		}
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if got := c.snapshot(); got["old"] != old || got["missed"] == nil {
			t.Fatal("periodic reconciliation", got)
		}
	})
}

func TestSwarmSlot(t *testing.T) {
	for _, tc := range []struct {
		name, service, taskName, node string
		want                          uint32
	}{
		{"replicated", "api", "api.7.task", "node", 7},
		{"dotted service", "stack.api.v2", "stack.api.v2.42.task", "node", 42},
		{"global", "api", "api.node.task", "node", 0},
		{"numeric global node", "api", "api.123.task", "123", 0},
		{"wrong service", "api", "other.7.task", "node", 0},
		{"wrong task", "api", "api.7.other", "node", 0},
		{"missing task name", "api", "", "node", 0},
		{"empty slot", "api", "api..task", "node", 0},
		{"negative slot", "api", "api.-1.task", "node", 0},
		{"invalid slot", "api", "api.bad.task", "node", 0},
		{"extra component", "api", "api.7.extra.task", "node", 0},
		{"overflow", "api", "api.4294967296.task", "node", 0},
		{"max slot", "api", "api.4294967295.task", "node", 4294967295},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := classify("/ignored", map[string]string{
				"com.docker.swarm.service.name": tc.service,
				"com.docker.swarm.task.name":    tc.taskName,
				"com.docker.swarm.task.id":      "task",
				"com.docker.swarm.node.id":      tc.node,
				"com.docker.swarm.task.slot":    "99", // Not a Swarm system label.
			})
			want := containerMeta{kind: pb.ContainerKind_SWARM_TASK, workload: tc.service, task: "task", slot: tc.want}
			if got != want {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}

func TestCacheReconnectReconciles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		docker := &fakeDocker{
			running: []container.Summary{{ID: "old", Names: []string{"/old"}}},
			events:  make(chan events.Message),
		}
		c := containerCache{docker: docker}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c.reconcile(ctx)
		since := time.Now()
		go c.watch(ctx, since)
		synctest.Wait()
		close(docker.events)
		synctest.Wait()
		// These changes happen while watch is waiting to reconnect.
		docker.mu.Lock()
		docker.events = make(chan events.Message)
		docker.running = []container.Summary{{ID: "missed", Names: []string{"/missed"}}}
		docker.mu.Unlock()
		time.Sleep(reconnectDelay)
		synctest.Wait()
		if got := c.snapshot(); len(got) != 1 || got["missed"] == nil {
			t.Fatal("reconnect did not reconcile running containers", got)
		}
		if docker.eventOpts.Since != since.Add(reconnectDelay).Format(time.RFC3339Nano) {
			t.Fatal("reconnect did not advance event cursor", docker.eventOpts.Since)
		}
		docker.events <- events.Message{
			Action: events.ActionStart,
			Actor:  events.Actor{ID: "new", Attributes: map[string]string{"name": "new"}},
		}
		synctest.Wait()
		if c.snapshot()["new"] == nil {
			t.Fatal("reconnected stream did not receive events")
		}
	})
}
