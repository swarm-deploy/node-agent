package resourcemetrics

import (
	"context"
	"slices"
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
			"com.docker.swarm.task.slot":    "7",
			"com.docker.compose.service":    "ignored",
		}, containerMeta{kind: pb.ContainerKind_SWARM_TASK, workload: "api", task: "task", slot: 7}},
		{"compose", map[string]string{
			"com.docker.compose.project": "web",
			"com.docker.compose.service": "api",
		}, containerMeta{kind: pb.ContainerKind_COMPOSE, workload: "web_api"}},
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
	running   []container.Summary
	listOpts  container.ListOptions
	eventOpts events.ListOptions
	events    chan events.Message
}

func (d *fakeDocker) ContainerList(_ context.Context, opts container.ListOptions) ([]container.Summary, error) {
	d.listOpts = opts
	return d.running, nil
}

func (d *fakeDocker) Events(_ context.Context, opts events.ListOptions) (<-chan events.Message, <-chan error) {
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
