package resourcemetrics

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/events"
	"github.com/docker/docker/api/types/filters"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
)

const (
	listTimeout       = 10 * time.Second
	reconnectDelay    = 5 * time.Second
	reconcileInterval = 5 * time.Minute
)

type dockerClient interface {
	ContainerList(context.Context, container.ListOptions) ([]container.Summary, error)
	Events(context.Context, events.ListOptions) (<-chan events.Message, <-chan error)
}

type containerMeta struct {
	kind           pb.ContainerKind
	workload, task string
	slot           uint32
}

func classify(name string, labels map[string]string) containerMeta {
	if task := labels["com.docker.swarm.task.id"]; task != "" {
		return containerMeta{
			kind:     pb.ContainerKind_SWARM_TASK,
			workload: labels["com.docker.swarm.service.name"],
			task:     task,
			slot:     swarmSlot(labels),
		}
	}
	if service := labels["com.docker.compose.service"]; service != "" {
		workload := service
		if project := labels["com.docker.compose.project"]; project != "" {
			workload = project + "_" + service
		}
		return containerMeta{
			kind:     pb.ContainerKind_COMPOSE,
			workload: workload,
		}
	}
	return containerMeta{kind: pb.ContainerKind_STANDALONE, workload: strings.TrimPrefix(name, "/")}
}

func swarmSlot(labels map[string]string) uint32 {
	name, ok := strings.CutPrefix(labels["com.docker.swarm.task.name"], labels["com.docker.swarm.service.name"]+".")
	if !ok {
		return 0
	}
	slot, ok := strings.CutSuffix(name, "."+labels["com.docker.swarm.task.id"])
	if !ok || slot == labels["com.docker.swarm.node.id"] {
		return 0
	}
	n, err := strconv.ParseUint(slot, 10, 32)
	if err != nil {
		return 0
	}
	return uint32(n)
}

type containerCache struct {
	docker dockerClient
	mu     sync.RWMutex
	byID   map[string]*containerMeta
}

func (c *containerCache) snapshot() map[string]*containerMeta {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return maps.Clone(c.byID)
}

func (c *containerCache) reconcile(ctx context.Context) {
	listCtx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	running, err := c.docker.ContainerList(
		listCtx,
		container.ListOptions{Filters: filters.NewArgs(filters.Arg("status", "running"))},
	)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("failed to list running containers for resource metrics", slog.Any("err", err))
		}
		return
	}
	next := make(map[string]*containerMeta, len(running))
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, item := range running {
		var name string
		if len(item.Names) > 0 {
			name = item.Names[0]
		}
		meta := classify(name, item.Labels)
		// Keep the baseline for a container already present in the last snapshot.
		if prev := c.byID[item.ID]; prev != nil && *prev == meta {
			next[item.ID] = prev
		} else {
			next[item.ID] = &meta
		}
	}
	c.byID = next
}

func (c *containerCache) apply(event events.Message) {
	c.mu.Lock()
	defer c.mu.Unlock()
	//nolint:exhaustive // The subscription supplies only start, die and destroy events.
	switch event.Action {
	case events.ActionStart:
		meta := classify(event.Actor.Attributes["name"], event.Actor.Attributes)
		c.byID[event.Actor.ID] = &meta
	case events.ActionDie, events.ActionDestroy:
		delete(c.byID, event.Actor.ID)
	}
}

func (c *containerCache) watch(ctx context.Context, since time.Time) {
	for ctx.Err() == nil {
		err := c.stream(ctx, since)
		if ctx.Err() != nil {
			return
		}
		slog.Warn("resource metrics Docker event stream closed", slog.Any("err", err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(reconnectDelay):
		}
		since = time.Now()
		c.reconcile(ctx)
	}
}

func (c *containerCache) stream(ctx context.Context, since time.Time) error {
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	opts := events.ListOptions{
		Since: since.Format(time.RFC3339Nano),
		Filters: filters.NewArgs(
			filters.Arg("type", "container"),
			filters.Arg("event", "start"),
			filters.Arg("event", "die"),
			filters.Arg("event", "destroy"),
		),
	}
	messages, errs := c.docker.Events(streamCtx, opts)
	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			c.reconcile(ctx)
		case err := <-errs:
			return err
		case event, ok := <-messages:
			if !ok {
				return errors.New("container event channel closed")
			}
			c.apply(event)
		}
	}
}
