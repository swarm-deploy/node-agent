package journal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"time"

	"github.com/docker/docker/api/types/events"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/swarm"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const nodeSnapshotRetryDelay = 5 * time.Second

type dockerNodeClient interface {
	Events(context.Context, events.ListOptions) (<-chan events.Message, <-chan error)
	NodeList(context.Context, swarm.NodeListOptions) ([]swarm.Node, error)
}

type nodeState struct {
	ID      string `json:"id"`
	Name    string `json:"name,omitempty"`
	Status  string `json:"status"`
	Version uint64 `json:"version"`
}

// NodeCollector journals ready-to-not-ready Swarm node transitions from managers.
type NodeCollector struct {
	docker  dockerNodeClient
	spool   *Spool
	metrics *Metrics
}

func NewNodeCollector(docker dockerNodeClient, spool *Spool, metrics *Metrics) *NodeCollector {
	return &NodeCollector{docker: docker, spool: spool, metrics: metrics}
}

func (c *NodeCollector) Run(ctx context.Context) error {
	backoff := retryBackoff{}
	for {
		collected, err := c.collect(ctx)
		if ctx.Err() != nil {
			return nil //nolint:nilerr // The stream error was caused by graceful context cancellation.
		}
		if collected {
			backoff.Reset()
		}
		if err != nil {
			c.metrics.collectorErrs.Inc()
			slog.Warn("Docker node event stream closed; reconnecting", slog.Any("err", err))
		}
		if err = backoff.Wait(ctx); err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
	}
}

//nolint:gocognit // Stream errors, snapshot retries, and cancellation share one ordered loop.
func (c *NodeCollector) collect(ctx context.Context) (bool, error) {
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	messages, errs := c.docker.Events(streamCtx, events.ListOptions{Filters: filters.NewArgs(
		filters.Arg("type", string(events.NodeEventType)),
	)})
	collected, reconcileErr := c.reconcile(ctx, time.Now())
	retryPending := reconcileErr != nil
	if reconcileErr != nil {
		c.metrics.collectorErrs.Inc()
		slog.Warn("failed to reconcile Swarm node snapshot", slog.Any("err", reconcileErr))
	}
	retryTicker := time.NewTicker(nodeSnapshotRetryDelay)
	defer retryTicker.Stop()

	for messages != nil || errs != nil {
		select {
		case <-ctx.Done():
			return collected, ctx.Err()
		case <-retryTicker.C:
			if !retryPending {
				continue
			}
			inserted, err := c.reconcile(ctx, time.Now())
			collected = collected || inserted
			retryPending = err != nil
			if err != nil {
				c.metrics.collectorErrs.Inc()
				slog.Warn("failed to retry Swarm node snapshot", slog.Any("err", err))
			}
		case message, open := <-messages:
			if !open {
				messages = nil
				continue
			}
			inserted, err := c.reconcile(ctx, messageTime(message))
			collected = collected || inserted
			retryPending = err != nil
			if err != nil {
				c.metrics.collectorErrs.Inc()
				slog.Warn(
					"failed to reconcile Swarm node event",
					slog.String("node_id", message.Actor.ID),
					slog.Any("err", err),
				)
			}
		case streamErr, open := <-errs:
			if !open {
				errs = nil
				continue
			}
			if streamErr != nil {
				return collected, streamErr
			}
		}
	}
	return collected, errors.New("docker node event stream closed without an error")
}

func (c *NodeCollector) reconcile(ctx context.Context, occurredAt time.Time) (bool, error) {
	nodes, err := c.docker.NodeList(ctx, swarm.NodeListOptions{})
	if err != nil {
		return false, fmt.Errorf("list Swarm nodes: %w", err)
	}
	previous, err := c.spool.nodeSnapshot()
	if err != nil {
		return false, fmt.Errorf("read Swarm node snapshot: %w", err)
	}
	current := snapshotNodeStates(nodes)
	nodeEvents := disconnectedNodeEvents(previous, current, occurredAt)
	if err = c.spool.commitNodeSnapshot(current, nodeEvents); err != nil {
		return false, fmt.Errorf("commit Swarm node snapshot: %w", err)
	}
	if len(nodeEvents) > 0 {
		c.metrics.collected.Add(float64(len(nodeEvents)))
	}
	return len(nodeEvents) > 0, nil
}

func snapshotNodeStates(nodes []swarm.Node) []nodeState {
	result := make([]nodeState, 0, len(nodes))
	for _, node := range nodes {
		result = append(result, nodeState{
			ID:      node.ID,
			Name:    node.Description.Hostname,
			Status:  string(node.Status.State),
			Version: node.Version.Index,
		})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

func disconnectedNodeEvents(previous, current []nodeState, occurredAt time.Time) []*pb.IncomingEvent {
	if len(previous) == 0 {
		return nil
	}
	currentByID := make(map[string]nodeState, len(current))
	for _, node := range current {
		currentByID[node.ID] = node
	}
	result := make([]*pb.IncomingEvent, 0)
	for _, old := range previous {
		if old.Status != string(swarm.NodeStateReady) {
			continue
		}
		node, exists := currentByID[old.ID]
		if exists && node.Status == string(swarm.NodeStateReady) {
			continue
		}
		if !exists {
			node = old
			node.Status = "missing"
		}
		result = append(result, disconnectedNodeEvent(node, occurredAt))
	}
	return result
}

func disconnectedNodeEvent(node nodeState, occurredAt time.Time) *pb.IncomingEvent {
	event := &pb.IncomingEvent{
		OccurredAt: timestamppb.New(occurredAt.UTC()),
		Source:     dockerEventsSource,
		Scope:      "swarm",
		ObjectType: string(events.NodeEventType),
		Action:     "disconnected",
		ActorId:    node.ID,
		ActorName:  node.Name,
		Attributes: map[string]string{"status": node.Status},
	}
	h := sha256.New()
	for _, value := range []string{
		event.Source,
		event.Scope,
		event.ObjectType,
		event.Action,
		event.ActorId,
		strconv.FormatUint(node.Version, 10),
		node.Status,
	} {
		writeHashString(h, value)
	}
	sourceEventID := hex.EncodeToString(h.Sum(nil))
	event.SourceEventId = &sourceEventID
	return event
}
