package journal

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"

	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
)

const (
	nodeActionConnected    = "connected"
	nodeActionDisconnected = "disconnected"
	nodeActionRemoved      = "removed"
	nodeStateReady         = "ready"
)

func normalizedNodeAction(action string, source map[string]string) (string, map[string]string, bool) {
	if action == actionRemove {
		return nodeActionRemoved, map[string]string{}, true
	}
	if action != actionUpdate {
		return "", nil, false
	}
	previous, current := source["state.old"], source["state.new"]
	switch {
	case previous == nodeStateReady && disconnectedNodeState(current):
		action = nodeActionDisconnected
	case disconnectedNodeState(previous) && current == nodeStateReady:
		action = nodeActionConnected
	default:
		return "", nil, false
	}
	return action, map[string]string{"previous_status": previous, "status": current}, true
}

func disconnectedNodeState(state string) bool {
	switch state {
	case "unknown", "down", "disconnected":
		return true
	default:
		return false
	}
}

func nodeSourceEventID(event *pb.IncomingEvent) string {
	h := sha256.New()
	for _, value := range []string{event.Source, event.Scope, event.ObjectType, event.Action, event.ActorId} {
		writeHashString(h, value)
	}
	if event.Action != nodeActionRemoved {
		// Docker supplies the Swarm update timestamp, identical across managers.
		// Names and unrelated attributes are not part of transition identity.
		for _, value := range []string{
			strconv.FormatInt(event.OccurredAt.AsTime().UnixNano(), 10),
			event.Attributes["previous_status"], event.Attributes["status"],
		} {
			writeHashString(h, value)
		}
	}
	// A node ID can only be removed once; removal observation times may differ.
	return hex.EncodeToString(h.Sum(nil))
}
