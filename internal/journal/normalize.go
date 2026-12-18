package journal

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/docker/docker/api/types/events"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	stackNameLabel     = "com.docker.stack.namespace"
	serviceNameLabel   = "com.docker.swarm.service.name"
	taskIDLabel        = "com.docker.swarm.task.id"
	taskNameLabel      = "com.docker.swarm.task.name"
	actionCreate       = "create"
	actionDestroy      = "destroy"
	actionRemove       = "remove"
	actionUpdate       = "update"
	dockerEventsSource = "docker_events"
	localScope         = "local"
)

var errIgnoredEvent = errors.New("docker event is not journaled")

func Normalize(message events.Message) (*pb.IncomingEvent, []byte, error) {
	fingerprint := dockerEventFingerprint(message)
	action, attributes, ok := normalizedAction(message.Type, string(message.Action), message.Actor.Attributes)
	if !ok {
		return nil, fingerprint, errIgnoredEvent
	}
	occurredAt := time.Unix(message.Time, 0).UTC()
	if message.TimeNano > 0 {
		occurredAt = time.Unix(0, message.TimeNano).UTC()
	}
	actorAttributes := message.Actor.Attributes
	event := &pb.IncomingEvent{
		OccurredAt: timestamppb.New(occurredAt),
		Source:     dockerEventsSource,
		Scope:      message.Scope,
		ObjectType: string(message.Type),
		Action:     action,
		ActorId:    message.Actor.ID,
		ActorName:  actorAttributes["name"],
		Attributes: attributes,
	}
	if event.Scope == "" {
		event.Scope = localScope
	}
	//nolint:exhaustive // Only event types with additional normalized fields need enrichment.
	switch message.Type {
	case events.ContainerEventType:
		event.StackName = actorAttributes[stackNameLabel]
		event.ServiceName = actorAttributes[serviceNameLabel]
		event.TaskId = actorAttributes[taskIDLabel]
		event.TaskName = actorAttributes[taskNameLabel]
		event.ContainerId = message.Actor.ID
		event.Image = actorAttributes["image"]
		if value, exists := actorAttributes["exitCode"]; exists {
			exitCode, err := strconv.ParseInt(value, 10, 32)
			if err == nil {
				parsed := int32(exitCode)
				event.ExitCode = &parsed
			}
		}
	case events.ServiceEventType:
		if event.Scope != "swarm" || event.ActorId == "" {
			return nil, fingerprint, errors.New("swarm service event requires swarm scope and a service ID")
		}
		event.ServiceName = event.ActorName
	case events.NodeEventType:
		if event.Scope != "swarm" || strings.TrimSpace(event.ActorId) == "" {
			return nil, fingerprint, errors.New("swarm node event requires swarm scope and a node ID")
		}
	case events.NetworkEventType:
		event.ContainerId = actorAttributes["container"]
	case events.ImageEventType:
		event.Image = firstNonEmpty(actorAttributes["name"], actorAttributes["image"], message.Actor.ID)
	default:
	}
	if err := validateNormalized(event); err != nil {
		return nil, fingerprint, err
	}
	sourceID := sourceEventID(event, fingerprint)
	event.SourceEventId = &sourceID
	return event, fingerprint, nil
}

func sourceEventID(event *pb.IncomingEvent, fingerprint []byte) string {
	if event.ObjectType == string(events.NodeEventType) {
		return nodeSourceEventID(event)
	}
	if event.ObjectType == string(events.ServiceEventType) && event.Action == actionRemove {
		// A service ID is removed only once. Managers can observe it at different times.
		h := sha256.New()
		for _, field := range []string{event.Source, event.Scope, event.ObjectType, event.Action, event.ActorId} {
			writeHashString(h, field)
		}
		return hex.EncodeToString(h.Sum(nil))
	}
	return hex.EncodeToString(fingerprint)
}

func dockerEventFingerprint(message events.Message) []byte {
	h := sha256.New()
	writeHashString(h, string(message.Type))
	writeHashString(h, string(message.Action))
	writeHashString(h, message.Actor.ID)
	writeHashString(h, message.Scope)
	writeHashString(h, strconv.FormatInt(message.Time, 10))
	writeHashString(h, strconv.FormatInt(message.TimeNano, 10))
	keys := make([]string, 0, len(message.Actor.Attributes))
	for key := range message.Actor.Attributes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		writeHashString(h, key)
		writeHashString(h, message.Actor.Attributes[key])
	}
	return h.Sum(nil)
}

func writeHashString(h hash.Hash, value string) {
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(value)))
	_, _ = h.Write(size[:])
	_, _ = h.Write([]byte(value))
}

func CollectorEvent(action string, occurredAt time.Time) *pb.IncomingEvent {
	return &pb.IncomingEvent{
		OccurredAt: timestamppb.New(occurredAt.UTC()),
		Source:     dockerEventsSource,
		Scope:      localScope,
		ObjectType: "collector",
		Action:     action,
	}
}

func normalizedAction(
	eventType events.Type,
	action string,
	source map[string]string,
) (string, map[string]string, bool) {
	action = strings.TrimSpace(action)
	attributes := map[string]string{}
	switch eventType {
	case events.ContainerEventType:
		return normalizedContainerAction(action, source)
	case events.NetworkEventType:
		return normalizedNetworkAction(action, source)
	case events.VolumeEventType:
		switch action {
		case actionCreate, actionDestroy, "mount", "unmount":
			return action, attributes, true
		}
	case events.DaemonEventType:
		if action == "reload" {
			return action, attributes, true
		}
	case events.ImageEventType:
		switch action {
		case "pull", "delete", actionRemove, "prune", "tag", "untag":
			return action, attributes, true
		}
	case events.ServiceEventType:
		switch action {
		case actionCreate, actionRemove:
			return action, attributes, true
		case actionUpdate:
			return action, serviceUpdateAttributes(source), true
		}
	case events.NodeEventType:
		return normalizedNodeAction(action, source)
	case events.BuilderEventType,
		events.ConfigEventType,
		events.PluginEventType,
		events.SecretEventType:
		return "", nil, false
	}
	return "", nil, false
}

func serviceUpdateAttributes(source map[string]string) map[string]string {
	attributes := map[string]string{}
	for _, side := range []string{"old", "new"} {
		if image := source["image."+side]; image != "" && validNormalizedString(image) {
			attributes["image_"+side] = image
		}
		if replicas, err := strconv.ParseUint(source["replicas."+side], 10, 64); err == nil {
			attributes["replicas_"+side] = strconv.FormatUint(replicas, 10)
		}
		switch state := source["updatestate."+side]; state {
		case "updating", "paused", "completed", "rollback_started", "rollback_paused", "rollback_completed":
			attributes["update_state_"+side] = state
		}
	}
	return attributes
}

func normalizedContainerAction(action string, source map[string]string) (string, map[string]string, bool) {
	attributes := map[string]string{}
	if status, found := strings.CutPrefix(action, "health_status: "); found {
		status = strings.TrimSpace(status)
		switch status {
		case "running", "healthy", "unhealthy":
			attributes["health_status"] = status
			return "health_status", attributes, true
		default:
			return "", nil, false
		}
	}
	switch action {
	case actionCreate, "start", "stop", actionDestroy, "restart", "oom":
		return action, attributes, true
	case "die":
		if restarting, err := strconv.ParseBool(source["restarting"]); err == nil {
			attributes["restarting"] = strconv.FormatBool(restarting)
		}
		if runtimeSeconds, err := strconv.ParseUint(source["execDuration"], 10, 64); err == nil {
			attributes["runtime_seconds"] = strconv.FormatUint(runtimeSeconds, 10)
		}
		return action, attributes, true
	case "kill":
		if signal := source["signal"]; signal != "" {
			attributes["signal"] = signal
		}
		return action, attributes, true
	default:
		return "", nil, false
	}
}

func normalizedNetworkAction(action string, source map[string]string) (string, map[string]string, bool) {
	switch action {
	case actionCreate, actionDestroy, "connect", "disconnect":
		attributes := map[string]string{}
		if networkType := strings.TrimSpace(source["type"]); validNormalizedString(networkType) && networkType != "" {
			attributes["network_type"] = networkType
		}
		return action, attributes, true
	default:
		return "", nil, false
	}
}

func validateNormalized(event *pb.IncomingEvent) error {
	if event.OccurredAt == nil || !event.OccurredAt.IsValid() {
		return errors.New("docker event has an invalid timestamp")
	}
	fields := []string{
		event.Source,
		event.Scope,
		event.ObjectType,
		event.Action,
		event.ActorId,
		event.ActorName,
		event.StackName,
		event.ServiceName,
		event.TaskId,
		event.TaskName,
		event.ContainerId,
		event.Image,
	}
	for _, value := range fields {
		if !validNormalizedString(value) {
			return errors.New("docker event contains invalid or oversized metadata")
		}
	}
	for key, value := range event.Attributes {
		if key == "" || len(key) > 4096 || len(value) > 4096 || !utf8.ValidString(key) || !utf8.ValidString(value) {
			return errors.New("docker event contains invalid attributes")
		}
	}
	return nil
}

func validNormalizedString(value string) bool {
	return len(value) <= 4096 && utf8.ValidString(value) && !strings.ContainsRune(value, 0)
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
