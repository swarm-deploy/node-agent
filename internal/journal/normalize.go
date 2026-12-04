package journal

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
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
	stackNameLabel   = "com.docker.stack.namespace"
	serviceNameLabel = "com.docker.swarm.service.name"
	taskIDLabel      = "com.docker.swarm.task.id"
	taskNameLabel    = "com.docker.swarm.task.name"
	actionCreate     = "create"
	actionDestroy    = "destroy"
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
		Source:     "docker_events",
		Scope:      message.Scope,
		ObjectType: string(message.Type),
		Action:     action,
		ActorId:    message.Actor.ID,
		ActorName:  actorAttributes["name"],
		Attributes: attributes,
	}
	if event.Scope == "" {
		event.Scope = "local"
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
	case events.NetworkEventType:
		event.ContainerId = actorAttributes["container"]
	case events.ImageEventType:
		event.Image = firstNonEmpty(actorAttributes["name"], actorAttributes["image"], message.Actor.ID)
	default:
	}
	if err := validateNormalized(event); err != nil {
		return nil, fingerprint, err
	}
	raw, err := sanitizedDockerEvent(message)
	if err != nil {
		return nil, fingerprint, err
	}
	event.Raw = raw
	return event, fingerprint, nil
}

func sanitizedDockerEvent(message events.Message) ([]byte, error) {
	attributes := make(map[string]string, 9)
	for _, key := range [...]string{
		"name",
		"image",
		stackNameLabel,
		serviceNameLabel,
		taskIDLabel,
		taskNameLabel,
		"container",
		"exitCode",
		"signal",
	} {
		if value, exists := message.Actor.Attributes[key]; exists {
			attributes[key] = value
		}
	}
	message.Actor.Attributes = attributes
	raw, err := json.Marshal(message)
	if err != nil {
		return nil, fmt.Errorf("marshal sanitized Docker event: %w", err)
	}
	return raw, nil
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
		Source:     "docker_events",
		Scope:      "local",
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
		if status, found := strings.CutPrefix(action, "health_status: "); found {
			status = strings.TrimSpace(status)
			switch status {
			case "running", "healthy", "unhealthy":
			default:
				return "", nil, false
			}
			attributes["health_status"] = status
			return "health_status", attributes, true
		}
		switch action {
		case actionCreate, "start", "stop", actionDestroy, "restart", "die", "oom":
			return action, attributes, true
		case "kill":
			if signal := source["signal"]; signal != "" {
				attributes["signal"] = signal
			}
			return action, attributes, true
		default:
			return "", nil, false
		}
	case events.NetworkEventType:
		switch action {
		case actionCreate, actionDestroy, "connect", "disconnect":
			return action, attributes, true
		}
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
		case "pull", "delete", "remove", "prune", "tag", "untag":
			return action, attributes, true
		}
	case events.BuilderEventType,
		events.ConfigEventType,
		events.NodeEventType,
		events.PluginEventType,
		events.SecretEventType,
		events.ServiceEventType:
		return "", nil, false
	}
	return "", nil, false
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
		if len(value) > 4096 || !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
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

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
