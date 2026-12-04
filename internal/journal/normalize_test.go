package journal

import (
	"strings"
	"testing"

	"github.com/docker/docker/api/types/events"
)

func TestNormalizeContainerHealthEvent(t *testing.T) {
	message := events.Message{
		Type:     events.ContainerEventType,
		Action:   events.ActionHealthStatusUnhealthy,
		Scope:    "local",
		TimeNano: 1_700_000_000_000_000_042,
		Actor: events.Actor{ID: "container-id", Attributes: map[string]string{
			"name":                   "container-name",
			"image":                  "registry/app:latest",
			stackNameLabel:           "prod",
			serviceNameLabel:         "prod_api",
			taskIDLabel:              "task-id",
			taskNameLabel:            "prod_api.1.task-id",
			"credential-like-secret": "must-not-be-forwarded",
		}},
	}

	event, fingerprint, err := Normalize(message)
	if err != nil {
		t.Fatal(err)
	}
	if event.Action != "health_status" || event.Attributes["health_status"] != "unhealthy" {
		t.Fatalf("normalized action = %q, attributes = %#v", event.Action, event.Attributes)
	}
	if event.StackName != "prod" ||
		event.ServiceName != "prod_api" ||
		event.TaskId != "task-id" ||
		event.ContainerId != "container-id" {
		t.Fatalf("normalized event = %+v", event)
	}
	if _, exists := event.Attributes["credential-like-secret"]; exists {
		t.Fatal("untrusted Docker label was forwarded")
	}
	_, secondFingerprint, err := Normalize(message)
	if err != nil || string(fingerprint) != string(secondFingerprint) {
		t.Fatalf("fingerprint is not deterministic: %x != %x, %v", fingerprint, secondFingerprint, err)
	}
}

func TestNormalizeIgnoresNoisyAndRejectsOversizedEvents(t *testing.T) {
	_, _, err := Normalize(events.Message{
		Type:   events.ContainerEventType,
		Action: events.Action("exec_create: printenv SECRET"),
	})
	if !errorsIsIgnored(err) {
		t.Fatalf("Normalize(exec) error = %v, want ignored", err)
	}
	_, _, err = Normalize(events.Message{
		Type:   events.ContainerEventType,
		Action: events.Action("health_status: credential-like output"),
	})
	if !errorsIsIgnored(err) {
		t.Fatalf("Normalize(free-form health) error = %v, want ignored", err)
	}

	_, _, err = Normalize(events.Message{
		Type:     events.ContainerEventType,
		Action:   events.ActionStart,
		TimeNano: 1,
		Actor:    events.Actor{Attributes: map[string]string{"name": strings.Repeat("x", 4097)}},
	})
	if err == nil {
		t.Fatal("Normalize(oversized) error = nil")
	}
}

func errorsIsIgnored(err error) bool {
	return err == errIgnoredEvent
}

func TestNormalizeContainerDieEventPreservesTypedDiagnostics(t *testing.T) {
	event, _, err := Normalize(events.Message{
		Type: events.ContainerEventType, Action: events.ActionDie, TimeNano: 1,
		Actor: events.Actor{Attributes: map[string]string{
			"restarting":   "TRUE",
			"execDuration": "42",
			"secret":       "do-not-forward",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if event.Attributes["restarting"] != "true" || event.Attributes["runtime_seconds"] != "42" {
		t.Fatalf("typed diagnostics = %#v", event.Attributes)
	}
	if _, exists := event.Attributes["execDuration"]; exists {
		t.Fatal("Docker-specific attribute name was forwarded")
	}
	if _, exists := event.Attributes["secret"]; exists {
		t.Fatal("arbitrary attribute was forwarded")
	}
}

func TestNormalizeContainerDieEventIgnoresMalformedDiagnostics(t *testing.T) {
	event, _, err := Normalize(events.Message{
		Type: events.ContainerEventType, Action: events.ActionDie, TimeNano: 1,
		Actor: events.Actor{Attributes: map[string]string{
			"restarting":   "sometimes",
			"execDuration": "-1",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(event.Attributes) != 0 {
		t.Fatalf("malformed diagnostics were forwarded: %#v", event.Attributes)
	}
}

func TestNormalizeNetworkEventPreservesContainerReference(t *testing.T) {
	for _, action := range []events.Action{events.ActionConnect, events.ActionDisconnect} {
		t.Run(string(action), func(t *testing.T) {
			event, _, err := Normalize(events.Message{
				Type: events.NetworkEventType, Action: action, TimeNano: 1_700_000_000_000_000_042,
				Actor: events.Actor{ID: "network-id", Attributes: map[string]string{
					"name": "prod_default", "container": "container-id", "type": "overlay", "secret": "do-not-forward",
				}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if event.ContainerId != "container-id" || event.ActorId != "network-id" {
				t.Fatalf("network/container references = %+v", event)
			}
			if event.Attributes["network_type"] != "overlay" {
				t.Fatalf("network attributes = %#v", event.Attributes)
			}
			if _, exists := event.Attributes["secret"]; exists {
				t.Fatal("arbitrary attribute was forwarded")
			}
		})
	}
}
