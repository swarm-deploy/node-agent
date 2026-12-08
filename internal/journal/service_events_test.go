package journal

import (
	"bytes"
	"encoding/hex"
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/docker/docker/api/types/events"
)

func serviceMessage(action events.Action) events.Message {
	return events.Message{
		Type: events.ServiceEventType, Action: action, Scope: "swarm",
		Time: 1_700_000_000, TimeNano: 1_700_000_000_000_000_042,
		Actor: events.Actor{ID: "service-id", Attributes: map[string]string{
			"name": "prod_api", "image.old": "web:1", "image.new": "web:2",
			"replicas.old": "1", "replicas.new": "3",
			"updatestate.old": "updating", "updatestate.new": "paused",
			"registryAuth": "private", "com.example.label": "private",
		}},
	}
}

func TestNormalizeServiceActions(t *testing.T) {
	diff := map[string]string{
		"image_old": "web:1", "image_new": "web:2", "replicas_old": "1", "replicas_new": "3",
		"update_state_old": "updating", "update_state_new": "paused",
	}
	for _, tc := range []struct {
		action     events.Action
		attributes map[string]string
	}{
		{events.ActionCreate, nil}, {events.ActionUpdate, diff}, {events.ActionRemove, nil},
	} {
		t.Run(string(tc.action), func(t *testing.T) {
			e, _, err := Normalize(serviceMessage(tc.action))
			if err != nil {
				t.Fatal(err)
			}
			if e.ObjectType != "service" || e.Action != string(tc.action) || e.Scope != "swarm" ||
				e.ActorId != "service-id" || e.ActorName != "prod_api" || e.ServiceName != e.ActorName || e.StackName != "" {
				t.Fatalf("unexpected service metadata: %v", e)
			}
			if !maps.Equal(e.Attributes, tc.attributes) {
				t.Fatalf("attributes = %v, want %v", e.Attributes, tc.attributes)
			}
		})
	}
	_, _, err := Normalize(serviceMessage(events.ActionStart))
	if !errors.Is(err, errIgnoredEvent) {
		t.Fatalf("unsupported service action returned %v", err)
	}
	for _, field := range []string{"scope", "actor ID"} {
		m := serviceMessage(events.ActionRemove)
		if field == "scope" {
			m.Scope = "local"
		} else {
			m.Actor.ID = ""
		}
		if _, _, err = Normalize(m); err == nil {
			t.Fatalf("accepted removal with invalid %s", field)
		}
	}
}

func TestServiceUpdateOmitsInvalidDiffs(t *testing.T) {
	for _, value := range []string{"-1", "1.5", "18446744073709551616"} {
		m := serviceMessage(events.ActionUpdate)
		m.Actor.Attributes["replicas.old"] = value
		m.Actor.Attributes["updatestate.new"] = "unrecognized"
		m.Actor.Attributes["image.old"] = string([]byte{0xff})
		m.Actor.Attributes["image.new"] = strings.Repeat("x", 4097)
		e, _, err := Normalize(m)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]string{"replicas_new": "3", "update_state_old": "updating"}
		if !maps.Equal(e.Attributes, want) {
			t.Fatalf("attributes = %v, want %v", e.Attributes, want)
		}
	}
}

func TestServiceRemoveSourceIdentity(t *testing.T) {
	first := serviceMessage(events.ActionRemove)
	second := serviceMessage(events.ActionRemove)
	second.Time++
	second.TimeNano++
	second.Actor.Attributes = map[string]string{"name": "another-observation"}
	a, fingerprintA, err := Normalize(first)
	if err != nil {
		t.Fatal(err)
	}
	b, fingerprintB, err := Normalize(second)
	if err != nil {
		t.Fatal(err)
	}
	// SHA-256 of length-prefixed docker_events, swarm, service, remove, service-id.
	const want = "97b5d491c192b610f57222203952a5af792d30e94366caadf7e85c24c2906e80"
	if a.GetSourceEventId() != want || b.GetSourceEventId() != want || bytes.Equal(fingerprintA, fingerprintB) {
		t.Fatalf("remove identities = %q, %q, replay fingerprints = %x, %x",
			a.GetSourceEventId(), b.GetSourceEventId(), fingerprintA, fingerprintB)
	}
	first.Actor.ID = "recreated-service"
	c, _, err := Normalize(first)
	if err != nil || c.GetSourceEventId() == want {
		t.Fatalf("recreated service reused the removal ID: %v, %v", c, err)
	}
}

func TestDockerEventSourceFingerprint(t *testing.T) {
	for _, tc := range []struct {
		kind   events.Type
		action events.Action
	}{
		{events.ServiceEventType, events.ActionCreate}, {events.ServiceEventType, events.ActionUpdate},
		{events.ContainerEventType, events.ActionStart}, {events.NetworkEventType, events.ActionConnect},
		{events.VolumeEventType, events.ActionMount}, {events.ImageEventType, events.ActionPull},
		{events.DaemonEventType, events.ActionReload},
	} {
		m := serviceMessage(tc.action)
		m.Type = tc.kind
		e, fingerprint, err := Normalize(m)
		if err != nil || e.GetSourceEventId() != hex.EncodeToString(fingerprint) {
			t.Fatalf("%s/%s source identity = %v, fingerprint = %x, error = %v", tc.kind, tc.action, e, fingerprint, err)
		}
	}

	m := serviceMessage(events.ActionUpdate)
	before, _, err := Normalize(m)
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []struct {
		name   string
		mutate func(*events.Message)
		same   bool
	}{
		{"map insertion order", func(other *events.Message) {
			a := other.Actor.Attributes
			other.Actor.Attributes = map[string]string{}
			for k, v := range a {
				other.Actor.Attributes[k] = v
			}
		}, true},
		{"timestamp", func(other *events.Message) { other.TimeNano++ }, false},
		{"action", func(other *events.Message) { other.Action = events.ActionCreate }, false},
		{"actor", func(other *events.Message) { other.Actor.ID += "2" }, false},
		{"attribute", func(other *events.Message) { other.Actor.Attributes["replicas.new"] = "4" }, false},
	} {
		other := m
		other.Actor.Attributes = maps.Clone(m.Actor.Attributes)
		change.mutate(&other)
		e, _, normalizeErr := Normalize(other)
		if normalizeErr != nil || (e.GetSourceEventId() == before.GetSourceEventId()) != change.same {
			t.Fatalf("unexpected identity after changing %s: %v, %v", change.name, e, normalizeErr)
		}
	}
}
