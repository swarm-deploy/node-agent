package journal

import (
	"context"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/docker/docker/api/types/events"
)

type fakeDockerEventClient struct {
	messages []events.Message
	options  events.ListOptions
}

func (c *fakeDockerEventClient) Events(
	ctx context.Context,
	options events.ListOptions,
) (<-chan events.Message, <-chan error) {
	c.options = options
	messages := make(chan events.Message)
	errs := make(chan error, 1)
	go func() {
		defer close(errs)
		for _, message := range c.messages {
			select {
			case messages <- message:
			case <-ctx.Done():
				errs <- ctx.Err()
				return
			}
		}
		errs <- io.EOF
	}()
	return messages, errs
}

func TestCollectorPersistsSelectedEventsAndAdvancesIgnoredCursor(t *testing.T) {
	spool, err := OpenSpool(filepath.Join(t.TempDir(), "spool.db"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	base := time.Unix(1_700_000_000, 0).UTC()
	docker := &fakeDockerEventClient{messages: []events.Message{
		{
			Type:     events.ContainerEventType,
			Action:   events.Action("exec_create: printenv SECRET"),
			TimeNano: base.Add(time.Second).UnixNano(),
			Actor:    events.Actor{ID: "ignored"},
		},
		{
			Type:     events.ContainerEventType,
			Action:   events.ActionStart,
			Scope:    "local",
			TimeNano: base.Add(2 * time.Second).UnixNano(),
			Actor:    events.Actor{ID: "stored"},
		},
	}}
	metrics := NewMetrics("test_collector", spool)
	collector := NewCollector(docker, spool, metrics)

	collected, seen, err := collector.collectStream(context.Background(), base, base.Add(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !collected || seen != 2 {
		t.Fatalf("collectStream() = %v, %d, want true, 2", collected, seen)
	}
	eventsInSpool, err := spool.Pending(10)
	if err != nil || len(eventsInSpool) != 1 || eventsInSpool[0].ActorId != "stored" {
		t.Fatalf("Pending() = %+v, %v", eventsInSpool, err)
	}
	cursor, err := spool.CursorTime()
	if err != nil || !cursor.Equal(base.Add(2*time.Second)) {
		t.Fatalf("CursorTime() = %s, %v", cursor, err)
	}
	if docker.options.Since == "" || docker.options.Until == "" {
		t.Fatalf("Events options = %+v", docker.options)
	}
}
