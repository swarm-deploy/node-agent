package journal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/docker/docker/api/types/events"
)

type dockerEventFunc func(context.Context, events.ListOptions) (<-chan events.Message, <-chan error)

func (f dockerEventFunc) Events(ctx context.Context, options events.ListOptions) (<-chan events.Message, <-chan error) {
	return f(ctx, options)
}

func openTestSpool(t *testing.T) *Spool {
	t.Helper()
	spool, err := OpenSpool(filepath.Join(t.TempDir(), "spool.db"), 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := spool.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	return spool
}

func dockerMessage(at time.Time, id string) events.Message {
	return events.Message{
		Type: events.ContainerEventType, Action: events.ActionStart,
		TimeNano: at.UnixNano(), Actor: events.Actor{ID: id},
	}
}

func TestCollectorCancellationDoesNotSkipUnreadHistory(t *testing.T) {
	spool := openTestSpool(t)
	before := time.Now().Add(-time.Hour)
	seed := dockerMessage(before, "seed")
	if _, err := NewCollector(nil, spool, NewMetrics("seed", spool)).handleMessage(seed); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	docker := dockerEventFunc(func(context.Context, events.ListOptions) (<-chan events.Message, <-chan error) {
		cancel()
		return make(chan events.Message), make(chan error)
	})
	collector := NewCollector(docker, spool, NewMetrics("cancel", spool))
	if _, err := collector.collect(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("collect() error = %v, want canceled", err)
	}
	cursor, err := spool.CursorTime()
	if err != nil || !cursor.Equal(before) {
		t.Fatalf("cursor moved without reading events: %s, %v", cursor, err)
	}
	collector.docker = &fakeDockerEventClient{messages: []events.Message{
		seed, dockerMessage(before.Add(time.Second), "unread"),
	}}
	if _, err = collector.collect(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	pending, err := spool.Pending(10)
	if err != nil || len(pending) != 2 || pending[1].ActorId != "unread" {
		t.Fatalf("unread event was not recovered: %+v, %v", pending, err)
	}
}

func TestCollectorReplaysHistoryAndRetainsEventsAfterClockRollback(t *testing.T) {
	spool := openTestSpool(t)
	at := time.Now()
	first := dockerMessage(at, "first")
	ignored := dockerMessage(at.Add(time.Second), "ignored")
	ignored.Action = events.Action("exec_create: ignored")
	collector := NewCollector(nil, spool, NewMetrics("replay", spool))
	for _, message := range []events.Message{first, ignored} {
		if _, err := collector.handleMessage(message); err != nil {
			t.Fatal(err)
		}
	}
	if err := spool.Acknowledge(1); err != nil {
		t.Fatal(err)
	}
	older := dockerMessage(at.Add(-time.Hour), "oom")
	older.Action = events.ActionOOM
	docker := &fakeDockerEventClient{messages: []events.Message{first, ignored, older}}
	collector.docker = docker
	for range 2 {
		if _, err := collector.collect(context.Background()); !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
	}
	pending, err := spool.Pending(10)
	if err != nil || len(pending) != 1 || pending[0].ActorId != "oom" || pending[0].Sequence != 2 {
		t.Fatalf("replay lost or duplicated events: %+v, %v", pending, err)
	}
	if docker.options.Since != time.Unix(0, 0).UTC().Format(time.RFC3339Nano) ||
		docker.options.Until != "" || docker.options.Filters.Len() != 0 {
		t.Fatalf("recovery must use one unfiltered history/live subscription: %+v", docker.options)
	}
}

func TestCollectorDetectsMissingCheckpointInShortAndFullHistory(t *testing.T) {
	for _, count := range []int{1, dockerEventHistoryLimit} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			spool := openTestSpool(t)
			at := time.Now().Add(-time.Hour)
			collector := NewCollector(nil, spool, NewMetrics("gap", spool))
			if _, err := collector.handleMessage(dockerMessage(at, "lost-checkpoint")); err != nil {
				t.Fatal(err)
			}
			messages := make([]events.Message, count)
			for i := range messages {
				messages[i] = dockerMessage(at.Add(time.Duration(i+1)*time.Second), fmt.Sprint(i))
			}
			// The final event can occur after connection setup. There is no Until
			// boundary that excludes it from the continuity check.
			messages[count-1].TimeNano = time.Now().Add(time.Second).UnixNano()
			collector.docker = &fakeDockerEventClient{messages: messages}
			for range 2 {
				if _, err := collector.collect(context.Background()); !errors.Is(err, io.EOF) {
					t.Fatal(err)
				}
			}
			pending, err := spool.Pending(count + 10)
			if err != nil || len(pending) != count+2 || pending[1].Action != "gap_detected" {
				t.Fatalf("want one durable gap followed by all events: %+v, %v", pending, err)
			}
		})
	}
}

func TestSpoolFingerprintCacheIsBoundedAndSurvivesAcknowledgementAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spool.db")
	spool, err := OpenSpool(path, 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	for i := range dockerFingerprintLimit + 1 {
		event := testEvent(at.Add(-time.Duration(i)*time.Second), "start")
		if _, err = spool.AppendDocker(event, []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err = spool.Acknowledge(dockerFingerprintLimit + 1); err != nil {
		t.Fatal(err)
	}
	if err = spool.Close(); err != nil {
		t.Fatal(err)
	}
	spool, err = OpenSpool(path, 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	known, err := spool.HasDockerFingerprint([]byte("0"))
	if err != nil || known {
		t.Fatalf("oldest fingerprint was not evicted: %v, %v", known, err)
	}
	for _, i := range []int{1, dockerFingerprintLimit} {
		event := testEvent(at.Add(-time.Duration(i)*time.Second), "start")
		inserted, appendErr := spool.AppendDocker(event, []byte(fmt.Sprint(i)))
		if appendErr != nil || inserted {
			t.Fatalf("acknowledged event %d was replayed after restart: %v, %v", i, inserted, appendErr)
		}
	}
	fingerprint, err := spool.DockerFingerprint()
	if err != nil || string(fingerprint) != fmt.Sprint(dockerFingerprintLimit) {
		t.Fatalf("replay changed checkpoint: %q, %v", fingerprint, err)
	}
}

func TestCollectorInitialHistoryDoesNotCreateGapOnReconnect(t *testing.T) {
	spool := openTestSpool(t)
	at := time.Now().Add(-time.Hour)
	docker := &fakeDockerEventClient{messages: []events.Message{
		dockerMessage(at, "first"), dockerMessage(at.Add(time.Second), "second"),
	}}
	collector := NewCollector(docker, spool, NewMetrics("initial", spool))
	for range 2 {
		if _, err := collector.collect(context.Background()); !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
	}
	pending, err := spool.Pending(10)
	if err != nil || len(pending) != 2 || pending[0].ActorId != "first" || pending[1].ActorId != "second" {
		t.Fatalf("initial history lost, duplicated, or reported as a gap: %+v, %v", pending, err)
	}
}

func TestCollectorResumesPartiallyReadHistory(t *testing.T) {
	spool := openTestSpool(t)
	at := time.Now().Add(-time.Hour)
	first := dockerMessage(at, "first")
	docker := dockerEventFunc(func(ctx context.Context, _ events.ListOptions) (<-chan events.Message, <-chan error) {
		messages := make(chan events.Message)
		errs := make(chan error, 1)
		go func() {
			defer close(errs)
			select {
			case messages <- first:
			case <-ctx.Done():
				return
			}
			errs <- context.Canceled
		}()
		return messages, errs
	})
	collector := NewCollector(docker, spool, NewMetrics("partial", spool))
	if _, err := collector.collect(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cursor, err := spool.CursorTime()
	if err != nil || !cursor.Equal(at) {
		t.Fatalf("partial replay advanced past the saved event: %s, %v", cursor, err)
	}
	collector.docker = &fakeDockerEventClient{messages: []events.Message{
		first, dockerMessage(at.Add(time.Second), "second"),
	}}
	if _, err = collector.collect(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	pending, err := spool.Pending(10)
	if err != nil || len(pending) != 2 || pending[1].ActorId != "second" {
		t.Fatalf("partial history was not recovered exactly once: %+v, %v", pending, err)
	}
}
