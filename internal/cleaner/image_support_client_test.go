package cleaner

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/docker/docker/client"
)

func TestImageCleanupUsesServerAPIVersionWithPinnedClient(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body string
		switch r.Method + " " + r.URL.Path {
		case "GET /v1.47/containers/json":
			body = `[]`
		case "POST /v1.47/containers/prune":
			body = `{}`
		case "GET /v1.47/version":
			body = `{"ApiVersion":"1.51","Version":"28.4.0"}`
		default:
			t.Errorf("unexpected Docker request: %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected request", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := io.WriteString(w, body); err != nil {
			t.Errorf("write Docker response: %v", err)
		}
	}))
	defer server.Close()

	docker, err := client.NewClientWithOpts(client.WithHost(server.URL), client.WithVersion("1.47"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := docker.Close(); closeErr != nil {
			t.Errorf("close Docker client: %v", closeErr)
		}
	})
	cleaner := New(time.Hour, 0, docker)
	cleaner.firstSeenUnusedAt[imageOneID] = time.Now().Add(-time.Hour)
	report, err := cleaner.Clean(context.Background())
	if !errors.Is(err, ErrImageCleanupUnsupported) || report != (Report{}) {
		t.Fatalf("Clean() report = %+v, error = %v", report, err)
	}
	if len(cleaner.firstSeenUnusedAt) != 0 {
		t.Fatalf("tracked images = %v, want none", cleaner.firstSeenUnusedAt)
	}
	if docker.ClientVersion() != "1.47" {
		t.Fatalf("client API = %s, want pinned API 1.47", docker.ClientVersion())
	}
}
