package cleaner

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/docker/docker/client"
)

func TestImageCleanupUsesServerAPIVersionWithPinnedClient(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1.47/version" {
			t.Errorf("unexpected Docker request: %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected request", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := io.WriteString(w, `{"ApiVersion":"1.51","Version":"28.4.0"}`); err != nil {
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
	supported, err := cleaner.imageMountsSupported(context.Background())
	if err != nil {
		t.Fatalf("imageMountsSupported() error = %v", err)
	}
	if !supported {
		t.Fatal("imageMountsSupported() = false, want true")
	}
	if docker.ClientVersion() != "1.47" {
		t.Fatalf("client API = %s, want pinned API 1.47", docker.ClientVersion())
	}
}
