package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/docker/docker/client"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/swarm-deploy/node-agent/internal/config"
	"github.com/swarm-deploy/node-agent/internal/metrics"
)

func TestMetricsScrapes(t *testing.T) {
	var requests atomic.Int32
	engine := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if !strings.HasSuffix(r.URL.Path, "/info") {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		_, _ = fmt.Fprint(w, `{"ID":"engine","Swarm":{"NodeID":"node"}}`)
	}))
	defer engine.Close()
	docker, err := client.NewClientWithOpts(client.WithHost(engine.URL), client.WithVersion("1.45"))
	if err != nil {
		t.Fatal(err)
	}
	defer docker.Close()
	cfg := config.Journal{Endpoint: "localhost:9090", RequestTimeout: time.Second,
		SpoolPath: filepath.Join(t.TempDir(), "spool.db"), MaxSpoolBytes: 1 << 20}
	_, _, _, err = setupJournal(cfg, config.Metrics{}, config.Storage{Enabled: true}, docker)
	if err == nil || requests.Load() != 0 {
		t.Fatal("remote storage accepted", err)
	}
	registry := prometheus.NewRegistry()
	savedRegisterer, savedGatherer := prometheus.DefaultRegisterer, prometheus.DefaultGatherer
	prometheus.DefaultRegisterer, prometheus.DefaultGatherer = registry, registry
	defer func() { prometheus.DefaultRegisterer, prometheus.DefaultGatherer = savedRegisterer, savedGatherer }()
	registry.MustRegister(metrics.NewCleanupCollector(metricsNamespace))
	_, conn, spool, err := setupJournal(cfg, config.Metrics{}, config.Storage{}, docker)
	if err != nil {
		t.Fatal(err)
	}
	defer closeJournal(conn, spool)
	before := requests.Load()
	handler := metricsHandler()
	const scrapes = 5
	for range scrapes {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, metricsPath, nil))
		body := response.Body.String()
		if response.Code != http.StatusOK || strings.Contains(body, "swarm_deploy_node_agent_volume_usage_megabytes") ||
			!strings.Contains(body, "swarm_deploy_node_agent_containers_cleaned") ||
			!strings.Contains(body, "swarm_deploy_node_agent_journal_events_collected_total") {
			t.Fatal(response.Code, body)
		}
	}
	if requests.Load() != before {
		t.Fatal("scrape contacted Docker")
	}
}
