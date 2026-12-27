package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/artarts36/go-entrypoint"
	"github.com/docker/docker/client"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/swarm-deploy/node-agent/internal/cleaner"
	"github.com/swarm-deploy/node-agent/internal/config"
	"github.com/swarm-deploy/node-agent/internal/journal"
	"github.com/swarm-deploy/node-agent/internal/metrics"
	"github.com/swarm-deploy/node-agent/internal/resourcemetrics"
	metricspb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/metrics/v1"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	metricsNamespace  = "swarm_deploy_node_agent"
	metricsAddress    = ":9000"
	metricsPath       = "/metrics"
	readHeaderTimeout = 5 * time.Second
)

var version = "dev"

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	slog.Info("[main] read config")

	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to read environment variables", slog.Any("err", err))
		os.Exit(1)
	}

	dockerClient, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		slog.Error("failed to initialize docker api client", slog.Any("err", err))
		os.Exit(1)
	}

	metricsServer := &http.Server{
		Addr:              metricsAddress,
		Handler:           metricsHandler(),
		ReadHeaderTimeout: readHeaderTimeout,
	}

	entrypoints := []entrypoint.Entrypoint{
		entrypoint.HTTPServer("metrics-server", metricsServer),
	}
	if cfg.Cleaner.Interval > 0 {
		cleanupMetrics := metrics.NewCleanupCollector(metricsNamespace)
		registerErr := prometheus.Register(cleanupMetrics)
		if registerErr != nil {
			slog.Error("failed to register cleaner metrics", slog.Any("err", registerErr))
			closeDockerClient(dockerClient)
			os.Exit(1)
		}

		clean := cleaner.New(
			cfg.Cleaner.Interval,
			cfg.Cleaner.ImageUnusedGracePeriod,
			dockerClient,
		)

		entrypoints = append(entrypoints, entrypoint.Entrypoint{
			Name: "cleaner",
			Run: func(ctx context.Context) error {
				clean.Run(ctx, cleanupMetrics.Record)
				return nil
			},
		})
	}

	journalEntrypoints, journalConnection, journalSpool, err := setupJournal(
		cfg.Journal,
		cfg.Metrics,
		cfg.Storage,
		dockerClient,
	)
	if err != nil {
		slog.Error("failed to initialize node-journal integration", slog.Any("err", err))
		closeDockerClient(dockerClient)
		os.Exit(1)
	}
	// The entrypoint runner returns immediately after cancelling on SIGTERM.
	var journalWorkers sync.WaitGroup
	for _, worker := range journalEntrypoints {
		journalWorkers.Add(1)
		entrypoints = append(entrypoints, entrypoint.Entrypoint{
			Name: worker.Name,
			Run: func(ctx context.Context) error {
				defer journalWorkers.Done()
				return worker.Run(ctx)
			},
		})
	}

	err = entrypoint.Run(entrypoints)
	if err != nil {
		slog.Error("[main] failed to run entrypoints", slog.Any("err", err))
	}
	journalWorkers.Wait()
	closeJournal(journalConnection, journalSpool)
	closeDockerClient(dockerClient)
}

func metricsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle(metricsPath, promhttp.Handler())
	return mux
}

func setupJournal(
	cfg config.Journal,
	metricsCfg config.Metrics,
	storageCfg config.Storage,
	dockerClient *client.Client,
) ([]entrypoint.Entrypoint, *grpc.ClientConn, *journal.Spool, error) {
	if cfg.Endpoint == "" {
		return nil, nil, nil, nil
	}
	if storageCfg.Enabled && !strings.HasPrefix(dockerClient.DaemonHost(), "unix://") {
		return nil, nil, nil, errors.New("storage collection requires a local Docker Unix socket")
	}
	infoCtx, cancel := context.WithTimeout(context.Background(), cfg.RequestTimeout)
	dockerInfo, err := dockerClient.Info(infoCtx)
	cancel()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read Docker node identity: %w", err)
	}
	if dockerInfo.Swarm.NodeID == "" {
		return nil, nil, nil, errors.New("node-journal integration requires a Docker Swarm node id")
	}

	spool, err := journal.OpenSpool(cfg.SpoolPath, cfg.MaxSpoolBytes)
	if err != nil {
		return nil, nil, nil, err
	}
	producer := journal.ProducerMetadata{
		NodeID:       dockerInfo.Swarm.NodeID,
		NodeName:     dockerInfo.Name,
		EngineID:     dockerInfo.ID,
		AgentVersion: version,
	}
	if err = spool.BindProducer(producer); err != nil {
		_ = spool.Close()
		return nil, nil, nil, fmt.Errorf("bind journal producer: %w", err)
	}
	journalMetrics := journal.NewMetrics(metricsNamespace, spool)
	for _, collector := range journalMetrics.Collectors() {
		if err = prometheus.Register(collector); err != nil {
			_ = spool.Close()
			return nil, nil, nil, fmt.Errorf("register node-journal metrics: %w", err)
		}
	}
	connection, err := grpc.NewClient(cfg.Endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_ = spool.Close()
		return nil, nil, nil, fmt.Errorf("initialize node-journal client: %w", err)
	}
	collector := journal.NewCollector(dockerClient, spool, journalMetrics)
	collector.WithProcfs(metricsCfg.ProcRoot, dockerClient.DaemonHost(), dockerInfo.Swarm.NodeID, dockerInfo.ID)
	sender := journal.NewSender(
		pb.NewJournalWriteServiceClient(connection),
		spool,
		producer,
		cfg.BatchSize,
		cfg.HeartbeatInterval,
		cfg.RequestTimeout,
		journalMetrics,
	)
	entries := []entrypoint.Entrypoint{
		{Name: "journal-collector", Run: collector.Run},
		{Name: "journal-sender", Run: sender.Run},
	}
	if metricsCfg.Enabled {
		resources := resourcemetrics.New(
			metricsCfg,
			dockerInfo.Swarm.NodeID,
			dockerClient,
			metricspb.NewMetricsIngestServiceClient(connection),
		)
		entries = append(entries, entrypoint.Entrypoint{Name: "resource-metrics", Run: resources.Run})
	}
	if storageCfg.Enabled {
		storage := resourcemetrics.NewStorage(storageCfg, metricsCfg.ProcRoot, dockerInfo.Swarm.NodeID,
			dockerClient, metricspb.NewStorageIngestServiceClient(connection), cfg.RequestTimeout)
		entries = append(entries, entrypoint.Entrypoint{Name: "storage", Run: storage.Run})
	}
	return entries, connection, spool, nil
}

func closeJournal(connection *grpc.ClientConn, spool *journal.Spool) {
	if connection != nil {
		if err := connection.Close(); err != nil {
			slog.Error("[main] failed to close node-journal connection", slog.Any("err", err))
		}
	}
	if spool != nil {
		if err := spool.Close(); err != nil {
			slog.Error("[main] failed to close node-journal spool", slog.Any("err", err))
		}
	}
}

func closeDockerClient(dockerClient *client.Client) {
	err := dockerClient.Close()
	if err != nil {
		slog.Error("[main] failed to close docker client", slog.Any("err", err))
	}
}
