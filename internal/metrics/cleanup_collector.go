package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/swarm-deploy/node-agent/internal/cleaner"
)

// CleanupCollector exports Docker cleanup counters for Prometheus.
type CleanupCollector struct {
	containersCleaned prometheus.Counter
	imagesCleaned     prometheus.Counter
}

// NewCleanupCollector creates a Prometheus collector for Docker cleanup results.
func NewCleanupCollector(namespace string) *CleanupCollector {
	return &CleanupCollector{
		containersCleaned: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "containers_cleaned",
		}),
		imagesCleaned: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "images_cleaned",
		}),
	}
}

// Record adds a cleanup report to the exported counters.
func (c *CleanupCollector) Record(report cleaner.Report) {
	c.containersCleaned.Add(float64(report.ContainersDeleted))
	c.imagesCleaned.Add(float64(report.ImagesDeleted))
}

// Describe sends metric descriptors to Prometheus.
func (c *CleanupCollector) Describe(ch chan<- *prometheus.Desc) {
	c.containersCleaned.Describe(ch)
	c.imagesCleaned.Describe(ch)
}

// Collect sends cleanup counters to Prometheus.
func (c *CleanupCollector) Collect(ch chan<- prometheus.Metric) {
	c.containersCleaned.Collect(ch)
	c.imagesCleaned.Collect(ch)
}
