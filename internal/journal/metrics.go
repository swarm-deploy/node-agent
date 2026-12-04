package journal

import "github.com/prometheus/client_golang/prometheus"

const metricsSubsystem = "journal"

type Metrics struct {
	collected     prometheus.Counter
	sent          prometheus.Counter
	deduplicated  prometheus.Counter
	collectorErrs prometheus.Counter
	senderErrs    prometheus.Counter
	spoolFull     prometheus.Counter
	pendingEvents prometheus.GaugeFunc
	pendingBytes  prometheus.GaugeFunc
}

func NewMetrics(namespace string, spool *Spool) *Metrics {
	m := &Metrics{
		collected: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: metricsSubsystem,
			Name:      "events_collected_total",
			Help:      "Number of Docker events persisted to the local journal spool.",
		}),
		sent: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: metricsSubsystem,
			Name:      "events_sent_total",
			Help:      "Number of journal events durably ingested by node-journal.",
		}),
		deduplicated: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: metricsSubsystem,
			Name:      "events_deduplicated_total",
			Help:      "Number of journal events node-journal reported as already ingested.",
		}),
		collectorErrs: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: metricsSubsystem,
			Name:      "collector_errors_total",
			Help:      "Number of Docker event collector errors.",
		}),
		senderErrs: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: metricsSubsystem,
			Name:      "sender_errors_total",
			Help:      "Number of journal sender errors.",
		}),
		spoolFull: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: metricsSubsystem,
			Name:      "spool_full_total",
			Help:      "Number of times the configured journal spool limit stopped collection.",
		}),
	}
	m.pendingEvents = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: namespace,
		Subsystem: metricsSubsystem,
		Name:      "spool_events",
		Help:      "Number of journal events awaiting acknowledgement.",
	}, func() float64 {
		stats, err := spool.Stats()
		if err != nil {
			return 0
		}
		return float64(stats.PendingEvents)
	})
	m.pendingBytes = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: namespace,
		Subsystem: metricsSubsystem,
		Name:      "spool_bytes",
		Help:      "Serialized bytes awaiting acknowledgement in the journal spool.",
	}, func() float64 {
		stats, err := spool.Stats()
		if err != nil {
			return 0
		}
		return float64(stats.PendingBytes)
	})
	return m
}

func (m *Metrics) Collectors() []prometheus.Collector {
	return []prometheus.Collector{
		m.collected,
		m.sent,
		m.deduplicated,
		m.collectorErrs,
		m.senderErrs,
		m.spoolFull,
		m.pendingEvents,
		m.pendingBytes,
	}
}
