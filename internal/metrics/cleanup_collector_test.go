package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/swarm-deploy/node-agent/internal/cleaner"
)

func TestCleanupCollectorMetricNamesAndValues(t *testing.T) {
	collector := NewCleanupCollector("swarm_deploy_node_agent")
	collector.Record(cleaner.Report{
		ContainersDeleted: 2,
		ImagesDeleted:     3,
	})

	registry := prometheus.NewPedanticRegistry()
	if err := registry.Register(collector); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}

	want := map[string]float64{
		"swarm_deploy_node_agent_containers_cleaned": 2,
		"swarm_deploy_node_agent_images_cleaned":     3,
	}
	for _, family := range families {
		value, ok := want[family.GetName()]
		if !ok {
			continue
		}
		if gotType := family.GetType().String(); gotType != "COUNTER" {
			t.Errorf("metric %q type = %s, want COUNTER", family.GetName(), gotType)
		}
		if len(family.Metric) != 1 {
			t.Fatalf("metric %q series = %d, want 1", family.GetName(), len(family.Metric))
		}
		if got := family.Metric[0].GetCounter().GetValue(); got != value {
			t.Errorf("metric %q value = %v, want %v", family.GetName(), got, value)
		}
		delete(want, family.GetName())
	}
	for name := range want {
		t.Errorf("metric %q was not gathered", name)
	}
}
