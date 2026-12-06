package service_test

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// describedMetrics records the name and the label names of every metric registered on it, the
// vectors without a series too, which a registry's Gather leaves out.
type describedMetrics struct {
	registry *prometheus.Registry
	labels   map[string][]string
}

var describedDesc = regexp.MustCompile(`^Desc\{fqName: "([^"]+)", .*variableLabels: \{([^}]*)\}\}$`)

func (d *describedMetrics) Register(collector prometheus.Collector) error {
	descriptions := make(chan *prometheus.Desc)
	go func() {
		collector.Describe(descriptions)
		close(descriptions)
	}()
	for description := range descriptions {
		match := describedDesc.FindStringSubmatch(description.String())
		if match == nil {
			continue
		}
		var labels []string
		if match[2] != "" {
			labels = strings.Split(match[2], ",")
		}
		d.labels[match[1]] = labels
	}
	return d.registry.Register(collector)
}

func (d *describedMetrics) MustRegister(collectors ...prometheus.Collector) {
	for _, collector := range collectors {
		if err := d.Register(collector); err != nil {
			panic(err)
		}
	}
}

func (d *describedMetrics) Unregister(collector prometheus.Collector) bool {
	return d.registry.Unregister(collector)
}

var (
	alertSeries   = regexp.MustCompile(`\b(builder_\w+)(\{([^}]*)\})?`)
	alertMatcher  = regexp.MustCompile(`(\w+)\s*(?:=~|!~|!=|=)`)
	alertGrouping = regexp.MustCompile(`\b(?:by|without)\s*\(([^)]*)\)`)
)

// TestTheAlertsUseOnlyRegisteredMetrics reads the alert rules and proves every series and label
// they use is one the server registers, with the agents or with M1's executor (EXECUTION, B80; a
// rule may fit one of them, as the slots' gauges are M1's scheduler's): a renamed metric or label
// fails here, not silently in Prometheus. Firing and recovery of the rules need promtool (TODO.md).
func TestTheAlertsUseOnlyRegisteredMetrics(t *testing.T) {
	t.Parallel()
	registered := &describedMetrics{registry: prometheus.NewRegistry(), labels: map[string][]string{}}
	for _, onAgents := range []bool{false, true} {
		modes := &describedMetrics{registry: prometheus.NewRegistry(), labels: registered.labels}
		application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, OnAgents: onAgents, Registerer: modes})
		_, err := server.NewChangeFeedErrors(application.Events, modes)
		require.NoError(t, err)
		_, err = service.NewOriginMetrics(modes, server.Namespace) // main registers them with the origin service
		require.NoError(t, err)
		require.NoError(t, server.RegisterExecution(modes, "agent")) // main registers it at the start
		_, err = leadership.NewMetrics(modes, server.Namespace)      // main registers them with the leadership
		require.NoError(t, err)
		// the agents' hub registers on a registry of its own in the test application, as main's does
		families, err := application.AgentMetrics.Gather()
		require.NoError(t, err)
		for _, family := range families {
			var labels []string
			if metrics := family.GetMetric(); len(metrics) > 0 {
				for _, pair := range metrics[0].GetLabel() {
					labels = append(labels, pair.GetName())
				}
			}
			registered.labels[family.GetName()] = labels
		}
	}

	content, err := os.ReadFile("../../deploy/prometheus/alerts.yml")
	require.NoError(t, err)
	var rules struct {
		Groups []struct {
			Rules []struct {
				Alert string `yaml:"alert"`
				Expr  string `yaml:"expr"`
			} `yaml:"rules"`
		} `yaml:"groups"`
	}
	require.NoError(t, yaml.Unmarshal(content, &rules))
	alerts := 0
	for _, group := range rules.Groups {
		for _, rule := range group.Rules {
			alerts++
			requireRegistered(t, registered.labels, rule.Alert, rule.Expr)
		}
	}
	require.Equal(t, 10, alerts, "every rule read")
}

// requireRegistered fails the test when the expression of the alert uses a metric or a label the
// server does not register.
func requireRegistered(t *testing.T, registered map[string][]string, alert, expression string) {
	t.Helper()
	usable := map[string]bool{}
	for _, series := range alertSeries.FindAllStringSubmatch(expression, -1) {
		name, labels, found := registeredSeries(registered, series[1])
		require.True(t, found, "%s uses %s, which the server does not register", alert, series[1])
		for _, label := range labels {
			usable[label] = true
		}
		for _, matcher := range alertMatcher.FindAllStringSubmatch(series[3], -1) {
			require.Contains(t, labels, matcher[1], "%s matches %s on the label %s, which it lacks", alert, name, matcher[1])
		}
	}
	for _, grouping := range alertGrouping.FindAllStringSubmatch(expression, -1) {
		for label := range strings.SplitSeq(grouping[1], ",") {
			label = strings.TrimSpace(label)
			require.True(t, usable[label], "%s groups by %s, a label of none of its series", alert, label)
		}
	}
}

// registeredSeries answers the metric a series of the expression belongs to and its labels: a
// histogram's _bucket series has le besides, its _sum and _count series none more.
func registeredSeries(registered map[string][]string, series string) (string, []string, bool) {
	if labels, found := registered[series]; found {
		return series, labels, true
	}
	for _, suffix := range []string{"_bucket", "_sum", "_count"} {
		name, trimmed := strings.CutSuffix(series, suffix)
		labels, found := registered[name]
		if !trimmed || !found {
			continue
		}
		if suffix == "_bucket" {
			labels = append(labels[:len(labels):len(labels)], "le")
		}
		return name, labels, true
	}
	return "", nil, false
}
