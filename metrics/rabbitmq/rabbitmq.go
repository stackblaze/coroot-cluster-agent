// Package rabbitmq collects RabbitMQ statistics from the node's own
// Prometheus plugin (rabbitmq_prometheus) and reports the small part of them
// Coroot reads. Each target is one node: queues are reported by the node that
// leads them.
package rabbitmq

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/coroot/coroot-cluster-agent/common"
	"github.com/coroot/logger"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

var (
	dUp          = common.Desc("rabbitmq_up", "")
	dScrapeError = common.Desc("rabbitmq_scrape_error", "", "error")
	dInfo        = common.Desc("rabbitmq_info", "", "cluster", "node", "version")

	dClusterNodesSeen = common.Desc("rabbitmq_cluster_nodes_seen", "Number of running cluster nodes this node is connected to, itself included")

	dMemoryUsed    = common.Desc("rabbitmq_node_memory_used_bytes", "Memory used by the node")
	dMemoryLimit   = common.Desc("rabbitmq_node_memory_limit_bytes", "Memory use at which the node blocks publishers (high watermark)")
	dDiskFree      = common.Desc("rabbitmq_node_disk_free_bytes", "Free space on the data directory's volume")
	dDiskFreeLimit = common.Desc("rabbitmq_node_disk_free_limit_bytes", "Free space at which the node blocks publishers (low watermark)")
	dAlarm         = common.Desc("rabbitmq_node_alarm", "1 while the node's resource alarm is raised", "alarm")
	dConnections   = common.Desc("rabbitmq_node_connections", "Number of open client connections")
	dChannels      = common.Desc("rabbitmq_node_channels", "Number of open channels")

	dPublished    = common.Desc("rabbitmq_messages_published_total", "Total number of messages received from publishers")
	dDelivered    = common.Desc("rabbitmq_messages_delivered_total", "Total number of messages delivered to consumers")
	dAcknowledged = common.Desc("rabbitmq_messages_acknowledged_total", "Total number of messages acknowledged by consumers")
	dRedelivered  = common.Desc("rabbitmq_messages_redelivered_total", "Total number of messages delivered again")
	dUnroutable   = common.Desc("rabbitmq_messages_unroutable_total", "Total number of messages that matched no queue", "action")

	dQueueReady     = common.Desc("rabbitmq_queue_messages_ready", "Messages ready to be delivered", "vhost", "queue")
	dQueueUnacked   = common.Desc("rabbitmq_queue_messages_unacked", "Messages delivered but not yet acknowledged", "vhost", "queue")
	dQueueConsumers = common.Desc("rabbitmq_queue_consumers", "Number of consumers of the queue", "vhost", "queue")
)

// nodeMetrics maps the plugin's families to ours. The global counters have a
// series for each protocol and queue type, which are summed.
var nodeMetrics = []struct {
	family string
	desc   *prometheus.Desc
	typ    prometheus.ValueType
	labels []string
}{
	{"rabbitmq_process_resident_memory_bytes", dMemoryUsed, prometheus.GaugeValue, nil},
	{"rabbitmq_resident_memory_limit_bytes", dMemoryLimit, prometheus.GaugeValue, nil},
	{"rabbitmq_disk_space_available_bytes", dDiskFree, prometheus.GaugeValue, nil},
	{"rabbitmq_disk_space_available_limit_bytes", dDiskFreeLimit, prometheus.GaugeValue, nil},
	{"rabbitmq_alarms_memory_used_watermark", dAlarm, prometheus.GaugeValue, []string{"memory"}},
	{"rabbitmq_alarms_free_disk_space_watermark", dAlarm, prometheus.GaugeValue, []string{"disk"}},
	{"rabbitmq_alarms_file_descriptor_limit", dAlarm, prometheus.GaugeValue, []string{"file_descriptors"}},
	{"rabbitmq_connections", dConnections, prometheus.GaugeValue, nil},
	{"rabbitmq_channels", dChannels, prometheus.GaugeValue, nil},
	{"rabbitmq_global_messages_received_total", dPublished, prometheus.CounterValue, nil},
	{"rabbitmq_global_messages_delivered_total", dDelivered, prometheus.CounterValue, nil},
	{"rabbitmq_global_messages_acknowledged_total", dAcknowledged, prometheus.CounterValue, nil},
	{"rabbitmq_global_messages_redelivered_total", dRedelivered, prometheus.CounterValue, nil},
	{"rabbitmq_global_messages_unroutable_dropped_total", dUnroutable, prometheus.CounterValue, []string{"dropped"}},
	{"rabbitmq_global_messages_unroutable_returned_total", dUnroutable, prometheus.CounterValue, []string{"returned"}},
}

const (
	// About 1 KB per queue in the detailed output.
	maxResponseSize = 64 << 20
	maxQueues       = 200

	pathNode = "/metrics"
	// Without a vhost parameter the plugin covers all of them. The consumers
	// are also in the queue_metrics family, but only among many others that
	// are not needed; the plugin leaves queue_consumer_count out when both
	// are asked for.
	pathQueues = "/metrics/detailed?family=queue_coarse_metrics&family=queue_consumer_count"
)

type families map[string]*dto.MetricFamily

type Collector struct {
	baseURL string
	client  *http.Client
	timeout time.Duration
	logger  logger.Logger
}

// New returns a collector for the node whose Prometheus plugin is at baseURL
// (scheme://host:port).
func New(baseURL string, client *http.Client, timeout time.Duration, logger logger.Logger) *Collector {
	return &Collector{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  client,
		timeout: timeout,
		logger:  logger,
	}
}

func (c *Collector) Close() error {
	c.client.CloseIdleConnections()
	return nil
}

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- dUp
}

func (c *Collector) get(ctx context.Context, path string) (families, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s: %s", path, resp.Status)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	res, err := parser.TextToMetricFamilies(io.LimitReader(resp.Body, maxResponseSize))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return res, nil
}

func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()

	node, err := c.get(ctx, pathNode)
	if err != nil {
		c.logger.Warning(err)
		ch <- common.Gauge(dUp, 0)
		ch <- common.Gauge(dScrapeError, 1, err.Error())
		return
	}
	ch <- common.Gauge(dUp, 1)
	collectNode(ch, node)

	queues, err := c.get(ctx, pathQueues)
	if err != nil {
		c.logger.Warning(err)
		ch <- common.Gauge(dScrapeError, 1, err.Error())
		return
	}
	for _, q := range ledQueues(queues) {
		// A stream keeps its messages after they were read, and its "ready"
		// is all of them: not a backlog.
		if !q.stream {
			ch <- common.Gauge(dQueueReady, q.ready, q.vhost, q.name)
		}
		ch <- common.Gauge(dQueueUnacked, q.unacked, q.vhost, q.name)
		ch <- common.Gauge(dQueueConsumers, q.consumers, q.vhost, q.name)
	}
}

func collectNode(ch chan<- prometheus.Metric, f families) {
	ch <- common.Gauge(dInfo, 1,
		f.label("rabbitmq_identity_info", "rabbitmq_cluster"),
		f.label("rabbitmq_identity_info", "rabbitmq_node"),
		f.label("rabbitmq_build_info", "rabbitmq_version"))
	if n, ok := nodesSeen(f); ok {
		ch <- common.Gauge(dClusterNodesSeen, n)
	}
	for _, m := range nodeMetrics {
		if f[m.family] == nil {
			continue
		}
		sum := 0.
		for _, s := range f[m.family].Metric {
			sum += value(s)
		}
		ch <- prometheus.MustNewConstMetric(m.desc, m.typ, sum, m.labels...)
	}
}

// nodesSeen counts the Erlang nodes this one is connected to, and itself.
func nodesSeen(f families) (float64, bool) {
	// A node without peers has no erlang_vm_dist_node_state series. The other
	// statistics of the Erlang VM come from the same set of collectors, so
	// they tell this from a node that does not report its peers.
	if f["erlang_vm_atoms"] == nil && f["erlang_vm_dist_node_state"] == nil {
		return 0, false
	}
	n := 1.
	for _, s := range f["erlang_vm_dist_node_state"].GetMetric() {
		// The command line tools (kubectl exec, probes) connect as nodes too.
		if strings.HasPrefix(label(s, "peer"), "rabbitmqcli-") {
			continue
		}
		if value(s) == 3 { // 1 and 2 are stages of connecting
			n++
		}
	}
	return n, true
}

type queueId struct {
	vhost, name string
}

type queue struct {
	queueId
	stream                    bool
	ready, unacked, consumers float64
}

// ledQueues returns the queues this node leads, at most maxQueues of them,
// those with the most messages first.
func ledQueues(f families) []*queue {
	id := func(s *dto.Metric) queueId {
		return queueId{vhost: label(s, "vhost"), name: label(s, "queue")}
	}

	// A quorum queue or a stream is known to every node that has a replica,
	// and a node that used to lead it can still have its old figures.
	queues := map[queueId]*queue{}
	streams := map[queueId]bool{}
	for _, s := range f["rabbitmq_detailed_queue_info"].GetMetric() {
		if label(s, "membership") == "leader" {
			queues[id(s)] = nil
			streams[id(s)] = label(s, "queue_type") == "rabbit_stream_queue"
		}
	}
	read := func(family string, set func(q *queue, v float64)) {
		for _, s := range f[family].GetMetric() {
			i := id(s)
			q, led := queues[i]
			if !led {
				continue
			}
			if q == nil {
				q = &queue{queueId: i, stream: streams[i]}
				queues[i] = q
			}
			set(q, value(s))
		}
	}
	read("rabbitmq_detailed_queue_messages_ready", func(q *queue, v float64) { q.ready = v })
	read("rabbitmq_detailed_queue_messages_unacked", func(q *queue, v float64) { q.unacked = v })
	read("rabbitmq_detailed_queue_consumers", func(q *queue, v float64) { q.consumers = v })

	res := make([]*queue, 0, len(queues))
	for _, q := range queues {
		if q != nil { // just declared: no figures yet
			res = append(res, q)
		}
	}
	return common.TopN(res, maxQueues, func(a, b *queue) bool {
		if am, bm := a.ready+a.unacked, b.ready+b.unacked; am != bm {
			return am > bm
		}
		if a.vhost != b.vhost {
			return a.vhost < b.vhost
		}
		return a.name < b.name
	})
}

// label returns a label of the family's only series.
func (f families) label(family, name string) string {
	for _, s := range f[family].GetMetric() {
		return label(s, name)
	}
	return ""
}

func label(s *dto.Metric, name string) string {
	for _, l := range s.Label {
		if l.GetName() == name {
			return l.GetValue()
		}
	}
	return ""
}

// value of a gauge, a counter or an untyped series (as the alarms are).
func value(s *dto.Metric) float64 {
	switch {
	case s.Gauge != nil:
		return s.Gauge.GetValue()
	case s.Counter != nil:
		return s.Counter.GetValue()
	}
	return s.Untyped.GetValue()
}
