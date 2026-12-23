package rabbitmq

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coroot/logger"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// What a RabbitMQ 4.2.6 node answers on /metrics, shortened. PEERS stands for
// the connected Erlang nodes, MEMORY_ALARM for the state of that alarm.
const nodeOutput = `# TYPE erlang_vm_dist_node_state gauge
# HELP erlang_vm_dist_node_state The current state of the distribution link. The state is represented as a numerical value where ` + "`pending=1', `up_pending=2' and `up=3'" + `.
PEERS# TYPE erlang_vm_atoms gauge
# HELP erlang_vm_atoms The number of atoms currently existing at the local node.
erlang_vm_atoms 71263
# TYPE rabbitmq_process_open_fds gauge
# HELP rabbitmq_process_open_fds Open file descriptors
rabbitmq_process_open_fds 0
# TYPE rabbitmq_process_resident_memory_bytes gauge
# HELP rabbitmq_process_resident_memory_bytes Memory used in bytes
rabbitmq_process_resident_memory_bytes 135069696
# TYPE rabbitmq_disk_space_available_bytes gauge
# HELP rabbitmq_disk_space_available_bytes Disk space available in bytes
rabbitmq_disk_space_available_bytes 120022831104
# TYPE rabbitmq_resident_memory_limit_bytes gauge
# HELP rabbitmq_resident_memory_limit_bytes Memory high watermark in bytes
rabbitmq_resident_memory_limit_bytes 40452983193
# TYPE rabbitmq_disk_space_available_limit_bytes gauge
# HELP rabbitmq_disk_space_available_limit_bytes Free disk space low watermark in bytes
rabbitmq_disk_space_available_limit_bytes 50000000
# TYPE rabbitmq_queue_messages_ready gauge
# HELP rabbitmq_queue_messages_ready Messages ready to be delivered to consumers
rabbitmq_queue_messages_ready 32
# TYPE rabbitmq_connections gauge
# HELP rabbitmq_connections Connections currently open
rabbitmq_connections 1
# TYPE rabbitmq_channels gauge
# HELP rabbitmq_channels Channels currently open
rabbitmq_channels 2
# TYPE rabbitmq_build_info untyped
# HELP rabbitmq_build_info RabbitMQ & Erlang/OTP version info
rabbitmq_build_info{rabbitmq_version="4.2.6",prometheus_plugin_version="4.2.6",prometheus_client_version="6.1.1",erlang_version="27.3.4.11"} 1
# TYPE rabbitmq_identity_info untyped
# HELP rabbitmq_identity_info RabbitMQ node & cluster identity info
rabbitmq_identity_info{rabbitmq_node="rabbit@mq-server-0.mq-nodes.ns",rabbitmq_cluster="mq",rabbitmq_cluster_permanent_id="rabbitmq-cluster-id-iDKJ9XX_ztCaInxhqVe2_g",rabbitmq_endpoint="aggregated"} 1
# TYPE rabbitmq_global_messages_delivered_total counter
# HELP rabbitmq_global_messages_delivered_total Total number of messages delivered to consumers
rabbitmq_global_messages_delivered_total{protocol="amqp091",queue_type="rabbit_classic_queue"} 7.0
rabbitmq_global_messages_delivered_total{protocol="amqp091",queue_type="rabbit_quorum_queue"} 3.0
rabbitmq_global_messages_delivered_total{protocol="amqp10",queue_type="rabbit_quorum_queue"} 1.0
rabbitmq_global_messages_delivered_total{protocol="stream",queue_type="rabbit_stream_queue"} 0.0
# TYPE rabbitmq_global_messages_delivered_get_manual_ack_total counter
# HELP rabbitmq_global_messages_delivered_get_manual_ack_total Total number of messages delivered to consumers using basic.get with manual acknowledgment
rabbitmq_global_messages_delivered_get_manual_ack_total{protocol="amqp091",queue_type="rabbit_quorum_queue"} 3.0
# TYPE rabbitmq_global_messages_unroutable_returned_total counter
# HELP rabbitmq_global_messages_unroutable_returned_total Total number of messages published as mandatory into an exchange and returned to the publisher as unroutable
rabbitmq_global_messages_unroutable_returned_total{protocol="amqp091"} 1.0
rabbitmq_global_messages_unroutable_returned_total{protocol="amqp10"} 0.0
# TYPE rabbitmq_global_messages_acknowledged_total counter
# HELP rabbitmq_global_messages_acknowledged_total Total number of messages acknowledged by consumers
rabbitmq_global_messages_acknowledged_total{protocol="amqp091",queue_type="rabbit_classic_queue"} 4.0
rabbitmq_global_messages_acknowledged_total{protocol="amqp091",queue_type="rabbit_quorum_queue"} 3.0
# TYPE rabbitmq_global_messages_received_total counter
# HELP rabbitmq_global_messages_received_total Total number of messages received from publishers
rabbitmq_global_messages_received_total{protocol="amqp091"} 35.0
rabbitmq_global_messages_received_total{protocol="amqp10"} 5.0
# TYPE rabbitmq_global_messages_redelivered_total counter
# HELP rabbitmq_global_messages_redelivered_total Total number of messages redelivered to consumers
rabbitmq_global_messages_redelivered_total{protocol="amqp091",queue_type="rabbit_classic_queue"} 1.0
# TYPE rabbitmq_global_messages_unroutable_dropped_total counter
# HELP rabbitmq_global_messages_unroutable_dropped_total Total number of messages published as non-mandatory into an exchange and dropped as unroutable
rabbitmq_global_messages_unroutable_dropped_total{protocol="amqp091"} 2.0
rabbitmq_global_messages_unroutable_dropped_total{protocol="amqp10"} 0.0
# TYPE rabbitmq_alarms_file_descriptor_limit untyped
# HELP rabbitmq_alarms_file_descriptor_limit is 1 if file descriptor limit alarm is in effect
rabbitmq_alarms_file_descriptor_limit 0
# TYPE rabbitmq_alarms_free_disk_space_watermark untyped
# HELP rabbitmq_alarms_free_disk_space_watermark is 1 if free disk space watermark alarm is in effect
rabbitmq_alarms_free_disk_space_watermark 0
# TYPE rabbitmq_alarms_memory_used_watermark untyped
# HELP rabbitmq_alarms_memory_used_watermark is 1 if VM memory watermark alarm is in effect
rabbitmq_alarms_memory_used_watermark MEMORY_ALARM
# TYPE rabbitmq_unreachable_cluster_peers_count gauge
# HELP rabbitmq_unreachable_cluster_peers_count Number of peers in the cluster the current node cannot reach.
rabbitmq_unreachable_cluster_peers_count 0
`

// The metrics of nodeOutput, without the number of nodes and the memory alarm.
func nodeSamples() map[string]float64 {
	return map[string]float64{
		"rabbitmq_up": 1,
		"rabbitmq_info,cluster=mq,node=rabbit@mq-server-0.mq-nodes.ns,version=4.2.6": 1,
		"rabbitmq_node_memory_used_bytes":                                            135069696,
		"rabbitmq_node_memory_limit_bytes":                                           40452983193,
		"rabbitmq_node_disk_free_bytes":                                              120022831104,
		"rabbitmq_node_disk_free_limit_bytes":                                        50000000,
		"rabbitmq_node_alarm,alarm=disk":                                             0,
		"rabbitmq_node_alarm,alarm=file_descriptors":                                 0,
		"rabbitmq_node_connections":                                                  1,
		"rabbitmq_node_channels":                                                     2,
		"rabbitmq_messages_published_total":                                          40,
		"rabbitmq_messages_delivered_total":                                          11,
		"rabbitmq_messages_acknowledged_total":                                       7,
		"rabbitmq_messages_redelivered_total":                                        1,
		"rabbitmq_messages_unroutable_total,action=dropped":                          2,
		"rabbitmq_messages_unroutable_total,action=returned":                         1,
	}
}

type testQueue struct {
	vhost, name, membership   string // the names as they are escaped in the output
	ready, unacked, consumers int
	noFigures                 bool
	stream                    bool
}

// queueOutput is what the node answers on /metrics/detailed.
func queueOutput(queues ...testQueue) string {
	var b strings.Builder
	family := func(name, help string, value func(q testQueue) int) {
		fmt.Fprintf(&b, "# TYPE rabbitmq_detailed_%s gauge\n# HELP rabbitmq_detailed_%s %s\n", name, name, help)
		for _, q := range queues {
			if !q.noFigures {
				fmt.Fprintf(&b, "rabbitmq_detailed_%s{vhost=\"%s\",queue=\"%s\"} %d\n", name, q.vhost, q.name, value(q))
			}
		}
	}
	family("queue_messages_ready", "Messages ready to be delivered to consumers", func(q testQueue) int { return q.ready })
	family("queue_messages_unacked", "Messages delivered to consumers but not yet acknowledged", func(q testQueue) int { return q.unacked })
	family("queue_messages", "Sum of ready and unacknowledged messages - total queue depth", func(q testQueue) int { return q.ready + q.unacked })
	family("queue_consumers", "Consumers on a queue", func(q testQueue) int { return q.consumers })
	b.WriteString("# TYPE rabbitmq_detailed_queue_info gauge\n# HELP rabbitmq_detailed_queue_info A metric with a constant '1' value and labels that provide some queue details\n")
	for _, q := range queues {
		if q.membership != "" {
			typ := "rabbit_quorum_queue"
			if q.stream {
				typ = "rabbit_stream_queue"
			}
			fmt.Fprintf(&b, "rabbitmq_detailed_queue_info{vhost=\"%s\",queue=\"%s\",queue_type=\"%s\",membership=\"%s\"} 1\n", q.vhost, q.name, typ, q.membership)
		}
	}
	return b.String()
}

// collect scrapes a node with the given outputs; an empty one is an error 500.
func collect(t *testing.T, node, queues string) map[string]float64 {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := node
		switch r.URL.Path {
		case "/metrics":
		case "/metrics/detailed":
			body = queues
			if f := r.URL.Query()["family"]; len(f) != 2 || f[0] != "queue_coarse_metrics" || f[1] != "queue_consumer_count" {
				t.Errorf("families: %v", f)
			}
		default:
			t.Errorf("unexpected request: %s", r.URL)
		}
		if body == "" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	c := New(srv.URL, srv.Client(), time.Second, logger.NewKlog("test"))
	ch := make(chan prometheus.Metric, 1000)
	c.Collect(ch)
	close(ch)
	res := map[string]float64{}
	for m := range ch {
		var d dto.Metric
		if err := m.Write(&d); err != nil {
			t.Fatal(err)
		}
		key := strings.SplitN(strings.TrimPrefix(m.Desc().String(), `Desc{fqName: "`), `"`, 2)[0]
		for _, l := range d.Label {
			key += "," + l.GetName() + "=" + l.GetValue()
		}
		v := d.GetGauge().GetValue()
		if d.Counter != nil {
			v = d.GetCounter().GetValue()
		}
		res[key] = v
	}
	return res
}

func check(t *testing.T, got, want map[string]float64) {
	t.Helper()
	for k, v := range want {
		if g, ok := got[k]; !ok || g != v {
			t.Errorf("%s = %v (present: %v), want %v", k, g, ok, v)
		}
	}
	for k, v := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("unexpected %s = %v", k, v)
		}
	}
}

func TestCollectSingleNode(t *testing.T) {
	node := strings.NewReplacer("PEERS", "", "MEMORY_ALARM", "0").Replace(nodeOutput)
	want := nodeSamples()
	want["rabbitmq_cluster_nodes_seen"] = 1
	want["rabbitmq_node_alarm,alarm=memory"] = 0
	want["rabbitmq_queue_messages_ready,queue=jobs,vhost=/"] = 20
	want["rabbitmq_queue_messages_unacked,queue=jobs,vhost=/"] = 4
	want["rabbitmq_queue_consumers,queue=jobs,vhost=/"] = 2
	want[`rabbitmq_queue_messages_ready,queue=a "b"\c,vhost=my host`] = 0
	want[`rabbitmq_queue_messages_unacked,queue=a "b"\c,vhost=my host`] = 0
	want[`rabbitmq_queue_consumers,queue=a "b"\c,vhost=my host`] = 0
	check(t, collect(t, node, queueOutput(
		testQueue{vhost: "/", name: "jobs", membership: "leader", ready: 20, unacked: 4, consumers: 2},
		testQueue{vhost: "my host", name: `a \"b\"\\c`, membership: "leader"},
	)), want)
}

func TestCollectClusterNode(t *testing.T) {
	node := strings.NewReplacer("PEERS", `erlang_vm_dist_node_state{peer="rabbit@mq-server-1.mq-nodes.ns"} 3
erlang_vm_dist_node_state{peer="rabbit@mq-server-2.mq-nodes.ns"} 1
erlang_vm_dist_node_state{peer="rabbitmqcli-943-rabbit@mq-server-0.mq-nodes.ns"} 3
`, "MEMORY_ALARM", "1").Replace(nodeOutput)
	want := nodeSamples()
	want["rabbitmq_cluster_nodes_seen"] = 2 // one is still connecting, one is rabbitmqctl
	want["rabbitmq_node_alarm,alarm=memory"] = 1
	want["rabbitmq_queue_messages_ready,queue=led,vhost=/"] = 5
	want["rabbitmq_queue_messages_unacked,queue=led,vhost=/"] = 0
	want["rabbitmq_queue_consumers,queue=led,vhost=/"] = 0
	// No "ready" for a stream: it is what the stream keeps, not a backlog.
	want["rabbitmq_queue_messages_unacked,queue=log,vhost=/"] = 0
	want["rabbitmq_queue_consumers,queue=log,vhost=/"] = 1
	check(t, collect(t, node, queueOutput(
		testQueue{vhost: "/", name: "led", membership: "leader", ready: 5},
		testQueue{vhost: "/", name: "log", membership: "leader", ready: 1000, consumers: 1, stream: true},
		testQueue{vhost: "/", name: "followed", membership: "follower", noFigures: true},
		// Left over from when this node was the leader.
		testQueue{vhost: "/", name: "handed-over", membership: "follower", ready: 100},
		testQueue{vhost: "/", name: "moved-away", ready: 100},
		testQueue{vhost: "/", name: "just-declared", membership: "leader", noFigures: true},
	)), want)
}

func TestCollectManyQueues(t *testing.T) {
	var queues []testQueue
	for i := range maxQueues + 50 {
		q := testQueue{vhost: "/", name: fmt.Sprintf("q%03d", i), membership: "leader"}
		if i >= 240 { // the only ones with messages, last by name
			q.ready, q.unacked = 1, i
		}
		queues = append(queues, q)
	}
	node := strings.NewReplacer("PEERS", "", "MEMORY_ALARM", "0").Replace(nodeOutput)
	got := collect(t, node, queueOutput(queues...))
	n := 0
	for k := range got {
		if strings.HasPrefix(k, "rabbitmq_queue_messages_ready,") {
			n++
		}
	}
	if n != maxQueues {
		t.Errorf("%d queues reported, want %d", n, maxQueues)
	}
	for name, want := range map[string]bool{"q249": true, "q240": true, "q000": true, "q189": true, "q190": false, "q239": false} {
		if _, ok := got["rabbitmq_queue_messages_unacked,queue="+name+",vhost=/"]; ok != want {
			t.Errorf("%s reported: %v, want %v", name, ok, want)
		}
	}
}

func TestCollectErrors(t *testing.T) {
	check(t, collect(t, "", queueOutput()), map[string]float64{
		"rabbitmq_up": 0,
		"rabbitmq_scrape_error,error=/metrics: 500 Internal Server Error": 1,
	})

	// The node's own figures do not depend on those of its queues.
	want := nodeSamples()
	want["rabbitmq_cluster_nodes_seen"] = 1
	want["rabbitmq_node_alarm,alarm=memory"] = 0
	want["rabbitmq_scrape_error,error="+pathQueues+": 500 Internal Server Error"] = 1
	check(t, collect(t, strings.NewReplacer("PEERS", "", "MEMORY_ALARM", "0").Replace(nodeOutput), ""), want)

	// A plugin without the statistics of the Erlang VM does not tell the peers.
	node := "rabbitmq_connections 3\n"
	got := collect(t, node, queueOutput())
	if v, ok := got["rabbitmq_cluster_nodes_seen"]; ok {
		t.Errorf("unexpected rabbitmq_cluster_nodes_seen = %v", v)
	}
	if got["rabbitmq_node_connections"] != 3 {
		t.Errorf("got %v", got)
	}
}
