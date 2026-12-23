package kafka

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"maps"
	"math/big"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coroot/coroot-cluster-agent/common"
	"github.com/coroot/logger"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// samples returns what f emits as name,label=value,... -> value.
func samples(t *testing.T, f func(ch chan<- prometheus.Metric)) map[string]float64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 10000)
	f(ch)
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
		if _, ok := res[key]; ok {
			t.Errorf("reported twice: %s", key)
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

func metaTopic(name string, partitions ...kmsg.MetadataResponseTopicPartition) kmsg.MetadataResponseTopic {
	for i := range partitions {
		partitions[i].Partition = int32(i)
	}
	return kmsg.MetadataResponseTopic{Topic: &name, Partitions: partitions}
}

func metaPartition(leader int32, replicas, isr []int32) kmsg.MetadataResponseTopicPartition {
	return kmsg.MetadataResponseTopicPartition{Leader: leader, Replicas: replicas, ISR: isr}
}

// Broker 3 of three has just stopped: its partition of "solo" has no other
// replica, those of "orders" and the offsets topic are under-replicated.
func degradedCluster() *kmsg.MetadataResponse {
	id := "cluster"
	return &kmsg.MetadataResponse{
		ClusterID: &id,
		Brokers: []kmsg.MetadataResponseBroker{
			{NodeID: 2, Host: "kafka-2.kafka-brokers.ns.svc", Port: 9092},
			{NodeID: 1, Host: "kafka-1.kafka-brokers.ns.svc", Port: 9092},
		},
		Topics: []kmsg.MetadataResponseTopic{
			metaTopic("orders",
				metaPartition(1, []int32{1, 2, 3}, []int32{1, 2}),
				metaPartition(2, []int32{2, 1}, []int32{2, 1}),
				metaPartition(1, []int32{1, 2}, []int32{1, 2}),
			),
			metaTopic("solo",
				metaPartition(1, []int32{1}, []int32{1}),
				metaPartition(-1, []int32{3}, []int32{3}),
			),
			metaTopic("__consumer_offsets", metaPartition(2, []int32{3, 2, 1}, []int32{2, 1})),
		},
	}
}

func logDir(total, usable int64, sizes map[string]int64) kmsg.DescribeLogDirsResponseDir {
	d := kmsg.DescribeLogDirsResponseDir{TotalBytes: total, UsableBytes: usable}
	for name, size := range sizes {
		d.Topics = append(d.Topics, kmsg.DescribeLogDirsResponseDirTopic{
			Topic:      name,
			Partitions: []kmsg.DescribeLogDirsResponseDirTopicPartition{{Partition: 0, Size: size - 1}, {Partition: 1, Size: 1}},
		})
	}
	return d
}

func TestEmitDegradedCluster(t *testing.T) {
	s := newSnapshot(degradedCluster(), 1)
	s.version = "4.2"
	s.controllerID = 1
	s.endOffsets = map[partition]int64{{"orders", 0}: 100, {"orders", 2}: 20, {"solo", 0}: 7}
	s.logDirs = []kmsg.DescribeLogDirsResponseDir{
		logDir(1000, 400, map[string]int64{"orders": 50}),
		logDir(1000, 300, map[string]int64{"orders": 5, "solo": 3, "__consumer_offsets": 9}),
	}
	check(t, samples(t, s.emit), map[string]float64{
		"kafka_info,broker_id=1,cluster_id=cluster,version=4.2": 1,
		"kafka_cluster_brokers":                                 2,
		"kafka_controller":                                      1,
		"kafka_topic_partitions,topic=orders":                   2,
		"kafka_topic_under_replicated_partitions,topic=orders":  1,
		"kafka_topic_single_replica_partitions,topic=orders":    0,
		"kafka_topic_messages_total,topic=orders":               120,
		"kafka_topic_log_size_bytes,topic=orders":               55,
		"kafka_topic_partitions,topic=solo":                     1,
		"kafka_topic_under_replicated_partitions,topic=solo":    0,
		"kafka_topic_single_replica_partitions,topic=solo":      1,
		"kafka_topic_offline_partitions,topic=solo":             1,
		"kafka_topic_messages_total,topic=solo":                 7,
		"kafka_topic_log_size_bytes,topic=solo":                 3,
		"kafka_topic_log_size_bytes,topic=__consumer_offsets":   9,
		"kafka_log_dir_total_bytes":                             2000,
		"kafka_log_dir_usable_bytes":                            700,
	})

	// Broker 2 is not the lowest id, so it leaves the offline partition to
	// broker 1. Nothing but the metadata could be read from it.
	check(t, samples(t, newSnapshot(degradedCluster(), 2).emit), map[string]float64{
		"kafka_info,broker_id=2,cluster_id=cluster,version=":               1,
		"kafka_cluster_brokers":                                            2,
		"kafka_topic_partitions,topic=orders":                              1,
		"kafka_topic_under_replicated_partitions,topic=orders":             0,
		"kafka_topic_single_replica_partitions,topic=orders":               0,
		"kafka_topic_partitions,topic=__consumer_offsets":                  1,
		"kafka_topic_under_replicated_partitions,topic=__consumer_offsets": 1,
		"kafka_topic_single_replica_partitions,topic=__consumer_offsets":   0,
	})
}

func TestEmitPartialData(t *testing.T) {
	s := newSnapshot(degradedCluster(), 1)
	s.controllerID = 2
	// The offset of orders/2 is missing: a lower sum would read as a reset.
	s.endOffsets = map[partition]int64{{"orders", 0}: 100, {"solo", 0}: 7}
	s.logDirs = []kmsg.DescribeLogDirsResponseDir{logDir(-1, -1, map[string]int64{"orders": 50})}
	got := samples(t, s.emit)
	if v, ok := got["kafka_controller"]; !ok || v != 0 {
		t.Errorf("kafka_controller = %v (present: %v), want 0", v, ok)
	}
	for _, k := range []string{"kafka_topic_messages_total,topic=orders", "kafka_log_dir_total_bytes", "kafka_log_dir_usable_bytes"} {
		if v, ok := got[k]; ok {
			t.Errorf("unexpected %s = %v", k, v)
		}
	}
	if got["kafka_topic_messages_total,topic=solo"] != 7 {
		t.Errorf("the other topics must not be affected: %v", got)
	}
}

func TestTopicLimit(t *testing.T) {
	meta := &kmsg.MetadataResponse{Brokers: []kmsg.MetadataResponseBroker{{NodeID: 1}}}
	sizes := map[string]int64{}
	for i := range maxTopics + 10 {
		name := fmt.Sprintf("t%03d", i)
		meta.Topics = append(meta.Topics, metaTopic(name, metaPartition(1, []int32{1}, []int32{1})))
		sizes[name] = int64(i + 1)
	}
	s := newSnapshot(meta, 1)
	s.logDirs = []kmsg.DescribeLogDirsResponseDir{logDir(1, 1, sizes)}
	topics := s.topics()
	if len(topics) != maxTopics || topics[0].name != "t209" || topics[maxTopics-1].name != "t010" {
		t.Errorf("got %d topics, from %s to %s", len(topics), topics[0].name, topics[len(topics)-1].name)
	}
}

func commits(group string, offsets map[partition]int64) kmsg.OffsetFetchResponseGroup {
	g := kmsg.OffsetFetchResponseGroup{Group: group}
	for p, o := range offsets {
		g.Topics = append(g.Topics, kmsg.OffsetFetchResponseGroupTopic{
			Topic:      p.topic,
			Partitions: []kmsg.OffsetFetchResponseGroupTopicPartition{{Partition: p.id, Offset: o}},
		})
	}
	return g
}

func TestGroups(t *testing.T) {
	groups := consumerGroups([]kmsg.ListGroupsResponseGroup{
		{Group: "billing", ProtocolType: "consumer", GroupType: "Classic"},
		{Group: "new", ProtocolType: "consumer", GroupType: "Consumer"},
		{Group: "app", ProtocolType: "streams", GroupType: "Streams"},
		{Group: "manual"}, // commits offsets without joining; an old broker without types
		{Group: "idle", ProtocolType: "consumer", GroupType: "Classic"},
		{Group: "moved", ProtocolType: "consumer", GroupType: "Classic"},
		{Group: "moved-later", ProtocolType: "consumer", GroupType: "Classic"},
		{Group: "deleted", ProtocolType: "consumer", GroupType: "Consumer"},
		{Group: "dead", ProtocolType: "consumer", GroupType: "Classic"},
		{Group: "denied", ProtocolType: "consumer", GroupType: "Classic"},
		{Group: "share", ProtocolType: "share", GroupType: "Share"},
		{Group: "connect", ProtocolType: "connect", GroupType: "Classic"},
	})
	if got := groups.names(groupTypeConsumer); len(got) != 2 {
		t.Errorf("groups of the consumer type: %v", got)
	}
	if got := groups.names(groupTypeStreams); !slices.Equal(got, []string{"app"}) {
		t.Errorf("groups of the streams type: %v", got)
	}

	for _, d := range []groupDescription{
		{name: "billing", state: "Stable", members: 3},
		{name: "new", state: "Reconciling", members: 2},
		{name: "app", state: "Stable", members: 1},
		{name: "manual", state: "Empty"},
		{name: "idle", state: "Stable", members: 1},
		{name: "moved", errorCode: kerr.NotCoordinator.Code},
		{name: "moved-later", state: "Stable", members: 1},
		{name: "deleted", errorCode: kerr.GroupIDNotFound.Code},
		{name: "dead", state: "Dead"},
	} {
		if err := groups.describe(d); err != nil {
			t.Errorf("%s: %v", d.name, err)
		}
	}
	if err := groups.describe(groupDescription{name: "denied", errorCode: kerr.GroupAuthorizationFailed.Code}); err != kerr.GroupAuthorizationFailed {
		t.Errorf("denied: %v", err)
	}

	for _, g := range []kmsg.OffsetFetchResponseGroup{
		// orders/1 is led by the other broker, orders/2 was read before the
		// commit, and nothing is known of orders/9 any more.
		commits("billing", map[partition]int64{{"orders", 0}: 90, {"orders", 1}: 40, {"orders", 2}: 25, {"orders", 9}: 1}),
		commits("new", map[partition]int64{{"orders", 0}: 100, {"solo", 0}: 5, {"solo", 1}: 5}),
		commits("app", map[partition]int64{{"solo", 0}: 0}),
		commits("manual", map[partition]int64{{"orders", 0}: 0}),
		commits("idle", map[partition]int64{{"orders", 0}: -1}),
		commits("moved", map[partition]int64{{"orders", 0}: 0}),
		{Group: "moved-later", ErrorCode: kerr.NotCoordinator.Code},
	} {
		if err := groups.commit(g); err != nil {
			t.Errorf("%s: %v", g.Group, err)
		}
	}

	s := newSnapshot(degradedCluster(), 1)
	s.groups = groups
	if got := s.remotePartitions(); len(got) != 1 || !slices.Equal(got[2], []partition{{"orders", 1}}) {
		t.Errorf("partitions to ask other brokers for: %v", got)
	}
	s.endOffsets = map[partition]int64{{"orders", 0}: 100, {"orders", 1}: 50, {"orders", 2}: 20, {"solo", 0}: 7}
	got := samples(t, s.emit)
	maps.DeleteFunc(got, func(k string, _ float64) bool { return !strings.HasPrefix(k, "kafka_consumer_group") })
	check(t, got, map[string]float64{
		"kafka_consumer_group_members,group=billing,state=Stable":  3,
		"kafka_consumer_group_members,group=new,state=Reconciling": 2,
		"kafka_consumer_group_members,group=app,state=Stable":      1,
		"kafka_consumer_group_members,group=manual,state=Empty":    0,
		"kafka_consumer_group_members,group=idle,state=Stable":     1,
		"kafka_consumer_group_lag,group=billing,topic=orders":      20,
		"kafka_consumer_group_lag,group=new,topic=orders":          0,
		// No lag of "new" on "solo": the end of its offline partition is unknown.
		"kafka_consumer_group_lag,group=app,topic=solo":      7,
		"kafka_consumer_group_lag,group=manual,topic=orders": 100,
	})
}

func TestGroupLimits(t *testing.T) {
	var listed []kmsg.ListGroupsResponseGroup
	for i := range maxGroups + 5 {
		listed = append(listed, kmsg.ListGroupsResponseGroup{Group: fmt.Sprintf("g%03d", maxGroups+4-i), ProtocolType: "consumer"})
	}
	groups := consumerGroups(listed)
	if len(groups) != maxGroups || groups["g000"] == nil || groups["g200"] != nil {
		t.Errorf("want the first %d groups by name, got %d", maxGroups, len(groups))
	}

	g := &group{committed: map[partition]int64{}}
	leaders, ends := map[partition]int32{}, map[partition]int64{}
	for i := range maxTopics + 5 {
		p := partition{fmt.Sprintf("t%03d", i), 0}
		g.committed[p], leaders[p], ends[p] = 0, 1, int64(i)
	}
	lag := groupSet{"g": g}.lag(leaders, ends)
	if _, ok := lag[groupTopic{"g", "t004"}]; ok || len(lag) != maxTopics || lag[groupTopic{"g", "t204"}] != 204 {
		t.Errorf("want the %d topics with the largest lag, got %d", maxTopics, len(lag))
	}
}

func TestEndOffsets(t *testing.T) {
	req := listOffsetsRequest([]partition{{"a", 0}, {"b", 1}, {"a", 2}})
	if len(req.Topics) != 2 || req.ReplicaID != -1 {
		t.Errorf("request: %+v", req)
	}
	for _, topic := range req.Topics {
		for _, p := range topic.Partitions {
			if p.Timestamp != -1 {
				t.Errorf("%s/%d: timestamp %d is not the latest offset", topic.Topic, p.Partition, p.Timestamp)
			}
		}
	}

	resp := &kmsg.ListOffsetsResponse{Topics: []kmsg.ListOffsetsResponseTopic{{Topic: "a", Partitions: []kmsg.ListOffsetsResponseTopicPartition{
		{Partition: 0, Offset: 5},
		{Partition: 1, Offset: -1, ErrorCode: kerr.NotLeaderForPartition.Code},
	}}}}
	got, err := endOffsets(resp)
	if err != nil { // the leader moved after the metadata was read
		t.Error(err)
	}
	if !maps.Equal(got, map[partition]int64{{"a", 0}: 5}) {
		t.Errorf("offsets: %v", got)
	}
	resp.Topics[0].Partitions[1].ErrorCode = kerr.TopicAuthorizationFailed.Code
	if got, err = endOffsets(resp); err != kerr.TopicAuthorizationFailed || len(got) != 1 {
		t.Errorf("offsets: %v, %v", got, err)
	}
}

func TestMatchBroker(t *testing.T) {
	ip := func(s string) []netip.Addr { return []netip.Addr{netip.MustParseAddr(s)} }
	brokers := []kmsg.MetadataResponseBroker{{NodeID: 0, Port: 9092}, {NodeID: 1, Port: 9092}, {NodeID: 2, Port: 9093}}
	pods := map[int32][]netip.Addr{0: ip("10.0.0.1"), 1: ip("::ffff:10.0.0.2"), 2: nil} // 2 could not be resolved
	shared := map[int32][]netip.Addr{0: ip("10.0.0.1"), 1: ip("10.0.0.2"), 2: ip("10.0.0.2")}
	for _, tc := range []struct {
		name  string
		own   string
		port  int32
		addrs map[int32][]netip.Addr
		id    int32
		ok    bool
	}{
		{"by address", "10.0.0.2", 9092, pods, 1, true},
		{"another listener", "10.0.0.2", 9094, pods, 1, true},
		{"unknown address", "10.0.0.9", 9092, pods, -1, false},
		{"shared address, by port", "10.0.0.2", 9093, shared, 2, true},
		{"shared address, unknown port", "10.0.0.2", 9094, shared, -1, false},
	} {
		if id, ok := matchBroker(ip(tc.own), tc.port, brokers, tc.addrs); id != tc.id || ok != tc.ok {
			t.Errorf("%s: %d, %v, want %d, %v", tc.name, id, ok, tc.id, tc.ok)
		}
	}
}

func TestVersionFromFeatures(t *testing.T) {
	for level, want := range map[int16]string{6: "", 7: "3.3", 25: "4.0", 27: "4.1", 29: "4.2", 30: "4.3", 33: "4.4", 34: "", 99: ""} {
		got := versionFromFeatures([]kmsg.ApiVersionsResponseSupportedFeature{
			{Name: "group.version", MaxVersion: 1}, {Name: "metadata.version", MinVersion: 7, MaxVersion: level},
		})
		if got != want {
			t.Errorf("level %d: %q, want %q", level, got, want)
		}
	}
}

func TestCollectUnreachable(t *testing.T) {
	c, err := New("127.0.0.1:1", "", "", nil, time.Second, logger.NewKlog("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got := samples(t, c.Collect)
	if v, ok := got["kafka_up"]; !ok || v != 0 || len(got) != 2 {
		t.Errorf("want only kafka_up 0 and an error, got %v", got)
	}
}

// A broker whose certificate another CA signed must not get the credentials.
func TestCollectUntrustedCertificate(t *testing.T) {
	broker := httptest.NewTLSServer(nil)
	defer broker.Close()
	cfg, err := common.DatabaseTLSConfig(common.TLSCredentials{CA: otherCA(t)}, false)
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(broker.Listener.Addr().String(), "coroot", "s3cret", cfg, 5*time.Second, logger.NewKlog("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got := samples(t, c.Collect)
	if got["kafka_up"] != 0 || len(got) != 2 {
		t.Errorf("want kafka_up 0 and an error, got %v", got)
	}
	for k := range got {
		if k != "kafka_up" && !strings.Contains(k, "unknown authority") {
			t.Errorf("want a certificate error, got %q", k)
		}
	}
}

func otherCA(t *testing.T) string {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}
