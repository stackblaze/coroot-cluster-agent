package kafka

import (
	"net/netip"
	"slices"
	"strconv"

	"github.com/coroot/coroot-cluster-agent/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// unknownBroker is Kafka's id for "no broker", e.g. the leader of an offline
// partition.
const unknownBroker = -1

// internalTopics are Kafka's own: their partitions matter for the cluster's
// health, but what is written there is not messages of its users.
var internalTopics = map[string]bool{"__consumer_offsets": true, "__transaction_state": true}

// The metadata.version feature level each Kafka release starts with
// (org.apache.kafka.server.common.MetadataVersion).
var metadataVersions = []struct {
	level   int16
	version string
}{
	{7, "3.3"}, {8, "3.4"}, {9, "3.5"}, {12, "3.6"}, {15, "3.7"}, {20, "3.8"}, {21, "3.9"},
	{22, "4.0"}, {26, "4.1"}, {28, "4.2"}, {30, "4.3"}, {31, "4.4"}, {34, ""},
}

type partition struct {
	topic string
	id    int32
}

// snapshot is what one scrape has read from the broker. A part that could
// not be read stays empty and is not reported.
type snapshot struct {
	brokerID     int32
	meta         *kmsg.MetadataResponse
	leaders      map[partition]int32
	version      string
	controllerID int32
	endOffsets   map[partition]int64
	logDirs      []kmsg.DescribeLogDirsResponseDir
	groups       groupSet
}

func newSnapshot(meta *kmsg.MetadataResponse, brokerID int32) *snapshot {
	s := &snapshot{
		brokerID:     brokerID,
		meta:         meta,
		leaders:      map[partition]int32{},
		controllerID: unknownBroker,
		endOffsets:   map[partition]int64{},
	}
	for _, t := range meta.Topics {
		if t.Topic == nil {
			continue
		}
		for _, p := range t.Partitions {
			s.leaders[partition{*t.Topic, p.Partition}] = p.Leader
		}
	}
	return s
}

// matchBroker finds the broker that has one of the target's addresses. The
// port only decides between brokers that share the address: the target can be
// another listener than the advertised one.
func matchBroker(own []netip.Addr, port int32, brokers []kmsg.MetadataResponseBroker, addrs map[int32][]netip.Addr) (int32, bool) {
	var matched []int32
	for _, b := range brokers {
		if !slices.ContainsFunc(addrs[b.NodeID], func(a netip.Addr) bool {
			return slices.ContainsFunc(own, func(o netip.Addr) bool { return o.Unmap() == a.Unmap() })
		}) {
			continue
		}
		if b.Port == port {
			return b.NodeID, true
		}
		matched = append(matched, b.NodeID)
	}
	if len(matched) != 1 {
		return unknownBroker, false
	}
	return matched[0], true
}

// versionFromFeatures derives the broker's version from the newest metadata
// version it supports: the protocol does not have the version itself.
func versionFromFeatures(features []kmsg.ApiVersionsResponseSupportedFeature) string {
	version := ""
	for _, f := range features {
		if f.Name != "metadata.version" {
			continue
		}
		for _, v := range metadataVersions {
			if f.MaxVersion >= v.level {
				version = v.version
			}
		}
	}
	return version
}

// unexpected is the error of a response, unless it is one that passes by
// itself: the leader or the coordinator has just moved or is still loading.
func unexpected(code int16) error {
	if err := kerr.ErrorForCode(code); err != nil && !kerr.IsRetriable(err) {
		return err
	}
	return nil
}

// ledPartitions is the partitions this broker leads.
func (s *snapshot) ledPartitions() []partition {
	var res []partition
	for p, leader := range s.leaders {
		if leader == s.brokerID {
			res = append(res, p)
		}
	}
	return res
}

// remotePartitions is the partitions led by other brokers that the groups
// have committed offsets for, by leader.
func (s *snapshot) remotePartitions() map[int32][]partition {
	res := map[int32][]partition{}
	seen := map[partition]bool{}
	for _, g := range s.groups {
		for p := range g.committed {
			leader, ok := s.leaders[p]
			if !ok || leader == unknownBroker || leader == s.brokerID || seen[p] {
				continue
			}
			seen[p] = true
			res[leader] = append(res[leader], p)
		}
	}
	return res
}

func listOffsetsRequest(partitions []partition) *kmsg.ListOffsetsRequest {
	byTopic := map[string][]kmsg.ListOffsetsRequestTopicPartition{}
	for _, p := range partitions {
		rp := kmsg.NewListOffsetsRequestTopicPartition()
		rp.Partition = p.id
		rp.Timestamp = -1 // the latest offset
		byTopic[p.topic] = append(byTopic[p.topic], rp)
	}
	req := kmsg.NewPtrListOffsetsRequest()
	for topic, ps := range byTopic {
		t := kmsg.NewListOffsetsRequestTopic()
		t.Topic, t.Partitions = topic, ps
		req.Topics = append(req.Topics, t)
	}
	return req
}

func endOffsets(resp *kmsg.ListOffsetsResponse) (map[partition]int64, error) {
	res := map[partition]int64{}
	var firstErr error
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if p.ErrorCode == 0 {
				res[partition{t.Topic, p.Partition}] = p.Offset
			} else if firstErr == nil {
				firstErr = unexpected(p.ErrorCode)
			}
		}
	}
	return res, firstErr
}

type topicStats struct {
	name            string
	led             int
	underReplicated int
	singleReplica   int
	offline         int
	messages        int64
	messagesKnown   bool
	logSize         int64
	hasLog          bool
}

// topics returns the topics this broker has something to report about, at
// most maxTopics of them, the largest on its disk first.
func (s *snapshot) topics() []*topicStats {
	logSizes := map[string]int64{}
	for _, d := range s.logDirs {
		for _, t := range d.Topics {
			for _, p := range t.Partitions {
				logSizes[t.Topic] += p.Size
			}
		}
	}
	// Partitions without a leader belong to no broker, so one of them has to
	// report them for all.
	reportsOffline := !slices.ContainsFunc(s.meta.Brokers, func(b kmsg.MetadataResponseBroker) bool {
		return b.NodeID < s.brokerID
	})

	var res []*topicStats
	for _, t := range s.meta.Topics {
		if t.Topic == nil {
			continue
		}
		ts := &topicStats{name: *t.Topic, messagesKnown: !internalTopics[*t.Topic]}
		ts.logSize, ts.hasLog = logSizes[ts.name]
		for _, p := range t.Partitions {
			if p.Leader == unknownBroker && reportsOffline {
				ts.offline++
			}
			if p.Leader != s.brokerID {
				continue
			}
			ts.led++
			if len(p.ISR) < len(p.Replicas) {
				ts.underReplicated++
			}
			if len(p.Replicas) == 1 {
				ts.singleReplica++
			}
			// A sum without one of its partitions would look like a counter
			// that was reset and show as a burst of messages.
			end, ok := s.endOffsets[partition{ts.name, p.Partition}]
			ts.messagesKnown = ts.messagesKnown && ok
			ts.messages += end
		}
		if ts.led > 0 || ts.offline > 0 || ts.hasLog {
			res = append(res, ts)
		}
	}
	return common.TopN(res, maxTopics, func(a, b *topicStats) bool {
		if a.logSize != b.logSize {
			return a.logSize > b.logSize
		}
		return a.name < b.name
	})
}

func (s *snapshot) emit(ch chan<- prometheus.Metric) {
	clusterID := ""
	if s.meta.ClusterID != nil {
		clusterID = *s.meta.ClusterID
	}
	ch <- common.Gauge(dInfo, 1, clusterID, strconv.Itoa(int(s.brokerID)), s.version)
	ch <- common.Gauge(dClusterBrokers, float64(len(s.meta.Brokers)))
	if s.controllerID != unknownBroker {
		active := 0.
		if s.controllerID == s.brokerID {
			active = 1
		}
		ch <- common.Gauge(dController, active)
	}

	for _, t := range s.topics() {
		if t.led > 0 {
			ch <- common.Gauge(dTopicPartitions, float64(t.led), t.name)
			ch <- common.Gauge(dTopicUnderReplicated, float64(t.underReplicated), t.name)
			ch <- common.Gauge(dTopicSingleReplica, float64(t.singleReplica), t.name)
			if t.messagesKnown {
				ch <- common.Counter(dTopicMessages, float64(t.messages), t.name)
			}
		}
		if t.offline > 0 {
			ch <- common.Gauge(dTopicOffline, float64(t.offline), t.name)
		}
		if t.hasLog {
			ch <- common.Gauge(dTopicLogSize, float64(t.logSize), t.name)
		}
	}

	var total, usable int64
	for _, d := range s.logDirs {
		if d.TotalBytes > 0 { // -1: not reported by the broker
			total += d.TotalBytes
			usable += d.UsableBytes
		}
	}
	if total > 0 {
		ch <- common.Gauge(dLogDirTotal, float64(total))
		ch <- common.Gauge(dLogDirUsable, float64(usable))
	}

	for name, g := range s.groups {
		if g.state != "" {
			ch <- common.Gauge(dGroupMembers, float64(g.members), name, g.state)
		}
	}
	for k, lag := range s.groups.lag(s.leaders, s.endOffsets) {
		ch <- common.Gauge(dGroupLag, float64(lag), k.group, k.topic)
	}
}
