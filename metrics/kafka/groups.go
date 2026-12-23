package kafka

import (
	"cmp"
	"slices"
	"strings"

	"github.com/coroot/coroot-cluster-agent/common"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	groupTypeClassic  = "classic"
	groupTypeConsumer = "consumer" // the rebalance protocol of Kafka 4 (KIP-848)
	groupTypeStreams  = "streams"
)

type group struct {
	groupType string
	state     string // empty until the group is described
	members   int
	committed map[partition]int64
}

// groupSet is the groups one broker coordinates, by name.
type groupSet map[string]*group

type groupDescription struct {
	name      string
	errorCode int16
	state     string
	members   int
}

// consumerGroups picks the first maxGroups consumer groups by name. Share
// groups have no committed offsets, and other users of the group protocol
// (Kafka Connect workers, schema registries) do not consume topics with it.
func consumerGroups(listed []kmsg.ListGroupsResponseGroup) groupSet {
	listed = slices.Clone(listed)
	slices.SortFunc(listed, func(a, b kmsg.ListGroupsResponseGroup) int { return cmp.Compare(a.Group, b.Group) })
	groups := groupSet{}
	for _, g := range listed {
		if len(groups) == maxGroups {
			break
		}
		groupType := cmp.Or(strings.ToLower(g.GroupType), groupTypeClassic)
		switch groupType {
		case groupTypeConsumer, groupTypeStreams:
		case groupTypeClassic:
			// No protocol: offsets were committed without joining the group.
			if g.ProtocolType != "" && g.ProtocolType != "consumer" {
				continue
			}
		default:
			continue
		}
		groups[g.Group] = &group{groupType: groupType}
	}
	return groups
}

func (gs groupSet) names(groupType string) []string {
	var res []string
	for name, g := range gs {
		if g.groupType == groupType {
			res = append(res, name)
		}
	}
	return res
}

// drop removes a group that was deleted or moved to another coordinator
// after it was listed; in the latter case that broker reports it.
func (gs groupSet) drop(name string, errorCode int16) bool {
	switch kerr.ErrorForCode(errorCode) {
	case kerr.NotCoordinator, kerr.GroupIDNotFound:
		delete(gs, name)
		return true
	}
	return false
}

func (gs groupSet) describe(d groupDescription) error {
	g := gs[d.name]
	if g == nil || gs.drop(d.name, d.errorCode) {
		return nil
	}
	if d.errorCode != 0 {
		return unexpected(d.errorCode)
	}
	if d.state == "Dead" { // how older brokers say that there is no such group
		delete(gs, d.name)
		return nil
	}
	g.state, g.members = d.state, d.members
	return nil
}

func (gs groupSet) commit(resp kmsg.OffsetFetchResponseGroup) error {
	g := gs[resp.Group]
	if g == nil || gs.drop(resp.Group, resp.ErrorCode) {
		return nil
	}
	if resp.ErrorCode != 0 {
		return unexpected(resp.ErrorCode)
	}
	g.committed = map[partition]int64{}
	var err error
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			switch {
			case p.ErrorCode != 0:
				err = cmp.Or(err, unexpected(p.ErrorCode))
			case p.Offset >= 0: // -1: nothing committed
				g.committed[partition{t.Topic, p.Partition}] = p.Offset
			}
		}
	}
	return err
}

type groupTopic struct {
	group, topic string
}

// lag is what the groups have not consumed yet, by topic. It is left out for
// a topic with a partition whose end offset is unknown (it has no leader, or
// the leader did not answer): the sum of the others would look as if the
// group had caught up.
func (gs groupSet) lag(leaders map[partition]int32, endOffsets map[partition]int64) map[groupTopic]int64 {
	res := map[groupTopic]int64{}
	incomplete := map[groupTopic]bool{}
	for name, g := range gs {
		for p, committed := range g.committed {
			if _, ok := leaders[p]; !ok { // the topic was deleted
				continue
			}
			k := groupTopic{name, p.topic}
			end, ok := endOffsets[p]
			if !ok {
				incomplete[k] = true
				continue
			}
			// The end offset can be the older of the two readings, and a
			// recreated topic starts below what was committed.
			res[k] += max(end-committed, 0)
		}
	}
	totals := map[string]int64{}
	for k, lag := range res {
		if incomplete[k] {
			delete(res, k)
			continue
		}
		totals[k.topic] += lag
	}
	if len(totals) <= maxTopics {
		return res
	}

	topics := make([]string, 0, len(totals))
	for t := range totals {
		topics = append(topics, t)
	}
	topics = common.TopN(topics, maxTopics, func(a, b string) bool {
		if totals[a] != totals[b] {
			return totals[a] > totals[b]
		}
		return a < b
	})
	keep := make(map[string]bool, len(topics))
	for _, t := range topics {
		keep[t] = true
	}
	for k := range res {
		if !keep[k.topic] {
			delete(res, k)
		}
	}
	return res
}
