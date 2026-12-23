package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// requestor sends requests to one given broker. The client on its own would
// pick any broker of the cluster, which would hide that the target is down.
type requestor struct {
	broker *kgo.Broker
}

func (r requestor) Request(ctx context.Context, req kmsg.Request) (kmsg.Response, error) {
	return r.broker.RetriableRequest(ctx, req)
}

// target is the scraped broker, reached at the pod's address rather than at
// the one it advertises.
func (c *Collector) target() requestor {
	return requestor{c.client.SeedBrokers()[0]}
}

func (c *Collector) metadata(ctx context.Context) (*kmsg.MetadataResponse, error) {
	resp, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, c.target()) // no topics given: all of them
	if err != nil {
		return nil, err
	}
	return resp, kerr.ErrorForCode(resp.ErrorCode)
}

func brokerVersion(ctx context.Context, b requestor) (string, error) {
	req := kmsg.NewPtrApiVersionsRequest()
	// Kafka rejects the request when these are empty.
	req.ClientSoftwareName = clientID
	req.ClientSoftwareVersion = "unknown"
	resp, err := req.RequestWith(ctx, b)
	if err != nil {
		return "", err
	}
	return versionFromFeatures(resp.SupportedFeatures), kerr.ErrorForCode(resp.ErrorCode)
}

func quorumLeader(ctx context.Context, b requestor) (int32, error) {
	p := kmsg.NewDescribeQuorumRequestTopicPartition()
	t := kmsg.NewDescribeQuorumRequestTopic()
	t.Topic = "__cluster_metadata"
	t.Partitions = append(t.Partitions, p)
	req := kmsg.NewPtrDescribeQuorumRequest()
	req.Topics = append(req.Topics, t)
	resp, err := req.RequestWith(ctx, b)
	if err != nil {
		return unknownBroker, err
	}
	if err = kerr.ErrorForCode(resp.ErrorCode); err != nil {
		return unknownBroker, err
	}
	if len(resp.Topics) == 0 || len(resp.Topics[0].Partitions) == 0 {
		return unknownBroker, errors.New("empty response")
	}
	leader := resp.Topics[0].Partitions[0]
	if err = kerr.ErrorForCode(leader.ErrorCode); err != nil {
		return unknownBroker, err
	}
	return leader.LeaderID, nil
}

// describeLogDirs returns the directories that could be read, along with the
// error of one that could not (a failed disk).
func describeLogDirs(ctx context.Context, b requestor) ([]kmsg.DescribeLogDirsResponseDir, error) {
	resp, err := kmsg.NewPtrDescribeLogDirsRequest().RequestWith(ctx, b) // no topics given: all of them
	if err != nil {
		return nil, err
	}
	err = kerr.ErrorForCode(resp.ErrorCode)
	dirs := resp.Dirs[:0]
	for _, d := range resp.Dirs {
		if dirErr := kerr.ErrorForCode(d.ErrorCode); dirErr != nil {
			err = dirErr
			continue
		}
		dirs = append(dirs, d)
	}
	return dirs, err
}

// listEndOffsets returns the latest offsets of partitions that b leads.
func listEndOffsets(ctx context.Context, b requestor, partitions []partition) (map[partition]int64, error) {
	if len(partitions) == 0 {
		return nil, nil
	}
	resp, err := listOffsetsRequest(partitions).RequestWith(ctx, b)
	if err != nil {
		return nil, err
	}
	return endOffsets(resp)
}

// coordinatedGroups returns the consumer groups b coordinates: a broker lists
// only those, so no group is reported by two brokers. A failure to read one
// of the groups leaves the others intact.
func coordinatedGroups(ctx context.Context, b requestor) (groupSet, error) {
	list, err := kmsg.NewPtrListGroupsRequest().RequestWith(ctx, b)
	if err != nil {
		return nil, err
	}
	groups := consumerGroups(list.Groups)
	firstErr := unexpected(list.ErrorCode)
	check := func(err error) {
		if firstErr == nil {
			firstErr = err
		}
	}

	for _, groupType := range []string{groupTypeClassic, groupTypeConsumer, groupTypeStreams} {
		names := groups.names(groupType)
		if len(names) == 0 {
			continue
		}
		descriptions, err := describeGroups(ctx, b, groupType, names)
		check(err)
		for _, d := range descriptions {
			check(groups.describe(d))
		}
	}

	if len(groups) == 0 {
		return groups, firstErr
	}
	req := kmsg.NewPtrOffsetFetchRequest()
	for name := range groups {
		g := kmsg.NewOffsetFetchRequestGroup()
		g.Group = name // no topics given: all the group has committed offsets for
		req.Groups = append(req.Groups, g)
	}
	resp, err := req.RequestWith(ctx, b)
	if err != nil {
		check(err)
		return groups, firstErr
	}
	for _, g := range resp.Groups {
		check(groups.commit(g))
	}
	return groups, firstErr
}

// describeGroups describes groups of one type: each has a request of its own.
func describeGroups(ctx context.Context, b requestor, groupType string, names []string) ([]groupDescription, error) {
	var res []groupDescription
	switch groupType {
	case groupTypeConsumer:
		req := kmsg.NewPtrConsumerGroupDescribeRequest()
		req.Groups = names
		resp, err := req.RequestWith(ctx, b)
		if err != nil {
			return nil, err
		}
		for _, g := range resp.Groups {
			res = append(res, groupDescription{name: g.Group, errorCode: g.ErrorCode, state: g.State, members: len(g.Members)})
		}
	case groupTypeStreams:
		req := kmsg.NewPtrStreamsGroupDescribeRequest()
		req.Groups = names
		resp, err := req.RequestWith(ctx, b)
		if err != nil {
			return nil, err
		}
		for _, g := range resp.Groups {
			res = append(res, groupDescription{name: g.Group, errorCode: g.ErrorCode, state: g.State, members: len(g.Members)})
		}
	default:
		req := kmsg.NewPtrDescribeGroupsRequest()
		req.Groups = names
		resp, err := req.RequestWith(ctx, b)
		if err != nil {
			return nil, err
		}
		for _, g := range resp.Groups {
			res = append(res, groupDescription{name: g.Group, errorCode: g.ErrorCode, state: g.State, members: len(g.Members)})
		}
	}
	return res, nil
}
