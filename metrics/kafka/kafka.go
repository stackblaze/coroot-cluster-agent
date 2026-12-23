// Package kafka collects Apache Kafka statistics over the Kafka protocol
// (SCRAM-SHA-512 and TLS when configured). Each target is one broker and reports what
// that broker is responsible for: the partitions it leads, the logs on its
// disk, the consumer groups it coordinates. Summed over the brokers these
// give the cluster's figures.
package kafka

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/coroot/coroot-cluster-agent/common"
	"github.com/coroot/logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

var (
	dUp          = common.Desc("kafka_up", "")
	dScrapeError = common.Desc("kafka_scrape_error", "", "error")
	dInfo        = common.Desc("kafka_info", "", "cluster_id", "broker_id", "version")

	dClusterBrokers = common.Desc("kafka_cluster_brokers", "Number of brokers in the cluster's metadata")
	dController     = common.Desc("kafka_controller", "1 if this broker is the active KRaft controller")

	dTopicPartitions      = common.Desc("kafka_topic_partitions", "Number of the topic's partitions this broker leads", "topic")
	dTopicUnderReplicated = common.Desc("kafka_topic_under_replicated_partitions", "Partitions led by this broker with fewer in-sync replicas than replicas", "topic")
	dTopicSingleReplica   = common.Desc("kafka_topic_single_replica_partitions", "Partitions led by this broker that have only one replica", "topic")
	dTopicOffline         = common.Desc("kafka_topic_offline_partitions", "Partitions of the topic without a leader (reported by the broker with the lowest id)", "topic")
	dTopicMessages        = common.Desc("kafka_topic_messages_total", "Sum of the latest offsets of the partitions this broker leads", "topic")
	dTopicLogSize         = common.Desc("kafka_topic_log_size_bytes", "Size of the topic's logs on this broker's disk", "topic")

	dLogDirTotal  = common.Desc("kafka_log_dir_total_bytes", "Size of the log directories' volumes")
	dLogDirUsable = common.Desc("kafka_log_dir_usable_bytes", "Space available to Kafka on the log directories' volumes")

	dGroupLag     = common.Desc("kafka_consumer_group_lag", "Messages the group has not consumed yet (reported by the group's coordinator)", "group", "topic")
	dGroupMembers = common.Desc("kafka_consumer_group_members", "Number of members of the group (reported by the group's coordinator)", "group", "state")
)

const (
	maxTopics = 200
	maxGroups = 200

	clientID = "coroot-cluster-agent"
)

type Collector struct {
	host    string
	port    int32
	client  *kgo.Client
	lookup  func(ctx context.Context, host string) ([]netip.Addr, error)
	timeout time.Duration
	logger  logger.Logger
}

// New returns a collector for the broker listening on addr (host:port). It
// does not connect: the client does that on the first scrape and keeps its
// connections until Close. An empty username means no authentication, a nil
// tlsConfig means plaintext.
func New(addr, username, password string, tlsConfig *tls.Config, timeout time.Duration, logger logger.Logger) (*Collector, error) {
	host, port, err := common.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	versions := kversion.Stable()
	// From v10 on the response names topics by id instead of by name.
	versions.SetMaxKeyVersion(int16(kmsg.OffsetFetch), 9)
	opts := []kgo.Opt{
		kgo.SeedBrokers(addr),
		kgo.ClientID(clientID),
		kgo.MaxVersions(versions),
		kgo.DialTimeout(timeout),
		// One retry gets over a connection the broker closed in the meantime.
		kgo.RequestRetries(1),
		kgo.DisableClientMetrics(),
	}
	if tlsConfig != nil {
		opts = append(opts, kgo.DialTLSConfig(tlsConfig))
	}
	if username != "" {
		opts = append(opts, kgo.SASL(scram.Auth{User: username, Pass: password}.AsSha512Mechanism()))
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &Collector{
		host:   host,
		port:   int32(port),
		client: client,
		lookup: func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		},
		timeout: timeout,
		logger:  logger,
	}, nil
}

func (c *Collector) Close() error {
	c.client.Close()
	return nil
}

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- dUp
}

func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()

	meta, brokerID, err := c.identify(ctx)
	if err != nil {
		// Nothing else can work if the broker does not answer or is not
		// known to be the one the target points at.
		c.logger.Warning(err)
		ch <- common.Gauge(dUp, 0)
		ch <- common.Gauge(dScrapeError, 1, err.Error())
		return
	}
	ch <- common.Gauge(dUp, 1)

	s, errs := c.snapshot(ctx, meta, brokerID)
	s.emit(ch)

	// The same error can come from several requests; a repeated series would
	// fail the whole exposition.
	reported := map[string]bool{}
	for _, err := range errs {
		c.logger.Warning(err)
		if msg := err.Error(); !reported[msg] {
			reported[msg] = true
			ch <- common.Gauge(dScrapeError, 1, msg)
		}
	}
}

// identify asks the target for the cluster's metadata and finds out which of
// the brokers in it the target is. The metadata has the names the brokers
// advertise, while the target is an IP address, so the names are resolved.
func (c *Collector) identify(ctx context.Context) (*kmsg.MetadataResponse, int32, error) {
	meta, err := c.metadata(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("metadata: %w", err)
	}
	own, err := c.lookup(ctx, c.host)
	if err != nil {
		return nil, 0, err
	}
	addrs := make(map[int32][]netip.Addr, len(meta.Brokers))
	var lookupErr error
	for _, b := range meta.Brokers {
		if addrs[b.NodeID], err = c.lookup(ctx, b.Host); err != nil {
			lookupErr = err
		}
	}
	id, ok := matchBroker(own, c.port, meta.Brokers, addrs)
	if !ok {
		err = fmt.Errorf("none of the %d brokers in the cluster's metadata has the address %s", len(meta.Brokers), c.host)
		if lookupErr != nil {
			err = fmt.Errorf("%w: %w", err, lookupErr)
		}
		return nil, 0, err
	}
	return meta, id, nil
}

// snapshot reads everything else. The requests run side by side, so that a
// slow one (a peer that is going down) does not use up the time of the others.
func (c *Collector) snapshot(ctx context.Context, meta *kmsg.MetadataResponse, brokerID int32) (*snapshot, []error) {
	s := newSnapshot(meta, brokerID)
	var (
		wg     sync.WaitGroup
		lock   sync.Mutex // guards errs and s.endOffsets
		errs   []error
		target = c.target()
	)
	run := func(what string, f func() error) {
		wg.Go(func() {
			if err := f(); err != nil {
				lock.Lock()
				defer lock.Unlock()
				errs = append(errs, fmt.Errorf("%s: %w", what, err))
			}
		})
	}
	endOffsets := func(b requestor, partitions []partition) error {
		offsets, err := listEndOffsets(ctx, b, partitions)
		lock.Lock()
		defer lock.Unlock()
		for p, o := range offsets {
			s.endOffsets[p] = o
		}
		return err
	}

	run("api versions", func() (err error) {
		s.version, err = brokerVersion(ctx, target)
		return err
	})
	run("describe quorum", func() (err error) {
		// The broker forwards this one to the controllers, and without a
		// majority of them it does not answer for a long time. A broker works
		// off the requests of one connection in turn, so the others would
		// have to wait: the advertised address gets a connection of its own.
		ctx, cancel := context.WithTimeout(ctx, c.timeout/3)
		defer cancel()
		s.controllerID, err = quorumLeader(ctx, requestor{c.client.Broker(int(brokerID))})
		return err
	})
	run("describe log dirs", func() (err error) {
		s.logDirs, err = describeLogDirs(ctx, target)
		return err
	})
	run("list offsets", func() error {
		return endOffsets(target, s.ledPartitions())
	})
	run("consumer groups", func() (err error) {
		s.groups, err = coordinatedGroups(ctx, target)
		// The groups' partitions can be led by any broker.
		for leader, partitions := range s.remotePartitions() {
			run("list offsets", func() error {
				return endOffsets(requestor{c.client.Broker(int(leader))}, partitions)
			})
		}
		return err
	})
	wg.Wait()
	return s, errs
}
