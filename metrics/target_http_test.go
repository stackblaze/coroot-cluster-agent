package metrics

import (
	"testing"
	"time"

	"github.com/coroot/coroot-cluster-agent/common"
	"github.com/coroot/coroot-cluster-agent/k8s"
	"github.com/prometheus/client_golang/prometheus"
)

func TestTargetFromPodHTTPDatabases(t *testing.T) {
	pod := func(annotations map[string]string) *k8s.Pod {
		p := &k8s.Pod{IP: "10.0.0.5", Annotations: annotations}
		p.Id.Namespace = "ns"
		p.Id.Name = "db-0"
		return p
	}

	os := TargetFromPod(pod(map[string]string{
		"coroot.com/opensearch-scrape":                                 "true",
		"coroot.com/opensearch-scrape-credentials-secret-name":         "os-coroot",
		"coroot.com/opensearch-scrape-credentials-secret-username-key": "username",
		"coroot.com/opensearch-scrape-credentials-secret-password-key": "password",
		"coroot.com/opensearch-scrape-param-tls":                       "skip-verify",
	}))
	if os == nil || os.Type != TargetTypeOpensearch || os.Addr != "10.0.0.5:9200" {
		t.Fatalf("opensearch target: %+v", os)
	}
	if s := os.CredentialsSecret; s.Namespace != "ns" || s.Name != "os-coroot" || s.UsernameKey != "username" || s.PasswordKey != "password" {
		t.Errorf("opensearch credentials secret: %+v", s)
	}
	if url, client, err := os.httpEndpoint(common.TLSCredentials{}, time.Second); err != nil || url != "https://10.0.0.5:9200" || client == nil {
		t.Errorf("opensearch endpoint: %q, %v", url, err)
	}

	ch := TargetFromPod(pod(map[string]string{
		"coroot.com/clickhouse-scrape":      "true",
		"coroot.com/clickhouse-scrape-port": "8124",
	}))
	if ch == nil || ch.Type != TargetTypeClickhouse || ch.Addr != "10.0.0.5:8124" {
		t.Fatalf("clickhouse target: %+v", ch)
	}
	if url, _, err := ch.httpEndpoint(common.TLSCredentials{}, time.Second); err != nil || url != "http://10.0.0.5:8124" {
		t.Errorf("clickhouse endpoint: %q, %v", url, err)
	}

	if got := TargetFromPod(pod(map[string]string{"coroot.com/clickhouse-scrape": "false"})); got != nil {
		t.Errorf("not annotated for scraping, got %+v", got)
	}
}

func TestTargetFromPodMessageBrokers(t *testing.T) {
	for _, tc := range []struct {
		typ         TargetType
		annotations map[string]string
		addr        string // empty: not a target
	}{
		{TargetTypeKafka, map[string]string{"coroot.com/kafka-scrape": "true"}, "10.0.0.5:9092"},
		{TargetTypeKafka, map[string]string{"coroot.com/kafka-scrape": "true", "coroot.com/kafka-scrape-port": "9094"}, "10.0.0.5:9094"},
		{TargetTypeKafka, map[string]string{"coroot.com/kafka-scrape": "false"}, ""},
		{TargetTypeRabbitmq, map[string]string{"coroot.com/rabbitmq-scrape": "true"}, "10.0.0.5:15692"},
		{TargetTypeRabbitmq, map[string]string{"coroot.com/rabbitmq-scrape": "true", "coroot.com/rabbitmq-scrape-port": "15693"}, "10.0.0.5:15693"},
		{TargetTypeRabbitmq, map[string]string{"coroot.com/rabbitmq-scrape-port": "15692"}, ""},
	} {
		target := TargetFromPod(&k8s.Pod{IP: "10.0.0.5", Annotations: tc.annotations})
		if tc.addr == "" {
			if target != nil {
				t.Errorf("%v: not annotated for scraping, got %+v", tc.annotations, target)
			}
			continue
		}
		if target == nil || target.Type != tc.typ || target.Addr != tc.addr || !target.DiscoveredFromPodAnnotations {
			t.Errorf("%v: %+v", tc.annotations, target)
			continue
		}
		reg := prometheus.NewRegistry()
		if err := target.StartExporter(reg, Credentials{}, common.TLSCredentials{}, time.Second, time.Second, nil, 0, false, false, nil); err != nil {
			t.Errorf("%v: %v", tc.annotations, err)
		}
		target.StopExporter(reg)
	}
}
