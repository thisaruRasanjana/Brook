// Package metrics provides Prometheus instrumentation and performance counters for Brook.
package metrics

import (
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// GroupLagSample captures the lag for one (group, topic, partition) tuple at scrape time.
type GroupLagSample struct {
	Group     string
	Topic     string
	Partition int32
	Lag       int64
}

// StatsSnapshot holds point-in-time cluster, storage, and group lag state read on each scrape.
type StatsSnapshot struct {
	PartitionsLed             int
	SegmentsTotal             int
	ISRSizeMin                int
	UnderReplicatedPartitions int
	RaftTerm                  int64
	RaftRole                  int
	GroupLags                 []GroupLagSample
}

// Metrics holds Brook's isolated Prometheus registry and metric instruments.
type Metrics struct {
	reg *prometheus.Registry

	messagesIn  *prometheus.CounterVec
	bytesIn     *prometheus.CounterVec
	messagesOut *prometheus.CounterVec
	bytesOut    *prometheus.CounterVec

	requestsTotal   *prometheus.CounterVec
	requestDuration *prometheus.HistogramVec
	fsyncDuration   prometheus.Histogram

	mu      sync.RWMutex
	statsFn func() StatsSnapshot
}

var latencyBuckets = []float64{
	0.0001, 0.00025, 0.0005,
	0.001, 0.0025, 0.005,
	0.01, 0.025, 0.05,
	0.1, 0.25, 0.5,
	1.0, 2.5,
}

// New creates an isolated Prometheus Metrics registry with Go runtime and process collectors.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		reg: reg,
		messagesIn: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "brook_messages_in_total",
			Help: "Total number of records appended per topic.",
		}, []string{"topic"}),
		bytesIn: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "brook_bytes_in_total",
			Help: "Total batch bytes appended per topic.",
		}, []string{"topic"}),
		messagesOut: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "brook_messages_out_total",
			Help: "Total number of records fetched per topic.",
		}, []string{"topic"}),
		bytesOut: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "brook_bytes_out_total",
			Help: "Total batch bytes fetched per topic.",
		}, []string{"topic"}),
		requestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "brook_requests_total",
			Help: "Total RPC requests handled by API key and status.",
		}, []string{"api", "status"}),
		requestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "brook_request_duration_seconds",
			Help:    "RPC request latency distribution in seconds.",
			Buckets: latencyBuckets,
		}, []string{"api"}),
		fsyncDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "brook_log_fsync_duration_seconds",
			Help:    "Partition log fsync latency distribution in seconds.",
			Buckets: latencyBuckets,
		}),
	}

	reg.MustRegister(
		m.messagesIn,
		m.bytesIn,
		m.messagesOut,
		m.bytesOut,
		m.requestsTotal,
		m.requestDuration,
		m.fsyncDuration,
		newStatsCollector(m),
	)

	return m
}

// SetStatsProvider registers a scrape-time callback returning storage, partition, and lag state.
func (m *Metrics) SetStatsProvider(fn func() StatsSnapshot) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.statsFn = fn
	m.mu.Unlock()
}

// RecordProduce increments inbound record and byte counters for topic.
func (m *Metrics) RecordProduce(topic string, msgs, bytes int64) {
	if m == nil {
		return
	}
	if msgs > 0 {
		m.messagesIn.WithLabelValues(topic).Add(float64(msgs))
	}
	if bytes > 0 {
		m.bytesIn.WithLabelValues(topic).Add(float64(bytes))
	}
}

// RecordFetch increments outbound record and byte counters for topic.
func (m *Metrics) RecordFetch(topic string, msgs, bytes int64) {
	if m == nil {
		return
	}
	if msgs > 0 {
		m.messagesOut.WithLabelValues(topic).Add(float64(msgs))
	}
	if bytes > 0 {
		m.bytesOut.WithLabelValues(topic).Add(float64(bytes))
	}
}

// ObserveRequest records an RPC completion status and duration.
func (m *Metrics) ObserveRequest(apiName, status string, d time.Duration) {
	if m == nil {
		return
	}
	m.requestsTotal.WithLabelValues(apiName, status).Inc()
	m.requestDuration.WithLabelValues(apiName).Observe(d.Seconds())
}

// ObserveFsync records a partition log fsync duration.
func (m *Metrics) ObserveFsync(d time.Duration) {
	if m == nil {
		return
	}
	m.fsyncDuration.Observe(d.Seconds())
}

// Handler returns the Prometheus HTTP handler backed by this registry.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

type statsCollector struct {
	m *Metrics

	partitionsLedDesc   *prometheus.Desc
	segmentsTotalDesc   *prometheus.Desc
	isrMinDesc          *prometheus.Desc
	underReplicatedDesc *prometheus.Desc
	raftTermDesc        *prometheus.Desc
	raftRoleDesc        *prometheus.Desc
	groupLagDesc        *prometheus.Desc
}

func newStatsCollector(m *Metrics) *statsCollector {
	return &statsCollector{
		m:                   m,
		partitionsLedDesc:   prometheus.NewDesc("brook_partitions_led", "Number of partitions led by this broker.", nil, nil),
		segmentsTotalDesc:   prometheus.NewDesc("brook_segments_total", "Total number of log segments open across partitions.", nil, nil),
		isrMinDesc:          prometheus.NewDesc("brook_isr_size_min", "Minimum in-sync replica count across partitions.", nil, nil),
		underReplicatedDesc: prometheus.NewDesc("brook_under_replicated_partitions", "Number of under-replicated partitions.", nil, nil),
		raftTermDesc:        prometheus.NewDesc("brook_raft_term", "Current controller Raft term.", nil, nil),
		raftRoleDesc:        prometheus.NewDesc("brook_raft_role", "Current controller Raft role (0=follower, 1=candidate, 2=leader).", nil, nil),
		groupLagDesc:        prometheus.NewDesc("brook_consumer_group_lag", "Consumer group lag in offsets per topic-partition.", []string{"group", "topic", "partition"}, nil),
	}
}

func (c *statsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.partitionsLedDesc
	ch <- c.segmentsTotalDesc
	ch <- c.isrMinDesc
	ch <- c.underReplicatedDesc
	ch <- c.raftTermDesc
	ch <- c.raftRoleDesc
	ch <- c.groupLagDesc
}

func (c *statsCollector) Collect(ch chan<- prometheus.Metric) {
	c.m.mu.RLock()
	fn := c.m.statsFn
	c.m.mu.RUnlock()

	var snap StatsSnapshot
	if fn != nil {
		snap = fn()
	}

	ch <- prometheus.MustNewConstMetric(c.partitionsLedDesc, prometheus.GaugeValue, float64(snap.PartitionsLed))
	ch <- prometheus.MustNewConstMetric(c.segmentsTotalDesc, prometheus.GaugeValue, float64(snap.SegmentsTotal))
	ch <- prometheus.MustNewConstMetric(c.isrMinDesc, prometheus.GaugeValue, float64(snap.ISRSizeMin))
	ch <- prometheus.MustNewConstMetric(c.underReplicatedDesc, prometheus.GaugeValue, float64(snap.UnderReplicatedPartitions))
	ch <- prometheus.MustNewConstMetric(c.raftTermDesc, prometheus.GaugeValue, float64(snap.RaftTerm))
	ch <- prometheus.MustNewConstMetric(c.raftRoleDesc, prometheus.GaugeValue, float64(snap.RaftRole))

	for _, gl := range snap.GroupLags {
		ch <- prometheus.MustNewConstMetric(
			c.groupLagDesc,
			prometheus.GaugeValue,
			float64(gl.Lag),
			gl.Group,
			gl.Topic,
			itoa32(gl.Partition),
		)
	}
}

func itoa32(v int32) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	var n uint32
	if neg {
		n = uint32(-v)
	} else {
		n = uint32(v)
	}
	var buf [12]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
