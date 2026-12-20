// Package client provides the public Go client library for Brook, including producer, consumer, and consumer group implementations.
package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/batch"
	"github.com/brook/internal/wire/native"
)

const (
	// OffsetEarliest requests the first available offset on a partition.
	OffsetEarliest int64 = api.OffsetEarliest
	// OffsetLatest requests the next offset to be written (LEO) on a partition.
	OffsetLatest int64 = api.OffsetLatest
)

// Header is a key-value metadata header attached to a record.
type Header struct {
	Key   string
	Value []byte
}

// Record represents a record to produce to Brook.
type Record struct {
	Key     []byte
	Value   []byte
	Headers []Header
}

// ConsumedRecord represents a decoded record returned from Fetch.
type ConsumedRecord struct {
	Offset    int64
	Timestamp int64
	Key       []byte
	Value     []byte
	Headers   []Header
}

// APIVersion describes a supported RPC version range on the broker.
type APIVersion struct {
	APIKey     int16
	MinVersion int16
	MaxVersion int16
}

// Metadata describes broker endpoints and topic/partition metadata.
type Metadata struct {
	Brokers []api.BrokerMetadata
	Topics  []api.TopicMetadata
}

// FetchResult holds the response of a single-partition Fetch call.
type FetchResult struct {
	HighWatermark  int64
	LogStartOffset int64
	NextOffset     int64
	Records        []ConsumedRecord
	RawBatches     [][]byte
}

// Option configures a Client.
type Option func(*options)

type options struct {
	clientID       string
	dialTimeout    time.Duration
	requestTimeout time.Duration
	maxFrameSize   int32
}

// WithClientID sets the client identifier sent in request headers.
func WithClientID(id string) Option {
	return func(o *options) { o.clientID = id }
}

// WithDialTimeout sets the TCP dial timeout.
func WithDialTimeout(d time.Duration) Option {
	return func(o *options) { o.dialTimeout = d }
}

// WithRequestTimeout sets the default per-RPC network timeout.
func WithRequestTimeout(d time.Duration) Option {
	return func(o *options) { o.requestTimeout = d }
}

// WithMaxFrameSize sets the maximum response frame size accepted by the client.
func WithMaxFrameSize(size int32) Option {
	return func(o *options) { o.maxFrameSize = size }
}

// Client is a thread-safe native-protocol Brook client over a single TCP connection.
type Client struct {
	conn         net.Conn
	clientID     string
	reqTimeout   time.Duration
	maxFrameSize int32

	mu     sync.Mutex
	corrID atomic.Int32
	closed bool
}

// Dial connects to a Brook broker at addr.
func Dial(ctx context.Context, addr string, opts ...Option) (*Client, error) {
	cfg := options{
		clientID:       "brook-go",
		dialTimeout:    5 * time.Second,
		requestTimeout: 10 * time.Second,
		maxFrameSize:   native.DefaultMaxFrameSize,
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	dialer := net.Dialer{Timeout: cfg.dialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}

	return &Client{
		conn:         conn,
		clientID:     cfg.clientID,
		reqTimeout:   cfg.requestTimeout,
		maxFrameSize: cfg.maxFrameSize,
	}, nil
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// Close closes the underlying TCP connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	return c.conn.Close()
}

// ApiVersions queries supported APIs and versions from the broker.
func (c *Client) ApiVersions(ctx context.Context) ([]APIVersion, error) {
	resp, err := c.do(ctx, 0, &api.ApiVersionsRequest{})
	if err != nil {
		return nil, err
	}
	r := resp.(*api.ApiVersionsResponse)
	if r.ErrorCode != api.ErrNone {
		return nil, r.ErrorCode
	}
	out := make([]APIVersion, len(r.APIs))
	for i, a := range r.APIs {
		out[i] = APIVersion{
			APIKey:     int16(a.APIKey),
			MinVersion: a.MinVersion,
			MaxVersion: a.MaxVersion,
		}
	}
	return out, nil
}

// CreateTopic creates a topic with the given partition count.
func (c *Client) CreateTopic(ctx context.Context, name string, partitions int32) error {
	resp, err := c.do(ctx, 0, &api.CreateTopicsRequest{
		Topics: []api.CreateTopicSpec{
			{Name: name, NumPartitions: partitions, ReplicationFactor: 1},
		},
	})
	if err != nil {
		return err
	}
	r := resp.(*api.CreateTopicsResponse)
	if len(r.Topics) == 0 {
		return errors.New("client: empty CreateTopics response")
	}
	res := r.Topics[0]
	if res.ErrorCode != api.ErrNone {
		if res.ErrorMessage != "" {
			return fmt.Errorf("%w: %s", res.ErrorCode, res.ErrorMessage)
		}
		return res.ErrorCode
	}
	return nil
}

// Metadata returns broker and topic metadata. Pass no topics to query all topics.
func (c *Client) Metadata(ctx context.Context, topics ...string) (*Metadata, error) {
	resp, err := c.do(ctx, 0, &api.MetadataRequest{Topics: topics})
	if err != nil {
		return nil, err
	}
	r := resp.(*api.MetadataResponse)
	return &Metadata{Brokers: r.Brokers, Topics: r.Topics}, nil
}

// ListOffsets resolves OffsetEarliest (-2) or OffsetLatest (-1) for a partition.
func (c *Client) ListOffsets(ctx context.Context, topic string, partition int32, timestamp int64) (int64, error) {
	resp, err := c.do(ctx, 0, &api.ListOffsetsRequest{
		Topics: []api.ListOffsetsTopic{
			{
				Topic:      topic,
				Partitions: []api.ListOffsetsPartition{{Partition: partition, Timestamp: timestamp}},
			},
		},
	})
	if err != nil {
		return -1, err
	}
	r := resp.(*api.ListOffsetsResponse)
	if len(r.Topics) == 0 || len(r.Topics[0].Partitions) == 0 {
		return -1, errors.New("client: empty ListOffsets response")
	}
	p := r.Topics[0].Partitions[0]
	if p.ErrorCode != api.ErrNone {
		return -1, p.ErrorCode
	}
	return p.Offset, nil
}

// Produce encodes records into a RecordBatch v2 and appends them to (topic, partition).
func (c *Client) Produce(ctx context.Context, topic string, partition int32, acks int16, records ...Record) (int64, error) {
	if len(records) == 0 {
		return -1, errors.New("client: cannot produce zero records")
	}
	now := time.Now().UnixMilli()
	bRecs := make([]batch.Record, len(records))
	for i, rec := range records {
		var hdrs []batch.Header
		if len(rec.Headers) > 0 {
			hdrs = make([]batch.Header, len(rec.Headers))
			for j, h := range rec.Headers {
				hdrs[j] = batch.Header{Key: h.Key, Value: h.Value}
			}
		}
		bRecs[i] = batch.Record{
			OffsetDelta:    int32(i),
			TimestampDelta: 0,
			Key:            rec.Key,
			Value:          rec.Value,
			Headers:        hdrs,
		}
	}

	raw, err := batch.Encode(&batch.Batch{
		LastOffsetDelta: int32(len(records) - 1),
		BaseTimestamp:   now,
		MaxTimestamp:    now,
		ProducerID:      -1,
		ProducerEpoch:   -1,
		BaseSequence:    -1,
		Records:         bRecs,
	})
	if err != nil {
		return -1, err
	}
	return c.ProduceRaw(ctx, topic, partition, acks, raw)
}

// ProduceRaw sends a pre-encoded RecordBatch v2 payload to (topic, partition).
func (c *Client) ProduceRaw(ctx context.Context, topic string, partition int32, acks int16, rawBatch []byte) (int64, error) {
	resp, err := c.do(ctx, 0, &api.ProduceRequest{
		Acks:      acks,
		TimeoutMs: int32(c.reqTimeout.Milliseconds()),
		Topics: []api.ProduceTopic{
			{
				Topic:      topic,
				Partitions: []api.ProducePartition{{Partition: partition, Batch: rawBatch}},
			},
		},
	})
	if err != nil {
		return -1, err
	}
	r := resp.(*api.ProduceResponse)
	if len(r.Topics) == 0 || len(r.Topics[0].Partitions) == 0 {
		return -1, errors.New("client: empty Produce response")
	}
	p := r.Topics[0].Partitions[0]
	if p.ErrorCode != api.ErrNone {
		return -1, p.ErrorCode
	}
	return p.BaseOffset, nil
}

// Fetch reads batches from (topic, partition) starting at offset, optionally long-polling up to maxWait.
func (c *Client) Fetch(ctx context.Context, topic string, partition int32, offset int64, maxBytes, minBytes int32, maxWait time.Duration) (*FetchResult, error) {
	if maxBytes <= 0 {
		maxBytes = 1024 * 1024
	}
	resp, err := c.do(ctx, maxWait, &api.FetchRequest{
		ReplicaID: -1,
		MaxWaitMs: int32(maxWait.Milliseconds()),
		MinBytes:  minBytes,
		MaxBytes:  maxBytes,
		Topics: []api.FetchTopic{
			{
				Topic:      topic,
				Partitions: []api.FetchPartition{{Partition: partition, FetchOffset: offset, MaxBytes: maxBytes}},
			},
		},
	})
	if err != nil {
		return nil, err
	}
	r := resp.(*api.FetchResponse)
	if len(r.Topics) == 0 || len(r.Topics[0].Partitions) == 0 {
		return nil, errors.New("client: empty Fetch response")
	}
	p := r.Topics[0].Partitions[0]
	if p.ErrorCode != api.ErrNone {
		return nil, p.ErrorCode
	}

	out := &FetchResult{
		HighWatermark:  p.HighWatermark,
		LogStartOffset: p.LogStartOffset,
		NextOffset:     offset,
		RawBatches:     p.Batches,
	}

	for _, raw := range p.Batches {
		b, err := batch.Decode(raw)
		if err != nil {
			return nil, fmt.Errorf("client: decode fetched batch: %w", err)
		}
		for _, rec := range b.Records {
			recOffset := b.BaseOffset + int64(rec.OffsetDelta)
			if recOffset < offset {
				continue
			}
			var hdrs []Header
			if len(rec.Headers) > 0 {
				hdrs = make([]Header, len(rec.Headers))
				for i, h := range rec.Headers {
					hdrs[i] = Header{Key: h.Key, Value: h.Value}
				}
			}
			out.Records = append(out.Records, ConsumedRecord{
				Offset:    recOffset,
				Timestamp: b.BaseTimestamp + rec.TimestampDelta,
				Key:       rec.Key,
				Value:     rec.Value,
				Headers:   hdrs,
			})
		}
		next := b.BaseOffset + int64(b.LastOffsetDelta) + 1
		if next > out.NextOffset {
			out.NextOffset = next
		}
	}

	return out, nil
}

// Call sends an internal/protocol-agnostic api.Request and returns the decoded response.
func (c *Client) Call(ctx context.Context, req api.Request) (api.Response, error) {
	return c.do(ctx, 0, req)
}

// CallAddr dials addr, executes a single request, and closes the connection.
func CallAddr(ctx context.Context, addr string, req api.Request, opts ...Option) (api.Response, error) {
	c, err := Dial(ctx, addr, opts...)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	return c.Call(ctx, req)
}

func (c *Client) do(ctx context.Context, extraWait time.Duration, req api.Request) (api.Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	corrID := c.corrID.Add(1)
	hdr := api.RequestHeader{
		APIKey:        req.APIKey(),
		APIVersion:    0,
		CorrelationID: corrID,
		ClientID:      c.clientID,
	}
	payload, err := native.EncodeRequest(hdr, req)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil, errors.New("client: closed")
	}

	deadline := time.Now().Add(c.reqTimeout + extraWait)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := c.conn.SetDeadline(deadline); err != nil {
		return nil, err
	}

	stopCancel := context.AfterFunc(ctx, func() {
		_ = c.conn.SetDeadline(time.Now())
	})
	defer stopCancel()

	if err := native.WriteFrame(c.conn, payload); err != nil {
		// Stream may be partially written; close to prevent framing desync.
		c.closed = true
		_ = c.conn.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, err
	}

	frame, err := native.ReadFrame(c.conn, c.maxFrameSize)
	if err != nil {
		// In-flight response may still arrive on the socket; close to prevent framing desync.
		c.closed = true
		_ = c.conn.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, err
	}

	respCorrID, resp, err := native.DecodeResponse(req.APIKey(), frame)
	if err != nil {
		return nil, err
	}
	if respCorrID != corrID {
		return nil, fmt.Errorf("client: correlation id mismatch: got %d, want %d", respCorrID, corrID)
	}
	return resp, nil
}

// Producer is a single-topic helper built on top of Client.
type Producer struct {
	client *Client
	topic  string
	acks   int16
}

// NewProducer creates a Producer targeting topic with the given acks mode (0 or 1).
func NewProducer(c *Client, topic string, acks int16) *Producer {
	return &Producer{client: c, topic: topic, acks: acks}
}

// Send appends records to partition and returns the assigned base offset.
func (p *Producer) Send(ctx context.Context, partition int32, records ...Record) (int64, error) {
	return p.client.Produce(ctx, p.topic, partition, p.acks, records...)
}

// Consumer is a single-partition cursor helper built on top of Client.
type Consumer struct {
	client    *Client
	topic     string
	partition int32
	offset    int64
	maxBytes  int32
}

// NewConsumer creates a Consumer starting at offset on (topic, partition).
func NewConsumer(c *Client, topic string, partition int32, offset int64) *Consumer {
	return &Consumer{
		client:    c,
		topic:     topic,
		partition: partition,
		offset:    offset,
		maxBytes:  1024 * 1024,
	}
}

// Offset returns the next offset the consumer will fetch.
func (c *Consumer) Offset() int64 {
	return c.offset
}

// Poll fetches up to maxBytes of records, waiting up to maxWait for at least 1 byte.
func (c *Consumer) Poll(ctx context.Context, maxWait time.Duration) ([]ConsumedRecord, error) {
	res, err := c.client.Fetch(ctx, c.topic, c.partition, c.offset, c.maxBytes, 1, maxWait)
	if err != nil {
		return nil, err
	}
	c.offset = res.NextOffset
	return res.Records, nil
}
