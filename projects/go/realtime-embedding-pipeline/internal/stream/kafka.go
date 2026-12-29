// Kafka producer, consumer group source with manual commits and topic creation
// built on franz-go.
//
// Author: Animesh Kumar Dubey

package stream

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/oauth"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
)

// ClientOpts translates the Kafka configuration (brokers, TLS, SASL) into
// franz-go options. Producers are idempotent with acks=all (franz-go's
// defaults, kept explicit here).
func ClientOpts(k config.Kafka, clientSuffix string) ([]kgo.Opt, error) {
	if !k.Enabled() {
		return nil, errors.New("kafka: KAFKA_BOOTSTRAP_SERVERS is empty")
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(k.Brokers...),
		kgo.ClientID(k.ClientID + "-" + clientSuffix),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(compression(k.Compression), kgo.NoCompression()),
		// a record that an upstream producer could write should also fit when it goes
		// to the dead-letter topic: near the broker's default message.max.bytes
		// (1,048,588), and below 1,046,528 bytes for a whole request, above which
		// Azure Event Hubs closes the connection. Larger ones give ErrTooLarge.
		kgo.ProducerBatchMaxBytes(1_045_000),
		kgo.BrokerMaxWriteBytes(1_046_528),
		kgo.RecordDeliveryTimeout(k.PublishTimeout),
	}
	if k.TLS() {
		tc := &tls.Config{MinVersion: tls.VersionTLS12}
		if k.TLSCAFile != "" {
			pem, err := os.ReadFile(k.TLSCAFile)
			if err != nil {
				return nil, fmt.Errorf("kafka: read KAFKA_TLS_CA_FILE: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, errors.New("kafka: KAFKA_TLS_CA_FILE has no PEM certificates")
			}
			tc.RootCAs = pool
		}
		opts = append(opts, kgo.DialTLSConfig(tc))
	}
	if k.SASL() {
		switch k.SASLMechanism {
		case "PLAIN":
			opts = append(opts, kgo.SASL(plain.Auth{User: k.SASLUsername, Pass: k.SASLPassword}.AsMechanism()))
		case "SCRAM-SHA-256":
			opts = append(opts, kgo.SASL(scram.Auth{User: k.SASLUsername, Pass: k.SASLPassword}.AsSha256Mechanism()))
		case "SCRAM-SHA-512":
			opts = append(opts, kgo.SASL(scram.Auth{User: k.SASLUsername, Pass: k.SASLPassword}.AsSha512Mechanism()))
		case "OAUTHBEARER":
			file := k.SASLOAuthTokenFile
			opts = append(opts, kgo.SASL(oauth.Oauth(func(context.Context) (oauth.Auth, error) {
				tok, err := os.ReadFile(file)
				if err != nil {
					return oauth.Auth{}, fmt.Errorf("kafka: read OAuth token: %w", err)
				}
				return oauth.Auth{Token: strings.TrimSpace(string(tok))}, nil
			})))
		default:
			return nil, fmt.Errorf("kafka: unsupported SASL mechanism %q", k.SASLMechanism)
		}
	}
	return opts, nil
}

// compression maps KAFKA_COMPRESSION to franz-go's codec (lz4 when unset).
func compression(name string) kgo.CompressionCodec {
	switch name {
	case "none":
		return kgo.NoCompression()
	case "gzip":
		return kgo.GzipCompression()
	case "snappy":
		return kgo.SnappyCompression()
	case "zstd":
		return kgo.ZstdCompression()
	}
	return kgo.Lz4Compression()
}

// KafkaProducer is a Producer on a franz-go client.
type KafkaProducer struct{ Client *kgo.Client }

// NewKafkaProducer creates an idempotent producer.
func NewKafkaProducer(k config.Kafka, clientSuffix string) (*KafkaProducer, error) {
	opts, err := ClientOpts(k, clientSuffix)
	if err != nil {
		return nil, err
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &KafkaProducer{Client: cl}, nil
}

func toKgo(r Record) *kgo.Record {
	kr := &kgo.Record{Topic: r.Topic, Key: r.Key, Value: r.Value, Timestamp: r.Timestamp}
	for k, v := range r.Headers {
		kr.Headers = append(kr.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return kr
}

func fromKgo(kr *kgo.Record) Record {
	r := Record{Topic: kr.Topic, Partition: kr.Partition, Offset: kr.Offset, LeaderEpoch: kr.LeaderEpoch,
		Key: kr.Key, Value: kr.Value, Timestamp: kr.Timestamp, Headers: make(map[string]string, len(kr.Headers))}
	for _, h := range kr.Headers {
		r.Headers[h.Key] = string(h.Value)
	}
	return r
}

// Produce implements Producer: all records in one ProduceSync, waiting for every
// ack. It returns ErrTooLarge (permanent) only when no record failed otherwise.
func (p *KafkaProducer) Produce(ctx context.Context, recs ...Record) error {
	if len(recs) == 0 {
		return nil
	}
	krs := make([]*kgo.Record, len(recs))
	for i, r := range recs {
		krs[i] = toKgo(r)
	}
	var tooLarge error
	for _, res := range p.Client.ProduceSync(ctx, krs...) {
		switch {
		case res.Err == nil:
		case errors.Is(res.Err, kerr.MessageTooLarge) || errors.Is(res.Err, kerr.RecordListTooLarge):
			tooLarge = retry.Permanent(fmt.Errorf("%w: %w", ErrTooLarge, res.Err))
		default:
			return res.Err
		}
	}
	return tooLarge
}

// Close flushes and closes the client.
func (p *KafkaProducer) Close() { p.Client.Close() }

// KafkaSource is a consumer group member with auto commit off. Commits are
// explicit offsets chosen by the pipeline (the end of the contiguous run of
// records it has written to the database). On a rebalance the revoke handler
// runs inside franz-go's callback, so the partitions move only after the
// pipeline has drained and committed them.
type KafkaSource struct {
	Client *kgo.Client
	// MaxPoll bounds the records one Poll returns (default 500); the rest stay
	// buffered in the client for the next one.
	MaxPoll int
	// PollTimeout bounds one poll so an idle consumer still loops. Default 1s.
	PollTimeout time.Duration

	assigned, revoked atomic.Pointer[func(context.Context, []TP)]
}

// NewKafkaSource joins group and consumes topics from the earliest offset
// when the group has no commit yet.
func NewKafkaSource(k config.Kafka, group string, topics []string, extra ...kgo.Opt) (*KafkaSource, error) {
	opts, err := ClientOpts(k, "pipeline")
	if err != nil {
		return nil, err
	}
	s := &KafkaSource{}
	call := func(p *atomic.Pointer[func(context.Context, []TP)]) func(context.Context, *kgo.Client, map[string][]int32) {
		return func(ctx context.Context, _ *kgo.Client, m map[string][]int32) {
			fn := p.Load()
			if fn == nil {
				return
			}
			var tps []TP
			for t, ps := range m {
				for _, p := range ps {
					tps = append(tps, TP{t, p})
				}
			}
			(*fn)(ctx, SortedTPs(tps))
		}
	}
	opts = append(opts,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.OnPartitionsAssigned(call(&s.assigned)),
		kgo.OnPartitionsRevoked(call(&s.revoked)),
		kgo.OnPartitionsLost(call(&s.revoked)),
	)
	opts = append(opts, extra...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	s.Client = cl
	return s, nil
}

// OnRebalance implements Source.
func (s *KafkaSource) OnRebalance(onAssigned, onRevoked func(context.Context, []TP)) {
	s.assigned.Store(&onAssigned)
	s.revoked.Store(&onRevoked)
}

// Poll implements Source.
func (s *KafkaSource) Poll(ctx context.Context) ([]Record, error) {
	timeout := s.PollTimeout
	if timeout <= 0 {
		timeout = time.Second
	}
	pctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	maxPoll := s.MaxPoll
	if maxPoll <= 0 {
		maxPoll = 500
	}
	fetches := s.Client.PollRecords(pctx, maxPoll)
	if fetches.IsClientClosed() {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var errs []error
	fetches.EachError(func(topic string, p int32, err error) {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			errs = append(errs, fmt.Errorf("fetch %s[%d]: %w", topic, p, err))
		}
	})
	var recs []Record
	fetches.EachRecord(func(kr *kgo.Record) { recs = append(recs, fromKgo(kr)) })
	return recs, errors.Join(errs...)
}

// Commit implements Source with a synchronous commit of explicit offsets.
func (s *KafkaSource) Commit(ctx context.Context, offsets map[TP]Offset) error {
	if len(offsets) == 0 {
		return nil
	}
	m := map[string]map[int32]kgo.EpochOffset{}
	for tp, o := range offsets {
		if m[tp.Topic] == nil {
			m[tp.Topic] = map[int32]kgo.EpochOffset{}
		}
		m[tp.Topic][tp.Partition] = kgo.EpochOffset{Epoch: o.Epoch, Offset: o.Next}
	}
	var cerr error
	s.Client.CommitOffsetsSync(ctx, m, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			cerr = err
			return
		}
		for _, t := range resp.Topics {
			for _, p := range t.Partitions {
				if e := kerr.ErrorForCode(p.ErrorCode); e != nil {
					cerr = errors.Join(cerr, fmt.Errorf("commit %s[%d]: %w", t.Topic, p.Partition, e))
				}
			}
		}
	})
	return cerr
}

// Close leaves the group (its partitions move to another member at once) and closes.
func (s *KafkaSource) Close() { s.Client.Close() }

// TopicSpec is one topic to create.
type TopicSpec struct {
	Name       string
	Partitions int32
	Retention  time.Duration
}

// Topics returns the pipeline's topics: change events and index updates with
// the configured partitions and 7 days retention, and the dead-letter topic
// with one partition and 28 days.
func Topics(k config.Kafka) []TopicSpec {
	week := 7 * 24 * time.Hour
	return []TopicSpec{
		{Name: k.EventsTopic(), Partitions: int32(k.Partitions), Retention: week},
		{Name: k.UpdatedTopic(), Partitions: int32(k.Partitions), Retention: week},
		{Name: k.DLTTopic(), Partitions: 1, Retention: 4 * week},
	}
}

// EnsureTopics creates missing topics and waits until every partition has a
// leader: a freshly created topic can briefly have none, and producing to it
// then fails.
func EnsureTopics(ctx context.Context, cl *kgo.Client, replication int16, specs []TopicSpec) error {
	adm := kadm.NewClient(cl)
	for _, s := range specs {
		retention := fmt.Sprint(s.Retention.Milliseconds())
		_, err := adm.CreateTopic(ctx, s.Partitions, replication, map[string]*string{"retention.ms": &retention}, s.Name)
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("kafka: create %s: %w", s.Name, err)
		}
	}
	names := make([]string, len(specs))
	for i, s := range specs {
		names[i] = s.Name
	}
	return WaitForLeaders(ctx, adm, names...)
}

// WaitForLeaders polls topic metadata until every partition of every topic has a leader.
func WaitForLeaders(ctx context.Context, adm *kadm.Client, topics ...string) error {
	for {
		details, err := adm.ListTopics(ctx, topics...)
		if err == nil {
			ready := true
			for _, t := range topics {
				d, ok := details[t]
				if !ok || d.Err != nil || len(d.Partitions) == 0 {
					ready = false
					break
				}
				for _, p := range d.Partitions {
					if p.Leader < 0 || p.Err != nil {
						ready = false
					}
				}
			}
			if ready {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("kafka: waiting for partition leaders of %v: %w", topics, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}
