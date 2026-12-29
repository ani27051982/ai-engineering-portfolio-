// Kafka producer and consumer on franz-go, with client options for brokers, TLS
// and SASL.
//
// Author: Animesh Kumar Dubey

package events

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/oauth"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/config"
)

// compression maps KAFKA_COMPRESSION to codecs. Azure Event Hubs rejects every
// codec but gzip.
func compression(name string) []kgo.CompressionCodec {
	switch name {
	case "gzip":
		return []kgo.CompressionCodec{kgo.GzipCompression(), kgo.NoCompression()}
	case "none":
		return []kgo.CompressionCodec{kgo.NoCompression()}
	}
	return []kgo.CompressionCodec{kgo.Lz4Compression(), kgo.NoCompression()}
}

// ClientOpts translates the Kafka configuration (brokers, TLS, SASL) into
// franz-go options. Producers built from them are idempotent with acks=all,
// franz-go's defaults, which are kept explicitly here.
func ClientOpts(k config.Kafka, clientSuffix string) ([]kgo.Opt, error) {
	if !k.Enabled() {
		return nil, errors.New("kafka: KAFKA_BOOTSTRAP_SERVERS is empty")
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(k.Brokers...),
		kgo.ClientID(k.ClientID + "-" + clientSuffix),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(compression(k.Compression)...),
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

// KafkaProducer is a Producer on a franz-go client.
type KafkaProducer struct {
	Client *kgo.Client
	// Timeout is the longest Produce waits for an acknowledgement.
	Timeout time.Duration
}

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
	return &KafkaProducer{Client: cl, Timeout: k.PublishTimeout}, nil
}

func toKgo(r Record) *kgo.Record {
	kr := &kgo.Record{Topic: r.Topic, Key: r.Key, Value: r.Value}
	for k, v := range r.Headers {
		kr.Headers = append(kr.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return kr
}

func fromKgo(kr *kgo.Record) Record {
	r := Record{Topic: kr.Topic, Partition: kr.Partition, Offset: kr.Offset, Key: kr.Key, Value: kr.Value,
		Timestamp: kr.Timestamp, Headers: map[string]string{}, raw: kr}
	for _, h := range kr.Headers {
		r.Headers[h.Key] = string(h.Value)
	}
	return r
}

// Produce implements Producer; it waits for the broker's acknowledgement, for
// Timeout at most. The client itself keeps waiting for a broker that took the
// request and never answered, because failing the record could break the idempotent
// sequence, so the caller's wait ends here; the record may still arrive later.
func (p *KafkaProducer) Produce(ctx context.Context, r Record) (Record, error) {
	type result struct {
		rec *kgo.Record
		err error
	}
	done := make(chan result, 1)
	go func() {
		rec, err := p.Client.ProduceSync(ctx, toKgo(r)).First()
		done <- result{rec, err}
	}()
	var expired <-chan time.Time
	if p.Timeout > 0 {
		// a second more than the client's own limit, whose error says more
		t := time.NewTimer(p.Timeout + time.Second)
		defer t.Stop()
		expired = t.C
	}
	select {
	case res := <-done:
		if res.err != nil {
			return r, res.err
		}
		return fromKgo(res.rec), nil
	case <-ctx.Done():
		return r, ctx.Err()
	case <-expired:
		return r, fmt.Errorf("kafka: no acknowledgement within %s", p.Timeout)
	}
}

// Close flushes and closes the client.
func (p *KafkaProducer) Close() { p.Client.Close() }

// KafkaConsumer is a Consumer in a consumer group with auto commit off and
// rebalances blocked while polled records are processed.
type KafkaConsumer struct {
	Client *kgo.Client
	// PollTimeout bounds one poll so an idle worker still loops (heartbeat,
	// rebalances). Default 5s.
	PollTimeout time.Duration
}

// NewKafkaConsumer joins group and consumes topic from the earliest offset when
// the group has no commit yet.
func NewKafkaConsumer(k config.Kafka, group, topic string, extra ...kgo.Opt) (*KafkaConsumer, error) {
	opts, err := ClientOpts(k, "worker")
	if err != nil {
		return nil, err
	}
	opts = append(opts,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(500*time.Millisecond),
	)
	opts = append(opts, extra...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &KafkaConsumer{Client: cl}, nil
}

// maxPollRecords keeps a batch short: rebalances are blocked until it is done, and
// the client may have thousands of these small records buffered.
const maxPollRecords = 50

// Poll implements Consumer.
func (c *KafkaConsumer) Poll(ctx context.Context) ([]Record, error) {
	timeout := c.PollTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	pctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	fetches := c.Client.PollRecords(pctx, maxPollRecords)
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

// Commit implements Consumer (synchronous commit of offset+1 for the record's partition).
func (c *KafkaConsumer) Commit(ctx context.Context, r Record) error {
	kr, ok := r.raw.(*kgo.Record)
	if !ok {
		return errors.New("kafka: record did not come from this consumer")
	}
	return c.Client.CommitRecords(ctx, kr)
}

// AllowRebalance implements Consumer.
func (c *KafkaConsumer) AllowRebalance() { c.Client.AllowRebalance() }

// Close leaves the group (partitions move to another member at once) and closes.
// Rebalances are unblocked first: with BlockRebalanceOnPoll, leaving the group
// after a poll would otherwise wait forever for the revoke it is blocking.
// Uncommitted records are simply delivered again to the next member.
func (c *KafkaConsumer) Close() {
	c.Client.AllowRebalance()
	c.Client.Close()
}

// TopicSpec is one topic to create.
type TopicSpec struct {
	Name       string
	Partitions int32
	Retention  time.Duration
}

// Topics returns the service's topics: submissions and results with the
// configured partitions and 7 days retention, the dead-letter topic with one
// partition and KAFKA_DLT_RETENTION (28 days unless set).
func Topics(k config.Kafka) []TopicSpec {
	week := 7 * 24 * time.Hour
	dlt := k.DLTRetention
	if dlt <= 0 {
		dlt = 4 * week
	}
	return []TopicSpec{
		{Name: k.SubmittedTopic(), Partitions: int32(k.Partitions), Retention: week},
		{Name: k.IndexedTopic(), Partitions: int32(k.Partitions), Retention: week},
		{Name: k.DLTTopic(), Partitions: 1, Retention: dlt},
	}
}

// EnsureTopics creates missing topics and waits until every partition has a
// leader: a freshly created topic can briefly have none, and producing to it
// then fails.
func EnsureTopics(ctx context.Context, cl *kgo.Client, replication int16, specs []TopicSpec) error {
	adm := kadm.NewClient(cl)
	for _, s := range specs {
		retention := fmt.Sprint(s.Retention.Milliseconds())
		// CreateTopic reports a per-topic failure (such as an existing topic) as its error.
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

// Ping checks that a broker answers.
func Ping(ctx context.Context, cl *kgo.Client) error { return cl.Ping(ctx) }
