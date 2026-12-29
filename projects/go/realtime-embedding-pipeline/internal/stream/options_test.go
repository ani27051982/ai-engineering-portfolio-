// Tests that the Kafka settings reach the client's options.
//
// Author: Animesh Kumar Dubey

package stream

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
)

func TestCompressionReachesTheProducer(t *testing.T) {
	for name, want := range map[string]kgo.CompressionCodec{
		"": kgo.Lz4Compression(), "lz4": kgo.Lz4Compression(), "gzip": kgo.GzipCompression(),
		"none": kgo.NoCompression(), "snappy": kgo.SnappyCompression(), "zstd": kgo.ZstdCompression(),
	} {
		p, err := NewKafkaProducer(config.Kafka{Brokers: []string{"localhost:1"}, Compression: name}, "test")
		if err != nil {
			t.Fatal(err)
		}
		got, _ := p.Client.OptValue(kgo.ProducerBatchCompression).([]kgo.CompressionCodec)
		if len(got) == 0 || got[0] != want {
			t.Errorf("%q: codecs %v, want %v first", name, got, want)
		}
		if n, _ := p.Client.OptValue(kgo.ProducerBatchMaxBytes).(int32); n != 1_045_000 {
			t.Errorf("batch limit %d", n)
		}
		if n, _ := p.Client.OptValue(kgo.BrokerMaxWriteBytes).(int32); n != 1_046_528 {
			t.Errorf("request limit %d, want what Azure Event Hubs accepts", n)
		}
		p.Close()
	}
}
