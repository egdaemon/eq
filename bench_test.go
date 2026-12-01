package egq

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/egdaemon/eg/egq/internal/testx"
	"github.com/egdaemon/eg/egq/protocol"
	"github.com/stretchr/testify/require"
)

var benchsizes = []int{64, 1 << 10, 16 << 10}

// benchtransports are the transports benchmarked, "broker" calls the broker directly as a baseline.
func benchtransports() []struct {
	name   string
	client func(testing.TB, *Broker) interface {
		Publisher
		BytesPublisher
		Consumer
	}
} {
	type pubsub = interface {
		Publisher
		BytesPublisher
		Consumer
	}

	out := []struct {
		name   string
		client func(testing.TB, *Broker) pubsub
	}{
		{name: "broker", client: func(_ testing.TB, b *Broker) pubsub { return b }},
	}

	for _, tr := range transports {
		if tr.name != "pipe" && tr.name != "quic" {
			continue
		}
		out = append(out, struct {
			name   string
			client func(testing.TB, *Broker) pubsub
		}{name: tr.name, client: func(t testing.TB, b *Broker) pubsub {
			c := tr.client(t, b)
			t.Cleanup(func() { c.Close() })
			return c
		}})
	}

	return out
}

// BenchmarkPublishSync measures publishing directly to the broker as fsync becomes less frequent.
func BenchmarkPublishSync(b *testing.B) {
	for _, every := range []uint32{1, 10, 100, 1000, SyncNever} {
		name := fmt.Sprintf("every=%d", every)
		if every == SyncNever {
			name = "every=never"
		}

		b.Run(name, func(b *testing.B) {
			ctx := b.Context()
			broker := newbroker(b)
			require.NoError(b, broker.Create(ctx, "t", TopicOptionSyncEvery(every)))
			body := make([]byte, 1<<10)

			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			for b.Loop() {
				if err := broker.PublishBytes(ctx, "t", body); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkPublish measures durable publishes, every publish is fsynced before it returns.
func BenchmarkPublish(b *testing.B) {
	for _, tr := range benchtransports() {
		for _, size := range benchsizes {
			b.Run(fmt.Sprintf("%s/%dB", tr.name, size), func(b *testing.B) {
				ctx := b.Context()
				broker := newbroker(b)
				c := tr.client(b, broker)
				require.NoError(b, broker.Create(ctx, "t"))
				body := make([]byte, size)

				b.SetBytes(int64(size))
				b.ReportAllocs()
				for b.Loop() {
					if err := c.PublishBytes(ctx, "t", body); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// seed the topic with n messages without fsyncing each one. publishing durably is measured by
// BenchmarkPublish; seeding that way would make the untimed setup dominate on a real disk.
func seed(b *testing.B, broker *Broker, topic string, body []byte, n int) {
	b.Helper()
	require.NoError(b, broker.Create(b.Context(), topic, TopicOptionSyncEvery(SyncNever)))
	for range n {
		require.NoError(b, broker.PublishBytes(b.Context(), topic, body))
	}
}

// BenchmarkPublishReader measures publishing from an io.Reader, the body is read into a pooled buffer.
func BenchmarkPublishReader(b *testing.B) {
	for _, tr := range benchtransports() {
		for _, size := range benchsizes {
			b.Run(fmt.Sprintf("%s/%dB", tr.name, size), func(b *testing.B) {
				ctx := b.Context()
				broker := newbroker(b)
				c := tr.client(b, broker)
				require.NoError(b, broker.Create(ctx, "t"))
				body := make([]byte, size)
				r := bytes.NewReader(body)

				b.SetBytes(int64(size))
				b.ReportAllocs()
				for b.Loop() {
					r.Reset(body)
					if err := c.Publish(ctx, "t", r); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkConsume measures delivering and acknowledging messages already in the log.
func BenchmarkConsume(b *testing.B) {
	for _, tr := range benchtransports() {
		for _, inflight := range []uint32{1, 32} {
			b.Run(fmt.Sprintf("%s/inflight=%d", tr.name, inflight), func(b *testing.B) {
				ctx := b.Context()
				broker := newbroker(b)
				c := tr.client(b, broker)
				body := make([]byte, 1<<10)
				seed(b, broker, "t", body, b.N)

				received := make(chan struct{}, b.N)
				b.SetBytes(int64(len(body)))
				b.ReportAllocs()
				b.ResetTimer()

				sub := testx.MustT(c.Connect(ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error {
					received <- struct{}{}
					return nil
				}), ConsumerOptionMaxInFlight(inflight)))(b)
				for range b.N {
					<-received
				}

				b.StopTimer()
				require.NoError(b, sub.Close())
			})
		}
	}
}

// BenchmarkRoundTrip measures the latency from publishing a message to its delivery.
func BenchmarkRoundTrip(b *testing.B) {
	for _, tr := range benchtransports() {
		b.Run(tr.name, func(b *testing.B) {
			ctx := b.Context()
			broker := newbroker(b)
			c := tr.client(b, broker)
			require.NoError(b, broker.Create(ctx, "t"))

			received := make(chan struct{}, 1)
			sub := testx.MustT(c.Connect(ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error {
				received <- struct{}{}
				return nil
			})))(b)
			defer sub.Close()

			body := make([]byte, 1<<10)
			b.ReportAllocs()
			for b.Loop() {
				if err := c.PublishBytes(ctx, "t", body); err != nil {
					b.Fatal(err)
				}
				<-received
			}
		})
	}
}

// BenchmarkPipeFrames measures the framing protocol over an io.Pipe duplex, without the broker.
func BenchmarkPipeFrames(b *testing.B) {
	for _, size := range benchsizes {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			client, server := Pipe()
			defer client.Close()
			defer server.Close()

			// echo every frame back, as a broker would reply.
			go func() {
				r, w := protocol.NewReader(server).Reuse(), protocol.NewWriter(server)
				for {
					f, err := r.Read()
					if err != nil {
						return
					}
					if err := w.Write(f); err != nil {
						return
					}
				}
			}()

			frame := &protocol.Pub{Topic: TopicID("t"), Body: make([]byte, size)}
			r, w := protocol.NewReader(client).Reuse(), protocol.NewWriter(client)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if err := w.Write(frame); err != nil {
					b.Fatal(err)
				}
				if _, err := r.Read(); err != nil && err != io.EOF {
					b.Fatal(err)
				}
			}
		})
	}
}
