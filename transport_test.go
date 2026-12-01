package egq

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/egdaemon/eg/egq/egqpb"
	"github.com/egdaemon/eg/egq/internal/testx"
	"github.com/egdaemon/eg/egq/protocol"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/quic"
)

// tlspair is a throwaway certificate for 127.0.0.1 and the configurations that serve and trust it.
func tlspair(t testing.TB) (server, client *tls.Config) {
	t.Helper()

	key := testx.MustT(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))(t)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "egq"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der := testx.MustT(x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key))(t)
	cert := testx.MustT(x509.ParseCertificate(der))(t)

	pool := x509.NewCertPool()
	pool.AddCert(cert)

	server = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key, Leaf: cert}},
		NextProtos:   []string{"egq"},
	}
	client = &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, ServerName: "127.0.0.1", NextProtos: []string{"egq"}}
	return server, client
}

func serve(t testing.TB, b *Broker, l Listener) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- b.Serve(ctx, l) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, testx.Receive(t, done, wait))
	})
}

type transport struct {
	name string
	// client of the broker over the transport.
	client func(t testing.TB, b *Broker) *Client
}

var transports = []transport{
	{
		name: "pipe",
		client: func(t testing.TB, b *Broker) *Client {
			return NewMemory(b)
		},
	},
	{
		name: "unix",
		client: func(t testing.TB, b *Broker) *Client {
			path := filepath.Join(t.TempDir(), "egq.sock")
			serve(t, b, testx.MustT(ListenUnix(path))(t))
			return NewUnix(path)
		},
	},
	{
		name: "quic",
		client: func(t testing.TB, b *Broker) *Client {
			server, client := tlspair(t)
			l := testx.MustT(ListenQUIC("127.0.0.1:0", &quic.Config{TLSConfig: server}))(t)
			serve(t, b, l)
			return NewQUIC(l.Addr().String(), &quic.Config{TLSConfig: client})
		},
	},
}

func eachtransport(t *testing.T, do func(t *testing.T, b *Broker, c *Client)) {
	for _, tr := range transports {
		t.Run(tr.name, func(t *testing.T) {
			b := newbroker(t)
			c := tr.client(t, b)
			t.Cleanup(func() { c.Close() })
			do(t, b, c)
		})
	}
}

func TestTransportAdmin(t *testing.T) {
	ctx := t.Context()

	eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
		require.ErrorIs(t, c.Publish(ctx, "t", []byte("x")), ErrNotFound)
		require.NoError(t, c.Create(ctx, "t", TopicOptionBuckets(2), TopicOptionInflightTimeout(time.Minute), TopicOptionSyncEvery(10)))
		tp := testx.MustT(b.lookup(TopicID("t")))(t)
		require.Equal(t, uint32(2), tp.options.Buckets)
		require.Equal(t, uint32(10), tp.options.SyncEvery)
		require.Equal(t, time.Minute, tp.inflightTimeout())

		require.ErrorIs(t, c.Create(ctx, "", TopicOptionBuckets(2)), ErrInvalid)
		require.NoError(t, c.Publish(ctx, "t", []byte("x")))

		require.NoError(t, c.Create(ctx, "u"))
		require.ErrorIs(t, c.Replace(ctx, "t", "u"), ErrExists)
		require.NoError(t, c.Replace(ctx, "t", "v", TopicOptionBuckets(3)))
		require.ErrorIs(t, c.Publish(ctx, "t", []byte("x")), ErrNotFound)
		require.NoError(t, c.Publish(ctx, "v", []byte("x")))

		require.NoError(t, c.Delete(ctx, "v"))
		require.ErrorIs(t, c.Delete(ctx, "v"), ErrNotFound)
	})
}

func TestTransportPublishReturnsID(t *testing.T) {
	ctx := t.Context()

	eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
		require.NoError(t, c.Create(ctx, "t"))
		id := testx.MustT(c.publish(ctx, "t", []byte("x")))(t)
		require.Equal(t, WindowID(time.Now()), id.Window())
		tp := testx.MustT(b.lookup(TopicID("t")))(t)
		require.Equal(t, []byte("x"), testx.MustT(tp.readid(id))(t).body)
	})
}

func TestTransportDelivery(t *testing.T) {
	ctx := t.Context()

	t.Run("messages are delivered in order", func(t *testing.T) {
		eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
			require.NoError(t, c.Create(ctx, "t", TopicOptionBuckets(4)))
			expected := sequence("m", 50)
			for _, body := range expected[:25] {
				require.NoError(t, c.Publish(ctx, "t", []byte(body)))
			}

			received := make(chan *Message, len(expected))
			sub := subscribe(t, c.Connect, ctx, "t", "c", collect(received))
			defer sub.Close()

			for _, body := range expected[25:] {
				require.NoError(t, c.Publish(ctx, "t", []byte(body)))
			}

			require.Equal(t, expected, bodies(t, received, len(expected)))
		})
	})

	t.Run("message metadata", func(t *testing.T) {
		eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
			require.NoError(t, c.Create(ctx, "t"))
			before := time.Now()
			id := testx.MustT(c.publish(ctx, "t", []byte("x")))(t)

			received := make(chan *Message, 1)
			sub := subscribe(t, c.Connect, ctx, "t", "c", collect(received))
			defer sub.Close()

			m := testx.Receive(t, received, wait)
			require.Equal(t, id, m.ID)
			require.Equal(t, "t", m.Topic)
			require.Equal(t, uint32(1), m.Attempts)
			require.WithinRange(t, m.Ts, before, time.Now())
		})
	})

	t.Run("subscribing to a missing topic fails", func(t *testing.T) {
		eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
			err := c.Connect(ctx, "missing", "c", collect(nil))
			require.ErrorIs(t, err, ErrNotFound)
		})
	})

	t.Run("failed messages are delivered again", func(t *testing.T) {
		eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
			require.NoError(t, c.Create(ctx, "t", TopicOptionInflightTimeout(100*time.Millisecond)))
			require.NoError(t, c.Publish(ctx, "t", []byte("x")))

			attempts := make(chan *Message, 5)
			sub := subscribe(t, c.Connect, ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error {
				attempts <- m
				if m.Attempts < 2 {
					return errors.New("boom")
				}
				return nil
			}))
			defer sub.Close()

			require.Equal(t, uint32(1), testx.Receive(t, attempts, wait).Attempts)
			require.Equal(t, uint32(2), testx.Receive(t, attempts, wait).Attempts)
			testx.Nothing(t, attempts, 300*time.Millisecond)
		})
	})

	t.Run("delayed messages wait", func(t *testing.T) {
		eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
			require.NoError(t, c.Create(ctx, "t"))
			received := make(chan *Message, 2)
			sub := subscribe(t, c.Connect, ctx, "t", "c", collect(received))
			defer sub.Close()

			published := time.Now()
			require.NoError(t, c.Publish(ctx, "t", []byte("delayed"), OptionDelay(200*time.Millisecond)))
			require.NoError(t, c.Publish(ctx, "t", []byte("now")))
			require.Equal(t, []string{"now", "delayed"}, bodies(t, received, 2))
			require.GreaterOrEqual(t, time.Since(published), 200*time.Millisecond)
		})
	})

	t.Run("unacknowledged messages go to another subscriber when a subscription closes", func(t *testing.T) {
		eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
			require.NoError(t, c.Create(ctx, "t", TopicOptionInflightTimeout(time.Hour)))
			require.NoError(t, c.Publish(ctx, "t", []byte("x")))

			held := make(chan *Message, 1)
			sub := subscribe(t, c.Connect, ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error {
				held <- m
				<-ctx.Done()
				return ctx.Err()
			}))
			first := testx.Receive(t, held, wait)
			require.NoError(t, sub.Close())

			received := make(chan *Message, 1)
			sub = subscribe(t, c.Connect, ctx, "t", "c", collect(received))
			defer sub.Close()
			m := testx.Receive(t, received, wait)
			require.Equal(t, first.ID, m.ID)
			require.Equal(t, uint32(2), m.Attempts)
		})
	})

	t.Run("max in flight bounds unacknowledged messages", func(t *testing.T) {
		eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
			require.NoError(t, c.Create(ctx, "t"))
			for _, body := range sequence("m", 10) {
				require.NoError(t, c.Publish(ctx, "t", []byte(body)))
			}

			release := make(chan struct{})
			started := make(chan *Message, 10)
			sub := subscribe(t, c.Connect, ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error {
				started <- m
				select {
				case <-release:
				case <-ctx.Done():
				}
				return nil
			}), ConsumerOptionMaxInFlight(3))
			defer sub.Close()

			bodies(t, started, 3)
			testx.Nothing(t, started, 100*time.Millisecond)
			close(release)
			bodies(t, started, 7)
		})
	})

	t.Run("deleting the topic ends subscriptions", func(t *testing.T) {
		eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
			require.NoError(t, c.Create(ctx, "t"))
			received := make(chan *Message, 1)
			sub := subscribe(t, c.Connect, ctx, "t", "c", collect(received))
			require.NoError(t, c.Publish(ctx, "t", []byte("live")))
			testx.Receive(t, received, wait)
			require.NoError(t, c.Delete(ctx, "t"))
			testx.Receive(t, sub.Done(), wait)
			require.ErrorIs(t, sub.Err(), ErrTopicClosed)
		})
	})

	t.Run("concurrent publishers", func(t *testing.T) {
		eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
			require.NoError(t, c.Create(ctx, "t"))
			received := make(chan *Message, 100)
			sub := subscribe(t, c.Connect, ctx, "t", "c", collect(received), ConsumerOptionMaxInFlight(8))
			defer sub.Close()

			var wg sync.WaitGroup
			for i := range 4 {
				wg.Go(func() {
					for _, body := range sequence(string(rune('a'+i)), 25) {
						require.NoError(t, c.Publish(ctx, "t", []byte(body)))
					}
				})
			}
			wg.Wait()

			var expected []string
			for i := range 4 {
				expected = append(expected, sequence(string(rune('a'+i)), 25)...)
			}
			require.ElementsMatch(t, expected, bodies(t, received, 100))
		})
	})
}

func TestTransportSessions(t *testing.T) {
	ctx := t.Context()

	t.Run("a cancelled request fails and the next one reconnects", func(t *testing.T) {
		eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
			require.NoError(t, c.Create(ctx, "t"))

			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			require.ErrorIs(t, c.Publish(cancelled, "t", []byte("x")), context.Canceled)
			require.NoError(t, c.Publish(ctx, "t", []byte("y")))
		})
	})

	t.Run("a broken control session is replaced", func(t *testing.T) {
		eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
			require.NoError(t, c.Create(ctx, "t"))
			c.mu.Lock()
			require.NoError(t, c.conn.Close())
			c.mu.Unlock()

			require.Error(t, c.Publish(ctx, "t", []byte("x")))
			require.NoError(t, c.Publish(ctx, "t", []byte("y")))
		})
	})

	t.Run("closing the broker ends subscriptions", func(t *testing.T) {
		for _, tr := range transports {
			t.Run(tr.name, func(t *testing.T) {
				b := testx.MustT(New(t.TempDir()))(t)
				c := tr.client(t, b)
				defer c.Close()
				require.NoError(t, c.Create(ctx, "t"))
				sub := subscribe(t, c.Connect, ctx, "t", "c", collect(nil))

				require.NoError(t, b.Close())
				testx.Receive(t, sub.Done(), wait)
				require.Error(t, sub.Err())
			})
		}
	})

	t.Run("the broker rejects unexpected frames", func(t *testing.T) {
		b := newbroker(t)
		c := NewMemory(b)
		defer c.Close()
		_, err := c.roundtrip(ctx, &protocol.Msg{})
		require.ErrorIs(t, err, ErrInvalid)
		_, err = c.roundtrip(ctx, &protocol.Pub{Topic: TopicID("t"), Options: []byte{0xff}})
		require.ErrorIs(t, err, ErrInvalid)
	})

	t.Run("a session subscribes once", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		c := NewMemory(b)
		defer c.Close()
		sub := &protocol.Sub{Pattern: TopicID("t"), Options: marshal(&egqpb.SubscribeOptions{Channel: "c"})}
		_ = testx.MustT(c.roundtrip(ctx, sub))(t)
		_, err := c.roundtrip(ctx, sub)
		require.ErrorIs(t, err, ErrInvalid)
	})
}

func TestTransportLargeBodies(t *testing.T) {
	ctx := t.Context()

	eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
		require.NoError(t, c.Create(ctx, "t"))
		received := make(chan *Message, 3)
		sub := subscribe(t, c.Connect, ctx, "t", "c", collect(received))
		defer sub.Close()

		var expected [][]byte
		for i, size := range []int{protocol.VectorThreshold - 1, protocol.VectorThreshold, 1 << 20} {
			body := make([]byte, size)
			for j := range body {
				body[j] = byte(i + j)
			}
			expected = append(expected, body)
			require.NoError(t, c.Publish(ctx, "t", body))
		}

		for _, body := range expected {
			require.Equal(t, body, testx.Receive(t, received, wait).Body)
		}
	})
}

func TestTransportPublishReader(t *testing.T) {
	ctx := t.Context()

	eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
		require.NoError(t, c.Create(ctx, "t"))
		large := bytes.Repeat([]byte("x"), 1<<20)
		require.NoError(t, c.PublishFrom(ctx, "t", strings.NewReader("small")))
		require.NoError(t, c.PublishFrom(ctx, "t", iotest.HalfReader(bytes.NewReader(large))))
		require.ErrorIs(t, c.PublishFrom(ctx, "t", io.LimitReader(zeros{}, MaxBody+1)), ErrInvalid)

		received := make(chan *Message, 2)
		sub := subscribe(t, c.Connect, ctx, "t", "c", collect(received))
		defer sub.Close()
		require.Equal(t, "small", string(testx.Receive(t, received, wait).Body))
		require.Equal(t, large, testx.Receive(t, received, wait).Body)
		testx.Nothing(t, received, 50*time.Millisecond)
	})
}

func TestConnectContext(t *testing.T) {
	check := func(t *testing.T, publish func([]byte) error, connect func(context.Context, string, string, Handler, ...ConsumerOption) error) {
		require.NoError(t, publish([]byte("m")))

		ctx, cancel := context.WithCancel(t.Context())
		started, release := make(chan struct{}), make(chan struct{})
		var finished atomic.Bool
		returned := make(chan error, 1)
		go func() {
			returned <- connect(ctx, "t", "c", HandlerFunc(func(context.Context, *Message) error {
				close(started)
				<-release
				finished.Store(true)
				return nil
			}))
		}()

		testx.Receive(t, started, wait)
		cancel()
		testx.Nothing(t, returned, 50*time.Millisecond)
		close(release)
		require.NoError(t, testx.Receive(t, returned, wait), "cancellation isn't an error")
		require.True(t, finished.Load(), "in progress handlers return first")
	}

	t.Run("broker", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(t.Context(), "t"))
		check(t, func(body []byte) error { return b.Publish(t.Context(), "t", body) }, b.Connect)
	})

	eachtransport(t, func(t *testing.T, b *Broker, c *Client) {
		require.NoError(t, c.Create(t.Context(), "t"))
		check(t, func(body []byte) error { return c.Publish(t.Context(), "t", body) }, c.Connect)
	})

	t.Run("a cancelled context returns immediately", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(t.Context(), "t"))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.NoError(t, b.Connect(ctx, "t", "c", collect(nil)))
		require.NoError(t, NewMemory(b).Connect(ctx, "t", "c", collect(nil)))
	})
}
