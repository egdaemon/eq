package egq

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/egdaemon/eg/egq/internal/testx"
	"github.com/stretchr/testify/require"
)

const wait = 5 * time.Second

func collect(c chan<- *Message) Handler {
	return HandlerFunc(func(ctx context.Context, m *Message) error {
		c <- m
		return nil
	})
}

func newbroker(t testing.TB, options ...BrokerOption) *Broker {
	t.Helper()
	b := testx.MustT(New(t.TempDir(), options...))(t)
	t.Cleanup(func() { require.NoError(t, b.Close()) })
	return b
}

func bodies(t *testing.T, c <-chan *Message, n int) []string {
	t.Helper()
	out := make([]string, 0, n)
	for range n {
		out = append(out, string(testx.Receive(t, c, wait).Body))
	}
	return out
}

func sequence(prefix string, n int) []string {
	out := make([]string, 0, n)
	for i := range n {
		out = append(out, fmt.Sprintf("%s%d", prefix, i))
	}
	return out
}

func TestBrokerTopics(t *testing.T) {
	ctx := t.Context()

	t.Run("publishing to a missing topic fails", func(t *testing.T) {
		b := newbroker(t)
		require.ErrorIs(t, b.Publish(ctx, "missing", []byte("x")), ErrNotFound)
	})

	t.Run("connecting to a missing topic fails", func(t *testing.T) {
		b := newbroker(t)
		_, err := b.Connect(ctx, "missing", "c", collect(nil))
		require.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("create is idempotent", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		require.NoError(t, b.Create(ctx, "t", TopicOptionBuckets(2)))
	})

	t.Run("create validates", func(t *testing.T) {
		b := newbroker(t)
		require.ErrorIs(t, b.Create(ctx, ""), ErrInvalid)
		require.ErrorIs(t, b.Create(ctx, "t", TopicOptionBuckets(MaxBuckets+1)), ErrInvalid)
	})

	t.Run("channel name is required", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		_, err := b.Connect(ctx, "t", "", collect(nil))
		require.ErrorIs(t, err, ErrInvalid)
	})

	t.Run("topics survive a restart", func(t *testing.T) {
		root := t.TempDir()
		b := testx.MustT(New(root))(t)
		require.NoError(t, b.Create(ctx, "a/b", TopicOptionBuckets(3), TopicOptionInflightTimeout(time.Minute)))
		require.NoError(t, b.Close())

		b = testx.MustT(New(root))(t)
		defer b.Close()
		tp := testx.MustT(b.lookup(TopicID("a/b")))(t)
		require.Equal(t, "a/b", tp.name)
		require.Equal(t, uint32(3), tp.options.Buckets)
		require.Equal(t, time.Minute, tp.inflightTimeout())
	})

	t.Run("delete removes the topic and ends its subscriptions", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		require.NoError(t, b.Publish(ctx, "t", []byte("x")))
		tp := testx.MustT(b.lookup(TopicID("t")))(t)

		sub := testx.MustT(b.Connect(ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error { return nil })))(t)
		require.NoError(t, b.Delete(ctx, "t"))
		testx.Receive(t, sub.Done(), wait)
		require.ErrorIs(t, sub.Err(), ErrTopicClosed)

		require.ErrorIs(t, b.Publish(ctx, "t", []byte("x")), ErrNotFound)
		require.ErrorIs(t, b.Delete(ctx, "t"), ErrNotFound)
		_, err := os.Stat(tp.dir)
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("replace renames the topic keeping its messages and channels", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "old"))
		require.NoError(t, b.Publish(ctx, "old", []byte("1")))
		require.NoError(t, b.Publish(ctx, "old", []byte("2")))

		received := make(chan *Message, 10)
		sub := testx.MustT(b.Connect(ctx, "old", "c", collect(received)))(t)
		require.Equal(t, []string{"1"}, bodies(t, received, 1))
		require.Equal(t, []string{"2"}, bodies(t, received, 1))
		require.NoError(t, b.Publish(ctx, "old", []byte("3")))
		require.Equal(t, []string{"3"}, bodies(t, received, 1))
		require.NoError(t, sub.Close())

		require.NoError(t, b.Publish(ctx, "old", []byte("4")))
		require.NoError(t, b.Replace(ctx, "old", "new", TopicOptionBuckets(2)))
		require.ErrorIs(t, b.Publish(ctx, "old", []byte("x")), ErrNotFound)
		require.NoError(t, b.Publish(ctx, "new", []byte("5")))

		sub = testx.MustT(b.Connect(ctx, "new", "c", collect(received)))(t)
		defer sub.Close()
		require.Equal(t, []string{"4", "5"}, bodies(t, received, 2))
		require.Equal(t, uint32(2), testx.MustT(b.lookup(TopicID("new")))(t).options.Buckets)
	})

	t.Run("replace ends subscriptions to the old topic", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		sub := testx.MustT(b.Connect(ctx, "t", "c", collect(nil)))(t)
		require.NoError(t, b.Replace(ctx, "t", "t", TopicOptionInflightTimeout(time.Second)))
		testx.Receive(t, sub.Done(), wait)
		require.ErrorIs(t, sub.Err(), ErrTopicClosed)
		require.Equal(t, time.Second, testx.MustT(b.lookup(TopicID("t")))(t).inflightTimeout())
	})

	t.Run("replace refuses to overwrite another topic", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "a"))
		require.NoError(t, b.Create(ctx, "b"))
		require.ErrorIs(t, b.Replace(ctx, "a", "b"), ErrExists)
		require.ErrorIs(t, b.Replace(ctx, "missing", "c"), ErrNotFound)
		require.NoError(t, b.Publish(ctx, "a", []byte("x")))
	})
}

func TestBrokerDelivery(t *testing.T) {
	ctx := t.Context()

	t.Run("messages are delivered in publish order across buckets", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t", TopicOptionBuckets(8)))
		expected := sequence("m", 100)
		for _, body := range expected {
			require.NoError(t, b.Publish(ctx, "t", []byte(body)))
		}

		received := make(chan *Message, len(expected))
		sub := testx.MustT(b.Connect(ctx, "t", "c", collect(received)))(t)
		defer sub.Close()
		require.Equal(t, expected, bodies(t, received, len(expected)))
	})

	t.Run("messages span windows in order", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t", TopicOptionBuckets(3)))
		tp := testx.MustT(b.lookup(TopicID("t")))(t)

		start := time.Now().Add(-time.Hour)
		var expected []string
		for i := range 30 {
			body := fmt.Sprintf("m%d", i)
			expected = append(expected, body)
			_ = testx.MustT(tp.append(start.Add(time.Duration(i)*7*time.Second), 0, []byte(body)))(t)
		}
		require.Greater(t, len(tp.windows), 10)

		received := make(chan *Message, len(expected))
		sub := testx.MustT(b.Connect(ctx, "t", "c", collect(received)))(t)
		defer sub.Close()
		require.Equal(t, expected, bodies(t, received, len(expected)))
	})

	t.Run("message ids address the message", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		tp := testx.MustT(b.lookup(TopicID("t")))(t)
		now := time.Now()
		id := testx.MustT(tp.append(now, 0, []byte("x")))(t)
		require.Equal(t, WindowID(now), id.Window())

		rec := testx.MustT(tp.readid(id))(t)
		require.Equal(t, []byte("x"), rec.Body)
		require.Equal(t, now.UnixNano(), rec.TsNs)

		received := make(chan *Message, 1)
		sub := testx.MustT(b.Connect(ctx, "t", "c", collect(received)))(t)
		defer sub.Close()
		m := testx.Receive(t, received, wait)
		require.Equal(t, id, m.ID)
		require.Equal(t, "t", m.Topic)
		require.Equal(t, now.UnixNano(), m.Ts.UnixNano())
		require.Equal(t, uint32(1), m.Attempts)
	})

	t.Run("timestamps are strictly increasing even when the clock is not", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		tp := testx.MustT(b.lookup(TopicID("t")))(t)
		now := time.Now()
		a := testx.MustT(tp.append(now, 0, []byte("a")))(t)
		c := testx.MustT(tp.append(now.Add(-time.Minute), 0, []byte("b")))(t)
		ra, rc := testx.MustT(tp.readid(a))(t), testx.MustT(tp.readid(c))(t)
		require.Greater(t, rc.TsNs, ra.TsNs)
		require.GreaterOrEqual(t, c.Window().Compare(a.Window()), 0)
	})

	t.Run("every channel receives every message", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		expected := sequence("m", 10)
		for _, body := range expected {
			require.NoError(t, b.Publish(ctx, "t", []byte(body)))
		}

		c1, c2 := make(chan *Message, 10), make(chan *Message, 10)
		s1 := testx.MustT(b.Connect(ctx, "t", "c1", collect(c1)))(t)
		defer s1.Close()
		s2 := testx.MustT(b.Connect(ctx, "t", "c2", collect(c2)))(t)
		defer s2.Close()

		require.Equal(t, expected, bodies(t, c1, 10))
		require.Equal(t, expected, bodies(t, c2, 10))
	})

	t.Run("subscriptions of a channel share its messages", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))

		received := make(chan *Message, 100)
		for range 3 {
			sub := testx.MustT(b.Connect(ctx, "t", "c", collect(received)))(t)
			defer sub.Close()
		}

		expected := sequence("m", 50)
		for _, body := range expected {
			require.NoError(t, b.Publish(ctx, "t", []byte(body)))
		}

		require.ElementsMatch(t, expected, bodies(t, received, len(expected)))
		testx.Nothing(t, received, 100*time.Millisecond)
	})

	t.Run("messages published after connecting are delivered", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		received := make(chan *Message, 1)
		sub := testx.MustT(b.Connect(ctx, "t", "c", collect(received)))(t)
		defer sub.Close()

		testx.Nothing(t, received, 50*time.Millisecond)
		require.NoError(t, b.Publish(ctx, "t", []byte("late")))
		require.Equal(t, "late", string(testx.Receive(t, received, wait).Body))
	})

	t.Run("failed messages are delivered again after the inflight timeout", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t", TopicOptionInflightTimeout(100*time.Millisecond)))
		require.NoError(t, b.Publish(ctx, "t", []byte("x")))

		attempts := make(chan *Message, 10)
		sub := testx.MustT(b.Connect(ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error {
			attempts <- m
			if m.Attempts < 3 {
				return errors.New("boom")
			}
			return nil
		})))(t)
		defer sub.Close()

		first := testx.Receive(t, attempts, wait)
		second := testx.Receive(t, attempts, wait)
		third := testx.Receive(t, attempts, wait)
		require.Equal(t, first.ID, second.ID)
		require.Equal(t, first.ID, third.ID)
		require.Equal(t, []uint32{1, 2, 3}, []uint32{first.Attempts, second.Attempts, third.Attempts})
		require.GreaterOrEqual(t, second.Ts.Sub(first.Ts), time.Duration(0))
		testx.Nothing(t, attempts, 300*time.Millisecond)
	})

	t.Run("delayed messages wait", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		received := make(chan *Message, 2)
		sub := testx.MustT(b.Connect(ctx, "t", "c", collect(received)))(t)
		defer sub.Close()

		published := time.Now()
		require.NoError(t, b.Publish(ctx, "t", []byte("delayed"), OptionDelay(300*time.Millisecond)))
		require.NoError(t, b.Publish(ctx, "t", []byte("now")))

		require.Equal(t, "now", string(testx.Receive(t, received, wait).Body))
		require.Equal(t, "delayed", string(testx.Receive(t, received, wait).Body))
		require.GreaterOrEqual(t, time.Since(published), 300*time.Millisecond)
	})

	t.Run("max in flight bounds concurrent handlers", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		for _, body := range sequence("m", 20) {
			require.NoError(t, b.Publish(ctx, "t", []byte(body)))
		}

		var (
			mu      sync.Mutex
			current int
			peak    int
		)
		done := make(chan *Message, 20)
		sub := testx.MustT(b.Connect(ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error {
			mu.Lock()
			current++
			peak = max(peak, current)
			mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			mu.Lock()
			current--
			mu.Unlock()
			done <- m
			return nil
		}), ConsumerOptionMaxInFlight(4)))(t)
		defer sub.Close()

		bodies(t, done, 20)
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, 4, peak)
	})

	t.Run("acknowledged messages are not delivered again", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t", TopicOptionInflightTimeout(50*time.Millisecond)))
		require.NoError(t, b.Publish(ctx, "t", []byte("x")))
		received := make(chan *Message, 2)
		sub := testx.MustT(b.Connect(ctx, "t", "c", collect(received)))(t)
		defer sub.Close()
		testx.Receive(t, received, wait)
		testx.Nothing(t, received, 200*time.Millisecond)

		c := testx.MustT(b.channel(TopicID("t"), "c"))(t)
		require.Equal(t, 0, c.depth())
	})
}

func TestBrokerRestart(t *testing.T) {
	ctx := t.Context()

	t.Run("channels resume where they left off", func(t *testing.T) {
		root := t.TempDir()
		b := testx.MustT(New(root))(t)
		require.NoError(t, b.Create(ctx, "t"))
		for _, body := range sequence("m", 5) {
			require.NoError(t, b.Publish(ctx, "t", []byte(body)))
		}

		received := make(chan *Message, 5)
		sub := testx.MustT(b.Connect(ctx, "t", "c", collect(received)))(t)
		require.Equal(t, sequence("m", 5), bodies(t, received, 5))
		require.NoError(t, sub.Close())
		require.NoError(t, b.Close())

		b = testx.MustT(New(root))(t)
		defer b.Close()
		require.NoError(t, b.Publish(ctx, "t", []byte("after")))
		sub = testx.MustT(b.Connect(ctx, "t", "c", collect(received)))(t)
		defer sub.Close()
		require.Equal(t, "after", string(testx.Receive(t, received, wait).Body))
		testx.Nothing(t, received, 100*time.Millisecond)
	})

	t.Run("unacknowledged messages are delivered again", func(t *testing.T) {
		root := t.TempDir()
		b := testx.MustT(New(root))(t)
		require.NoError(t, b.Create(ctx, "t", TopicOptionInflightTimeout(time.Hour)))
		require.NoError(t, b.Publish(ctx, "t", []byte("acked")))
		require.NoError(t, b.Publish(ctx, "t", []byte("unacked")))
		require.NoError(t, b.Publish(ctx, "t", []byte("delayed"), OptionDelay(200*time.Millisecond)))

		received := make(chan *Message, 5)
		sub := testx.MustT(b.Connect(ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error {
			received <- m
			if string(m.Body) == "unacked" {
				return errors.New("boom")
			}
			return nil
		})))(t)
		require.Equal(t, []string{"acked", "unacked"}, bodies(t, received, 2))
		require.NoError(t, sub.Close())
		require.NoError(t, b.Close())

		b = testx.MustT(New(root))(t)
		defer b.Close()
		sub = testx.MustT(b.Connect(ctx, "t", "c", collect(received)))(t)
		defer sub.Close()

		m := testx.Receive(t, received, wait)
		require.Equal(t, "unacked", string(m.Body))
		require.Equal(t, uint32(2), m.Attempts)
		m = testx.Receive(t, received, wait)
		require.Equal(t, "delayed", string(m.Body))
		require.Equal(t, uint32(1), m.Attempts)
		testx.Nothing(t, received, 100*time.Millisecond)
	})
}
