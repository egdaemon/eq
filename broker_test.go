package egq

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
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
		err := b.Connect(ctx, "missing", "c", collect(nil))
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
		err := b.Connect(ctx, "t", "", collect(nil))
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

		received := make(chan *Message, 1)
		sub := subscribe(t, b.Connect, ctx, "t", "c", collect(received))
		testx.Receive(t, received, wait)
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
		sub := subscribe(t, b.Connect, ctx, "old", "c", collect(received))
		require.Equal(t, []string{"1"}, bodies(t, received, 1))
		require.Equal(t, []string{"2"}, bodies(t, received, 1))
		require.NoError(t, b.Publish(ctx, "old", []byte("3")))
		require.Equal(t, []string{"3"}, bodies(t, received, 1))
		require.NoError(t, sub.Close())

		require.NoError(t, b.Publish(ctx, "old", []byte("4")))
		require.NoError(t, b.Replace(ctx, "old", "new", TopicOptionBuckets(2)))
		require.ErrorIs(t, b.Publish(ctx, "old", []byte("x")), ErrNotFound)
		require.NoError(t, b.Publish(ctx, "new", []byte("5")))

		sub = subscribe(t, b.Connect, ctx, "new", "c", collect(received))
		defer sub.Close()
		require.Equal(t, []string{"4", "5"}, bodies(t, received, 2))
		require.Equal(t, uint32(2), testx.MustT(b.lookup(TopicID("new")))(t).options.Buckets)
	})

	t.Run("replace ends subscriptions to the old topic", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		require.NoError(t, b.Publish(ctx, "t", []byte("live")))
		received := make(chan *Message, 1)
		sub := subscribe(t, b.Connect, ctx, "t", "c", collect(received))
		testx.Receive(t, received, wait)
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
		sub := subscribe(t, b.Connect, ctx, "t", "c", collect(received))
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
		sub := subscribe(t, b.Connect, ctx, "t", "c", collect(received))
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
		require.Equal(t, []byte("x"), rec.body)
		require.Equal(t, now.UnixNano(), rec.ts)

		received := make(chan *Message, 1)
		sub := subscribe(t, b.Connect, ctx, "t", "c", collect(received))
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
		require.Greater(t, rc.ts, ra.ts)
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
		s1 := subscribe(t, b.Connect, ctx, "t", "c1", collect(c1))
		defer s1.Close()
		s2 := subscribe(t, b.Connect, ctx, "t", "c2", collect(c2))
		defer s2.Close()

		require.Equal(t, expected, bodies(t, c1, 10))
		require.Equal(t, expected, bodies(t, c2, 10))
	})

	t.Run("a publish wakes every idle channel", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))

		const channels = 50
		received := make(chan *Message, channels*2)
		for i := range channels {
			sub := subscribe(t, b.Connect, ctx, "t", fmt.Sprintf("c%d", i), collect(received))
			defer sub.Close()
		}

		for _, body := range []string{"first", "second"} {
			// let every subscription go idle before publishing.
			time.Sleep(20 * time.Millisecond)
			require.NoError(t, b.Publish(ctx, "t", []byte(body)))
			for range channels {
				require.Equal(t, body, string(testx.Receive(t, received, wait).Body))
			}
		}
		testx.Nothing(t, received, 50*time.Millisecond)
	})

	t.Run("subscriptions of a channel share its messages", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))

		received := make(chan *Message, 100)
		for range 3 {
			sub := subscribe(t, b.Connect, ctx, "t", "c", collect(received))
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
		sub := subscribe(t, b.Connect, ctx, "t", "c", collect(received))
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
		sub := subscribe(t, b.Connect, ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error {
			attempts <- m
			if m.Attempts < 3 {
				return errors.New("boom")
			}
			return nil
		}))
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
		sub := subscribe(t, b.Connect, ctx, "t", "c", collect(received))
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
		sub := subscribe(t, b.Connect, ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error {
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
		}), ConsumerOptionMaxInFlight(4))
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
		sub := subscribe(t, b.Connect, ctx, "t", "c", collect(received))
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
		sub := subscribe(t, b.Connect, ctx, "t", "c", collect(received))
		require.Equal(t, sequence("m", 5), bodies(t, received, 5))
		require.NoError(t, sub.Close())
		require.NoError(t, b.Close())

		b = testx.MustT(New(root))(t)
		defer b.Close()
		require.NoError(t, b.Publish(ctx, "t", []byte("after")))
		sub = subscribe(t, b.Connect, ctx, "t", "c", collect(received))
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
		sub := subscribe(t, b.Connect, ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error {
			received <- m
			if string(m.Body) == "unacked" {
				return errors.New("boom")
			}
			return nil
		}))
		require.Equal(t, []string{"acked", "unacked"}, bodies(t, received, 2))
		require.NoError(t, sub.Close())
		require.NoError(t, b.Close())

		b = testx.MustT(New(root))(t)
		defer b.Close()
		sub = subscribe(t, b.Connect, ctx, "t", "c", collect(received))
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

func TestBrokerSync(t *testing.T) {
	ctx := t.Context()

	syncs := func(t *testing.T, b *Broker, name string) uint64 {
		tp := testx.MustT(b.lookup(TopicID(name)))(t)
		tp.mu.Lock()
		defer tp.mu.Unlock()
		return tp.syncs
	}

	publish := func(t *testing.T, b *Broker, name string, n int) {
		for _, body := range sequence("m", n) {
			require.NoError(t, b.Publish(ctx, name, []byte(body)))
		}
	}

	t.Run("every message by default", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		publish(t, b, "t", 5)
		require.Equal(t, uint64(5), syncs(t, b, "t"))
	})

	t.Run("each log every n messages", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t", TopicOptionSyncEvery(3), TopicOptionBuckets(4)))
		tp := testx.MustT(b.lookup(TopicID("t")))(t)

		// well inside a window so every message shares it.
		now := time.Now().Truncate(Window).Add(time.Second)
		perbucket := map[uint8]int{}
		for i := range 40 {
			id := testx.MustT(tp.append(now.Add(time.Duration(i)), 0, []byte("x")))(t)
			require.Equal(t, WindowID(now), id.Window(), "messages must share a window")
			perbucket[id.Bucket()]++
		}
		require.Greater(t, len(perbucket), 1, "messages must be spread across buckets")

		var expected uint64
		for bucket, n := range perbucket {
			expected += uint64(n / 3)
			require.Equal(t, uint32(n%3), tp.writers[bucket].unsynced)
		}
		require.Equal(t, expected, syncs(t, b, "t"))
	})

	t.Run("never", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t", TopicOptionSyncEvery(SyncNever)))
		publish(t, b, "t", 50)
		tp := testx.MustT(b.lookup(TopicID("t")))(t)
		require.NoError(t, tp.close())
		require.Zero(t, tp.syncs)
	})

	t.Run("each log with pending messages is synced on close", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t", TopicOptionSyncEvery(100), TopicOptionBuckets(4)))
		publish(t, b, "t", 20)
		tp := testx.MustT(b.lookup(TopicID("t")))(t)
		require.Zero(t, tp.syncs)
		var logs uint64
		for _, w := range tp.writers {
			if w != nil && w.unsynced > 0 {
				logs++
			}
		}
		require.Greater(t, logs, uint64(1))
		require.NoError(t, tp.close())
		require.Equal(t, logs, tp.syncs)
		require.Empty(t, tp.writers)
	})

	t.Run("logs of a completed window are synced", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t", TopicOptionSyncEvery(100), TopicOptionBuckets(1)))
		tp := testx.MustT(b.lookup(TopicID("t")))(t)
		start := time.Now().Add(-time.Hour)
		_ = testx.MustT(tp.append(start, 0, []byte("a")))(t)
		_ = testx.MustT(tp.append(start.Add(Window), 0, []byte("b")))(t)
		require.Equal(t, uint64(1), syncs(t, b, "t"))
	})

	t.Run("option survives a restart and is normalized", func(t *testing.T) {
		root := t.TempDir()
		b := testx.MustT(New(root))(t)
		require.NoError(t, b.Create(ctx, "a", TopicOptionSyncEvery(7)))
		require.NoError(t, b.Create(ctx, "b", TopicOptionSyncEvery(0)))
		require.NoError(t, b.Close())

		b = testx.MustT(New(root))(t)
		defer b.Close()
		require.Equal(t, uint32(7), testx.MustT(b.lookup(TopicID("a")))(t).options.SyncEvery)
		require.Equal(t, uint32(DefaultSyncEvery), testx.MustT(b.lookup(TopicID("b")))(t).options.SyncEvery)
	})

	t.Run("channels recover when unsynced messages are lost", func(t *testing.T) {
		root := t.TempDir()
		b := testx.MustT(New(root))(t)
		require.NoError(t, b.Create(ctx, "t", TopicOptionSyncEvery(SyncNever), TopicOptionBuckets(1), TopicOptionInflightTimeout(time.Hour)))
		publish(t, b, "t", 4)

		// m0 and m1 are acknowledged, m2 is in flight, m3 has been read.
		received := make(chan *Message, 4)
		sub := subscribe(t, b.Connect, ctx, "t", "c", HandlerFunc(func(ctx context.Context, m *Message) error {
			received <- m
			if string(m.Body) == "m2" {
				return errors.New("boom")
			}
			return nil
		}), ConsumerOptionMaxInFlight(4))
		require.ElementsMatch(t, sequence("m", 4), bodies(t, received, 4))
		require.NoError(t, sub.Close())

		tp := testx.MustT(b.lookup(TopicID("t")))(t)
		head, _ := tp.head()
		k := segkey{window: head}
		path := segpath(tp.dir, k)
		require.NoError(t, b.Close())

		// the operating system crashed and only m0 and m1 made it to disk.
		var keep int64
		f := testx.MustT(os.Open(path))(t)
		for range 2 {
			_, n, err := readrecord(f, keep)
			require.NoError(t, err)
			keep += n
		}
		require.NoError(t, f.Close())
		require.NoError(t, os.Truncate(path, keep))

		b = testx.MustT(New(root))(t)
		defer b.Close()
		after1 := testx.MustT(b.lookup(TopicID("t")))(t)
		id1 := testx.MustT(after1.append(time.Now(), 0, []byte("after-1")))(t)
		require.Equal(t, keep, id1.Offset(), "new messages are written where the recovered log ends")
		require.NoError(t, b.Publish(ctx, "t", []byte("after-2")))

		sub = subscribe(t, b.Connect, ctx, "t", "c", collect(received))
		defer sub.Close()
		for _, expected := range []string{"after-1", "after-2"} {
			m := testx.Receive(t, received, wait)
			require.Equal(t, expected, string(m.Body))
			require.Equal(t, uint32(1), m.Attempts)
		}
		testx.Nothing(t, received, 100*time.Millisecond)
		select {
		case <-sub.Done():
			require.FailNow(t, "subscription ended", "%v", sub.Err())
		default:
		}
	})
}

func TestBrokerPublishAllocations(t *testing.T) {
	if testing.CoverMode() != "" || raceenabled {
		t.Skip("instrumentation allocates")
	}

	ctx := t.Context()
	b := newbroker(t)
	require.NoError(t, b.Create(ctx, "t", TopicOptionSyncEvery(SyncNever)))
	body := make([]byte, 1<<10)

	require.Zero(t, testing.AllocsPerRun(1000, func() {
		require.NoError(t, b.Publish(ctx, "t", body))
	}))

	require.Zero(t, testing.AllocsPerRun(1000, func() {
		require.NoError(t, b.Publish(ctx, "t", body, OptionDelay(time.Second)))
	}), "with options")
}

type failingreader struct{}

func (failingreader) Read([]byte) (int, error) { return 0, errors.New("read failed") }

func TestBrokerPublishReader(t *testing.T) {
	ctx := t.Context()

	t.Run("bodies are read from any reader", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))

		large := bytes.Repeat([]byte("0123456789"), 100_000)
		require.NoError(t, b.PublishFrom(ctx, "t", strings.NewReader("string")))
		require.NoError(t, b.PublishFrom(ctx, "t", bytes.NewBufferString("buffer")))
		require.NoError(t, b.PublishFrom(ctx, "t", iotest.OneByteReader(strings.NewReader("one byte at a time"))))
		require.NoError(t, b.PublishFrom(ctx, "t", iotest.DataErrReader(strings.NewReader("data with eof"))))
		require.NoError(t, b.PublishFrom(ctx, "t", bytes.NewReader(nil)))
		require.NoError(t, b.PublishFrom(ctx, "t", bytes.NewReader(large)))

		received := make(chan *Message, 6)
		sub := subscribe(t, b.Connect, ctx, "t", "c", collect(received))
		defer sub.Close()

		for _, expected := range []string{"string", "buffer", "one byte at a time", "data with eof", ""} {
			require.Equal(t, expected, string(testx.Receive(t, received, wait).Body))
		}
		require.Equal(t, large, testx.Receive(t, received, wait).Body)
	})

	t.Run("read errors publish nothing", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		require.ErrorContains(t, b.PublishFrom(ctx, "t", io.MultiReader(strings.NewReader("partial"), failingreader{})), "read failed")
		require.ErrorIs(t, b.PublishFrom(ctx, "t", iotest.TimeoutReader(strings.NewReader("x"))), iotest.ErrTimeout)

		tp := testx.MustT(b.lookup(TopicID("t")))(t)
		_, ok := tp.head()
		require.False(t, ok, "nothing was appended")
	})

	t.Run("bodies larger than the maximum are rejected", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		err := b.PublishFrom(ctx, "t", io.LimitReader(zeros{}, MaxBody+1))
		require.ErrorIs(t, err, ErrInvalid)
		require.NoError(t, b.PublishFrom(ctx, "t", io.LimitReader(zeros{}, MaxBody)), "the maximum itself is accepted")
	})

	t.Run("pooled buffers don't leak between publishes", func(t *testing.T) {
		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t"))
		expected := sequence("m", 50)
		for _, body := range expected {
			require.NoError(t, b.PublishFrom(ctx, "t", strings.NewReader(body)))
		}

		received := make(chan *Message, len(expected))
		sub := subscribe(t, b.Connect, ctx, "t", "c", collect(received))
		defer sub.Close()
		require.Equal(t, expected, bodies(t, received, len(expected)))
	})

	t.Run("publishing from a reader allocates nothing", func(t *testing.T) {
		if testing.CoverMode() != "" || raceenabled {
			t.Skip("instrumentation allocates")
		}

		b := newbroker(t)
		require.NoError(t, b.Create(ctx, "t", TopicOptionSyncEvery(SyncNever)))
		body := make([]byte, 1<<10)
		r := bytes.NewReader(body)
		require.Zero(t, testing.AllocsPerRun(1000, func() {
			r.Reset(body)
			require.NoError(t, b.PublishFrom(ctx, "t", r))
		}))
	})
}

// zeros is an endless reader of zeros.
type zeros struct{}

func (zeros) Read(b []byte) (int, error) {
	clear(b)
	return len(b), nil
}
