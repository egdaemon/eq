package egq

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestID(t *testing.T) {
	ts := time.Date(2026, 12, 1, 10, 0, 7, 123456789, time.UTC)

	t.Run("window id is a uuidv7 at the start of the window", func(t *testing.T) {
		w := WindowID(ts)
		require.Equal(t, time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), w.Timestamp())
		require.Equal(t, byte(7), w[6]>>4)
		require.Equal(t, byte(0b10), w[8]>>6)
		require.Equal(t, uint8(0), w.Bucket())
		require.Equal(t, int64(0), w.Offset())
		require.Equal(t, WindowID(ts.Add(7*time.Second)), w)
		require.NotEqual(t, WindowID(ts.Add(8*time.Second)), w)
	})

	t.Run("bucket and offset round trip", func(t *testing.T) {
		w := WindowID(ts)
		for _, c := range []struct {
			bucket uint8
			offset int64
		}{{0, 0}, {1, 1}, {255, 0}, {0, 1<<54 - 1}, {255, 1<<54 - 1}, {17, 4096}} {
			id := NewID(w, c.bucket, c.offset)
			require.Equal(t, c.bucket, id.Bucket())
			require.Equal(t, c.offset, id.Offset())
			require.Equal(t, w, id.Window())
			require.Equal(t, w.Timestamp(), id.Timestamp())
			require.Equal(t, byte(0b10), id[8]>>6, "variant must be preserved")
			require.Equal(t, byte(7), id[6]>>4, "version must be preserved")
		}
	})

	t.Run("new id ignores the bucket and offset of the given window", func(t *testing.T) {
		w := WindowID(ts)
		require.Equal(t, NewID(w, 3, 10), NewID(NewID(w, 9, 99), 3, 10))
	})

	t.Run("ordered by window then bucket then offset", func(t *testing.T) {
		w1, w2 := WindowID(ts), WindowID(ts.Add(Window))
		require.Equal(t, -1, NewID(w1, 0, 10).Compare(NewID(w1, 0, 11)))
		require.Equal(t, -1, NewID(w1, 0, 1<<54-1).Compare(NewID(w1, 1, 0)))
		require.Equal(t, -1, NewID(w1, 255, 1<<54-1).Compare(NewID(w2, 0, 0)))
		require.Equal(t, -1, ID{}.Compare(w1))
	})

	t.Run("bytes round trip", func(t *testing.T) {
		id := NewID(WindowID(ts), 4, 128)
		require.Equal(t, id, IDFromBytes(id.Bytes()))
		require.Nil(t, ID{}.Bytes())
		require.Equal(t, ID{}, IDFromBytes(nil))
		require.Equal(t, ID{}, IDFromBytes([]byte{1, 2, 3}))
	})

	t.Run("string is the uuid form", func(t *testing.T) {
		id := NewID(WindowID(ts), 4, 128)
		require.Equal(t, id.UUID().String(), id.String())
		require.Len(t, id.String(), 36)
	})
}

func TestShortID(t *testing.T) {
	ts := time.Date(2026, 12, 1, 10, 0, 7, 0, time.UTC)

	t.Run("stable within a window", func(t *testing.T) {
		require.Equal(t, ShortID(WindowID(ts)), ShortID(NewID(WindowID(ts), 9, 1024)))
	})

	t.Run("differs between windows", func(t *testing.T) {
		require.NotEqual(t, ShortID(WindowID(ts)), ShortID(WindowID(ts.Add(Window))))
	})

	t.Run("filesystem safe", func(t *testing.T) {
		require.Regexp(t, `^[A-Z2-7]+$`, ShortID(WindowID(ts)))
	})
}

func TestEncodedID(t *testing.T) {
	for _, raw := range []string{"a", "topic/with/slashes", "ünïcode", "../escape"} {
		encoded := EncodedID(raw)
		require.Regexp(t, `^[A-Z2-7]+$`, encoded)
		decoded, err := DecodeID(encoded)
		require.NoError(t, err)
		require.Equal(t, raw, decoded)
	}
}

func TestTopicID(t *testing.T) {
	require.Equal(t, TopicID("a"), TopicID("a"))
	require.NotEqual(t, TopicID("a"), TopicID("b"))
}
