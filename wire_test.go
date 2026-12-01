package egq

import (
	"bytes"
	"testing"
	"time"

	"github.com/egdaemon/eg/egq/egqpb"
	"github.com/egdaemon/eg/egq/internal/testx"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestWireOptions(t *testing.T) {
	t.Run("publish options are protobuf compatible", func(t *testing.T) {
		for _, delay := range []time.Duration{0, 1, time.Hour, -time.Second} {
			expected := testx.MustT(proto.Marshal(&egqpb.PublishOptions{DelayNs: int64(delay)}))(t)
			require.True(t, bytes.Equal(expected, appendpublishoptions(nil, delay)), "%v", delay)
			require.Equal(t, delay, testx.MustT(decodepublishoptions(expected))(t))
		}
	})

	t.Run("delivery is protobuf compatible", func(t *testing.T) {
		for _, c := range []struct {
			ts       int64
			attempts uint32
		}{{0, 0}, {1, 1}, {time.Now().UnixNano(), 7}, {-5, 1<<32 - 1}} {
			expected := testx.MustT(proto.Marshal(&egqpb.Delivery{TsNs: c.ts, Attempts: c.attempts}))(t)
			require.True(t, bytes.Equal(expected, appenddelivery(nil, c.ts, c.attempts)), "%v", c)

			ts, attempts, err := decodedelivery(expected)
			require.NoError(t, err)
			require.Equal(t, c.ts, ts)
			require.Equal(t, c.attempts, attempts)
		}
	})

	t.Run("unknown fields are skipped", func(t *testing.T) {
		b := protowire.AppendTag(nil, 9, protowire.BytesType)
		b = protowire.AppendBytes(b, []byte("future"))
		b = appenddelivery(b, 3, 4)
		b = protowire.AppendTag(b, 10, protowire.VarintType)
		b = protowire.AppendVarint(b, 99)

		ts, attempts, err := decodedelivery(b)
		require.NoError(t, err)
		require.Equal(t, int64(3), ts)
		require.Equal(t, uint32(4), attempts)
	})

	t.Run("malformed options are invalid", func(t *testing.T) {
		_, err := decodepublishoptions([]byte{0x08})
		require.ErrorIs(t, err, ErrInvalid)
		_, _, err = decodedelivery([]byte{0xff})
		require.ErrorIs(t, err, ErrInvalid)
	})
}
