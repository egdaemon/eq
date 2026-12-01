package egq

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/egdaemon/eg/egq/egqpb"
	"github.com/egdaemon/eg/egq/internal/testx"
	"github.com/stretchr/testify/require"
)

func TestRecord(t *testing.T) {
	t.Run("round trip", func(t *testing.T) {
		encoded := testx.MustT(encoderecord(&egqpb.Record{TsNs: 10, DelayNs: 20, Body: []byte("hello")}))(t)
		rec, n, err := readrecord(bytes.NewReader(encoded), 0)
		require.NoError(t, err)
		require.Equal(t, int64(len(encoded)), n)
		require.Equal(t, int64(10), rec.TsNs)
		require.Equal(t, int64(20), rec.DelayNs)
		require.Equal(t, []byte("hello"), rec.Body)
	})

	t.Run("detects corruption", func(t *testing.T) {
		encoded := testx.MustT(encoderecord(&egqpb.Record{TsNs: 10, Body: []byte("hello")}))(t)
		encoded[len(encoded)-1] ^= 0xff
		_, _, err := readrecord(bytes.NewReader(encoded), 0)
		require.ErrorIs(t, err, ErrCorrupt)
	})

	t.Run("detects a torn record", func(t *testing.T) {
		encoded := testx.MustT(encoderecord(&egqpb.Record{TsNs: 10, Body: []byte("hello")}))(t)
		_, _, err := readrecord(bytes.NewReader(encoded[:len(encoded)-2]), 0)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})

	t.Run("rejects an absurd length", func(t *testing.T) {
		_, _, err := readrecord(bytes.NewReader([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0}), 0)
		require.ErrorIs(t, err, ErrCorrupt)
	})
}

func TestRecoverLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "1.0.log")
	var valid []byte
	for i := range 3 {
		valid = append(valid, testx.MustT(encoderecord(&egqpb.Record{TsNs: int64(i + 1), Body: []byte("body")}))(t)...)
	}
	torn := testx.MustT(encoderecord(&egqpb.Record{TsNs: 4, Body: []byte("torn")}))(t)
	require.NoError(t, os.WriteFile(path, append(valid, torn[:5]...), 0o600))

	size, last, err := recoverlog(path)
	require.NoError(t, err)
	require.Equal(t, int64(len(valid)), size)
	require.Equal(t, int64(3), last)
	require.Equal(t, valid, testx.MustT(os.ReadFile(path))(t))
}

func TestSegmentName(t *testing.T) {
	k := segkey{window: WindowID(time.Now()).windowms(), bucket: 7}
	parsed, ok := parsesegname(filepath.Base(segpath("dir", k)))
	require.True(t, ok)
	require.Equal(t, k, parsed)

	for _, name := range []string{"1.log", "a.1.log", "1.a.log", "1.256.log", "1.1.txt"} {
		_, ok := parsesegname(name)
		require.False(t, ok, name)
	}
}

func TestTopicRecovery(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()

	b := testx.MustT(New(root))(t)
	require.NoError(t, b.Create(ctx, "t", TopicOptionBuckets(1)))
	require.NoError(t, b.Publish(ctx, "t", []byte("1")))
	require.NoError(t, b.Publish(ctx, "t", []byte("2")))
	tp := testx.MustT(b.lookup(TopicID("t")))(t)
	head, _ := tp.head()
	path := segpath(tp.dir, segkey{window: head})
	require.NoError(t, b.Close())

	// simulate a crash part way through an append.
	f := testx.MustT(os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0))(t)
	_ = testx.MustT(f.Write([]byte{0, 0, 0, 9, 1, 2}))(t)
	require.NoError(t, f.Close())

	b = testx.MustT(New(root))(t)
	defer b.Close()
	require.NoError(t, b.Publish(ctx, "t", []byte("3")))

	received := make(chan *Message, 10)
	sub := testx.MustT(b.Connect(ctx, "t", "c", collect(received)))(t)
	defer sub.Close()

	for _, expected := range []string{"1", "2", "3"} {
		require.Equal(t, expected, string(testx.Receive(t, received, 5*time.Second).Body))
	}
}
