package egq

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/egdaemon/eg/egq/egqpb"
	"github.com/egdaemon/eg/egq/internal/testx"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestRecord(t *testing.T) {
	t.Run("round trip", func(t *testing.T) {
		encoded := testx.MustT(encoderecord(record{ts: 10, delay: 20, body: []byte("hello")}))(t)
		rec, n, err := readrecord(bytes.NewReader(encoded), 0)
		require.NoError(t, err)
		require.Equal(t, int64(len(encoded)), n)
		require.Equal(t, int64(10), rec.ts)
		require.Equal(t, int64(20), rec.delay)
		require.Equal(t, []byte("hello"), rec.body)
	})

	t.Run("detects corruption", func(t *testing.T) {
		encoded := testx.MustT(encoderecord(record{ts: 10, body: []byte("hello")}))(t)
		encoded[len(encoded)-1] ^= 0xff
		_, _, err := readrecord(bytes.NewReader(encoded), 0)
		require.ErrorIs(t, err, ErrCorrupt)
	})

	t.Run("detects a torn record", func(t *testing.T) {
		encoded := testx.MustT(encoderecord(record{ts: 10, body: []byte("hello")}))(t)
		_, _, err := readrecord(bytes.NewReader(encoded[:len(encoded)-2]), 0)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})

	t.Run("rejects an absurd length", func(t *testing.T) {
		_, _, err := readrecord(bytes.NewReader([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0}), 0)
		require.ErrorIs(t, err, ErrCorrupt)
	})
}

func TestRecordLayout(t *testing.T) {
	t.Run("metadata is protobuf compatible", func(t *testing.T) {
		for _, r := range []record{{}, {ts: 1}, {delay: 2}, {ts: time.Now().UnixNano(), delay: int64(time.Hour)}, {ts: -1, delay: -5}} {
			expected := testx.MustT(proto.Marshal(&egqpb.RecordMeta{TsNs: r.ts, DelayNs: r.delay}))(t)
			require.True(t, bytes.Equal(expected, appendmeta(nil, r)), "%v", r)

			var decoded record
			require.NoError(t, decodemeta(expected, &decoded))
			require.Equal(t, r, decoded)
		}
	})

	t.Run("unknown metadata fields are skipped", func(t *testing.T) {
		meta := appendmeta(nil, record{ts: 3, delay: 4})
		meta = protowire.AppendTag(meta, 99, protowire.BytesType)
		meta = protowire.AppendBytes(meta, []byte("future"))
		meta = protowire.AppendTag(meta, 100, protowire.VarintType)
		meta = protowire.AppendVarint(meta, 7)

		var decoded record
		require.NoError(t, decodemeta(meta, &decoded))
		require.Equal(t, record{ts: 3, delay: 4}, decoded)
	})

	t.Run("malformed metadata is corrupt", func(t *testing.T) {
		var decoded record
		require.Error(t, decodemeta([]byte{0x08}, &decoded))
	})

	t.Run("body is stored raw after the metadata", func(t *testing.T) {
		body := []byte("raw body")
		encoded := testx.MustT(encoderecord(record{ts: 1, body: body}))(t)
		require.True(t, bytes.HasSuffix(encoded, body))
		meta := int(binary.BigEndian.Uint16(encoded[recordHeader : recordHeader+metaHeader]))
		require.Equal(t, body, encoded[recordHeader+metaHeader+meta:])
	})

	t.Run("read body aliases the read buffer", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "1.0.log")
		f := testx.MustT(os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600))(t)
		defer f.Close()

		r1, r2 := record{ts: 1, body: []byte("first")}, record{ts: 2, delay: 9, body: bytes.Repeat([]byte("x"), 70000)}
		var scratch []byte
		n1 := testx.MustT(writerecord(f, 0, r1, &scratch))(t)
		n2 := testx.MustT(writerecord(f, n1, r2, &scratch))(t)
		require.Equal(t, n1+n2, testx.MustT(f.Stat())(t).Size())

		got, size, err := readrecord(f, n1)
		require.NoError(t, err)
		require.Equal(t, n2, size)
		require.Equal(t, r2, got)
		require.Equal(t, cap(got.body), len(got.body), "the body is the tail of the read buffer")
	})

	t.Run("empty body", func(t *testing.T) {
		encoded := testx.MustT(encoderecord(record{ts: 1}))(t)
		got, _, err := readrecord(bytes.NewReader(encoded), 0)
		require.NoError(t, err)
		require.Empty(t, got.body)
	})

	t.Run("metadata length beyond the record is corrupt", func(t *testing.T) {
		encoded := testx.MustT(encoderecord(record{ts: 1, body: []byte("b")}))(t)
		binary.BigEndian.PutUint16(encoded[recordHeader:], 0xffff)
		binary.BigEndian.PutUint32(encoded[4:8], crc32.Checksum(encoded[recordHeader:], crctable))
		_, _, err := readrecord(bytes.NewReader(encoded), 0)
		require.ErrorIs(t, err, ErrCorrupt)
	})
}

func TestRecoverLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "1.0.log")
	var valid []byte
	for i := range 3 {
		valid = append(valid, testx.MustT(encoderecord(record{ts: int64(i + 1), body: []byte("body")}))(t)...)
	}
	torn := testx.MustT(encoderecord(record{ts: 4, body: []byte("torn")}))(t)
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
	require.NoError(t, b.PublishBytes(ctx, "t", []byte("1")))
	require.NoError(t, b.PublishBytes(ctx, "t", []byte("2")))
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
	require.NoError(t, b.PublishBytes(ctx, "t", []byte("3")))

	received := make(chan *Message, 10)
	sub := testx.MustT(b.Connect(ctx, "t", "c", collect(received)))(t)
	defer sub.Close()

	for _, expected := range []string{"1", "2", "3"} {
		require.Equal(t, expected, string(testx.Receive(t, received, 5*time.Second).Body))
	}
}
