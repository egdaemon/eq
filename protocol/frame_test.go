package protocol_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"

	"github.com/egdaemon/eg/egq/protocol"
	"github.com/stretchr/testify/require"
)

func id(b byte) (v [16]byte) {
	for i := range v {
		v[i] = b + byte(i)
	}
	return v
}

func TestRoundTrip(t *testing.T) {
	frames := []protocol.Frame{
		&protocol.Pub{Topic: id(1), Options: []byte{1, 2}, Body: []byte("body")},
		&protocol.Pub{Topic: id(1)},
		&protocol.Sub{Pattern: id(2), Options: []byte("opts")},
		&protocol.Msg{ID: id(3), Topic: id(4), Body: []byte("message"), Options: []byte{9}},
		&protocol.Ack{ID: id(5)},
		&protocol.Create{Topic: "topic", Options: []byte{1}},
		&protocol.Delete{Topic: "topic"},
		&protocol.Replace{Old: "old", New: "new", Options: []byte{2}},
		&protocol.OK{Payload: []byte("id")},
		&protocol.OK{},
		&protocol.Err{Code: 7, Message: "boom"},
	}

	var buf bytes.Buffer
	for _, f := range frames {
		require.NoError(t, protocol.Write(&buf, f))
	}

	r := protocol.NewReader(&buf)
	for _, expected := range frames {
		f, err := r.Read()
		require.NoError(t, err)
		require.Equal(t, expected.Opcode(), f.Opcode())
		normalize(expected)
		normalize(f)
		require.Equal(t, expected, f)
	}

	_, err := r.Read()
	require.ErrorIs(t, err, io.EOF)
}

// normalize empty byte slices so decoded and encoded frames compare equal.
func normalize(f protocol.Frame) {
	fix := func(b *[]byte) {
		if len(*b) == 0 {
			*b = nil
		}
	}
	switch v := f.(type) {
	case *protocol.Pub:
		fix(&v.Options)
		fix(&v.Body)
	case *protocol.Sub:
		fix(&v.Options)
	case *protocol.Msg:
		fix(&v.Options)
		fix(&v.Body)
	case *protocol.Create:
		fix(&v.Options)
	case *protocol.Replace:
		fix(&v.Options)
	case *protocol.OK:
		fix(&v.Payload)
	}
}

func TestLayout(t *testing.T) {
	t.Run("header", func(t *testing.T) {
		b, err := protocol.Encode(&protocol.Ack{ID: id(1)})
		require.NoError(t, err)
		require.Equal(t, byte(protocol.OpAck), b[0])
		require.Equal(t, uint32(16), binary.BigEndian.Uint32(b[1:5]))
		require.Len(t, b, 21)
	})

	t.Run("pub matches the specification", func(t *testing.T) {
		b, err := protocol.Encode(&protocol.Pub{Topic: id(0), Options: []byte{0xaa}, Body: []byte("xy")})
		require.NoError(t, err)
		expected := []byte{byte(protocol.OpPub), 0, 0, 0, 25}
		topic := id(0)
		expected = append(expected, topic[:]...)
		expected = append(expected, 0, 1, 0xaa)
		expected = append(expected, 0, 0, 0, 2, 'x', 'y')
		require.Equal(t, expected, b)
	})

	t.Run("create matches the specification", func(t *testing.T) {
		b, err := protocol.Encode(&protocol.Create{Topic: "ab"})
		require.NoError(t, err)
		require.Equal(t, []byte{byte(protocol.OpCreate), 0, 0, 0, 6, 0, 2, 'a', 'b', 0, 0}, b)
	})
}

func TestMalformed(t *testing.T) {
	t.Run("truncated payload", func(t *testing.T) {
		b, err := protocol.Encode(&protocol.Pub{Topic: id(1), Body: []byte("body")})
		require.NoError(t, err)
		_, err = protocol.NewReader(bytes.NewReader(b[:len(b)-1])).Read()
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})

	t.Run("truncated header", func(t *testing.T) {
		_, err := protocol.NewReader(bytes.NewReader([]byte{1, 0})).Read()
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})

	t.Run("field lengths exceeding the payload", func(t *testing.T) {
		_, err := protocol.Decode(protocol.OpDelete, []byte{0, 10, 'a'})
		require.ErrorIs(t, err, protocol.ErrMalformed)
	})

	t.Run("trailing bytes", func(t *testing.T) {
		_, err := protocol.Decode(protocol.OpDelete, []byte{0, 1, 'a', 'b'})
		require.ErrorIs(t, err, protocol.ErrMalformed)
	})

	t.Run("short fixed fields", func(t *testing.T) {
		_, err := protocol.Decode(protocol.OpAck, []byte{1, 2, 3})
		require.ErrorIs(t, err, protocol.ErrMalformed)
	})

	t.Run("unknown opcode", func(t *testing.T) {
		_, err := protocol.NewReader(bytes.NewReader([]byte{0xff, 0, 0, 0, 0})).Read()
		require.ErrorIs(t, err, protocol.ErrUnknownOpcode)
	})

	t.Run("oversized frame is rejected before reading the payload", func(t *testing.T) {
		_, err := protocol.NewReader(bytes.NewReader([]byte{byte(protocol.OpPub), 0, 0, 1, 0})).Limit(255).Read()
		require.ErrorIs(t, err, protocol.ErrTooLarge)
	})

	t.Run("oversized short field fails to encode", func(t *testing.T) {
		_, err := protocol.Encode(&protocol.Create{Topic: string(make([]byte, 0x10000))})
		require.ErrorIs(t, err, protocol.ErrTooLarge)
	})
}

// writes records every write so tests can tell how a frame was written.
type writes struct {
	bytes.Buffer
	calls int
}

func (t *writes) Write(b []byte) (int, error) {
	t.calls++
	return t.Buffer.Write(b)
}

func TestVectored(t *testing.T) {
	large := bytes.Repeat([]byte("b"), protocol.VectorThreshold)
	frames := []protocol.Frame{
		&protocol.Pub{Topic: id(1), Options: []byte{1, 2}, Body: large},
		&protocol.Msg{ID: id(2), Topic: id(3), Body: large, Options: []byte{4}},
		&protocol.Msg{ID: id(2), Topic: id(3), Body: large},
	}

	for _, f := range frames {
		var w writes
		require.NoError(t, protocol.Write(&w, f))
		require.Greater(t, w.calls, 1, "the body is written from the frame")

		expected, err := protocol.Encode(f)
		require.NoError(t, err)
		require.Equal(t, expected, w.Bytes(), "vectored frames are encoded identically")

		decoded, err := protocol.NewReader(&w).Read()
		require.NoError(t, err)
		require.Equal(t, f.Opcode(), decoded.Opcode())
	}

	t.Run("small bodies are copied", func(t *testing.T) {
		var w writes
		require.NoError(t, protocol.Write(&w, &protocol.Pub{Body: large[:protocol.VectorThreshold-1]}))
		require.Equal(t, 1, w.calls)
	})

	t.Run("decoded bodies alias the frame", func(t *testing.T) {
		b, err := protocol.Encode(&protocol.Pub{Topic: id(1), Body: []byte("body")})
		require.NoError(t, err)
		f, err := protocol.Decode(protocol.OpPub, b[protocol.HeaderSize:])
		require.NoError(t, err)
		pub := f.(*protocol.Pub)
		b[len(b)-1] = 'X'
		require.Equal(t, "bodX", string(pub.Body))
	})
}

type flushrecorder struct {
	bytes.Buffer
	flushes int
}

func (t *flushrecorder) Flush() error {
	t.flushes++
	return nil
}

func TestWriteFlushes(t *testing.T) {
	var w flushrecorder
	require.NoError(t, protocol.Write(&w, &protocol.Ack{}))
	require.Equal(t, 1, w.flushes)
}

func TestWriterReader(t *testing.T) {
	frames := []protocol.Frame{
		&protocol.Pub{Topic: id(1), Options: []byte{1}, Body: []byte("small")},
		&protocol.Pub{Topic: id(1), Body: bytes.Repeat([]byte("l"), protocol.VectorThreshold)},
		&protocol.Msg{ID: id(2), Topic: id(3), Body: bytes.Repeat([]byte("m"), protocol.VectorThreshold+1), Options: []byte{2}},
		&protocol.Ack{ID: id(4)},
		&protocol.OK{Payload: []byte("ok")},
		&protocol.Err{Code: 1, Message: "e"},
		&protocol.Create{Topic: "t"},
	}

	t.Run("writer reuse encodes identically", func(t *testing.T) {
		var buf bytes.Buffer
		w := protocol.NewWriter(&buf)
		var expected []byte
		for range 3 {
			for _, f := range frames {
				require.NoError(t, w.Write(f))
				expected = append(expected, testx(protocol.Encode(f))(t)...)
			}
		}
		require.Equal(t, expected, buf.Bytes())
	})

	t.Run("reused frames are only valid until the next read", func(t *testing.T) {
		var buf bytes.Buffer
		require.NoError(t, protocol.Write(&buf, &protocol.Ack{ID: id(1)}))
		require.NoError(t, protocol.Write(&buf, &protocol.Ack{ID: id(2)}))

		r := protocol.NewReader(&buf)
		first := testx(r.Read())(t)
		require.Equal(t, id(1), first.(*protocol.Ack).ID)
		second := testx(r.Read())(t)
		require.Same(t, first, second)
		require.Equal(t, id(2), second.(*protocol.Ack).ID)
	})

	t.Run("payloads are retained without reuse", func(t *testing.T) {
		var buf bytes.Buffer
		require.NoError(t, protocol.Write(&buf, &protocol.OK{Payload: []byte("one")}))
		require.NoError(t, protocol.Write(&buf, &protocol.OK{Payload: []byte("two")}))

		r := protocol.NewReader(&buf)
		one := testx(r.Read())(t).(*protocol.OK).Payload
		_ = testx(r.Read())(t)
		require.Equal(t, "one", string(one))
	})

	t.Run("payloads are overwritten with reuse", func(t *testing.T) {
		var buf bytes.Buffer
		require.NoError(t, protocol.Write(&buf, &protocol.OK{Payload: []byte("one")}))
		require.NoError(t, protocol.Write(&buf, &protocol.OK{Payload: []byte("two")}))

		r := protocol.NewReader(&buf).Reuse()
		one := testx(r.Read())(t).(*protocol.OK).Payload
		_ = testx(r.Read())(t)
		require.Equal(t, "two", string(one))
	})

	t.Run("steady state allocates nothing", func(t *testing.T) {
		var buf bytes.Buffer
		w := protocol.NewWriter(&buf)
		r := protocol.NewReader(&buf).Reuse()
		pub := &protocol.Pub{Topic: id(1), Options: []byte{1}, Body: bytes.Repeat([]byte("b"), 1024)}
		msg := &protocol.Msg{ID: id(2), Body: bytes.Repeat([]byte("b"), protocol.VectorThreshold*2), Options: []byte{1}}

		roundtrip := func() {
			buf.Reset()
			require.NoError(t, w.Write(pub))
			require.NoError(t, w.Write(msg))
			_ = testx(r.Read())(t)
			_ = testx(r.Read())(t)
		}
		roundtrip()
		require.Zero(t, testing.AllocsPerRun(100, roundtrip))
	})
}

func testx[T any](v T, err error) func(testing.TB) T {
	return func(t testing.TB) T {
		t.Helper()
		require.NoError(t, err)
		return v
	}
}
