package egq

import (
	"errors"
	"fmt"

	"github.com/egdaemon/eg/egq/egqpb"
	"github.com/egdaemon/eg/egq/protocol"
	"google.golang.org/protobuf/proto"
)

// error codes of ERR frames.
const (
	codeInternal uint16 = iota + 1
	codeNotFound
	codeExists
	codeInvalid
	codeTopicClosed
)

var codes = []struct {
	code uint16
	err  error
}{
	{codeNotFound, ErrNotFound},
	{codeExists, ErrExists},
	{codeInvalid, ErrInvalid},
	{codeTopicClosed, ErrTopicClosed},
}

func errframe(err error) *protocol.Err {
	for _, c := range codes {
		if errors.Is(err, c.err) {
			return &protocol.Err{Code: c.code, Message: err.Error()}
		}
	}

	return &protocol.Err{Code: codeInternal, Message: err.Error()}
}

// RemoteError is a failure reported by the broker that doesn't map to one of the package's errors.
type RemoteError struct {
	Code    uint16
	Message string
}

func (t RemoteError) Error() string {
	return fmt.Sprintf("remote error %d: %s", t.Code, t.Message)
}

// fromframe converts the ERR frame back into the error it represents, errors.Is works across the wire.
func fromframe(f *protocol.Err) error {
	for _, c := range codes {
		if c.code == f.Code {
			return remoteerr{sentinel: c.err, msg: f.Message}
		}
	}

	return RemoteError{Code: f.Code, Message: f.Message}
}

type remoteerr struct {
	sentinel error
	msg      string
}

func (t remoteerr) Error() string { return t.msg }
func (t remoteerr) Unwrap() error { return t.sentinel }

func marshal(m proto.Message) []byte {
	b, err := proto.Marshal(m)
	if err != nil {
		// marshalling the package's own option messages cannot fail.
		panic(err)
	}
	return b
}

func unmarshal[T any, P interface {
	*T
	proto.Message
}](b []byte) (P, error) {
	var v P = new(T)
	if err := proto.Unmarshal(b, v); err != nil {
		return nil, fmt.Errorf("%w: options: %w", ErrInvalid, err)
	}
	return v, nil
}

// topicoptionsof copies the options received on the wire.
func topicoptionsof(o *egqpb.TopicOptions) TopicOption {
	return func(dst *egqpb.TopicOptions) {
		proto.Merge(dst, o)
	}
}
