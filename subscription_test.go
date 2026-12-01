package egq

import (
	"context"
	"testing"
)

// subscription runs a consumer's Connect in the background for tests.
type subscription struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// subscribe runs connect until the subscription is closed or fails. it is closed when the test ends.
func subscribe(t testing.TB, connect func(context.Context, string, string, Handler, ...ConsumerOption) error, ctx context.Context, topic, channel string, handler Handler, options ...ConsumerOption) *subscription {
	ctx, cancel := context.WithCancel(ctx)
	s := &subscription{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(s.done)
		s.err = connect(ctx, topic, channel, handler, options...)
	}()
	t.Cleanup(func() { s.Close() })

	return s
}

// Done is closed once Connect has returned.
func (t *subscription) Done() <-chan struct{} {
	return t.done
}

// Err returned by Connect, only valid once Done is closed.
func (t *subscription) Err() error {
	return t.err
}

// Close the subscription and wait for Connect to return.
func (t *subscription) Close() error {
	t.cancel()
	<-t.done
	return t.err
}
