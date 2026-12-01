package eq

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// subscription is a consumer's Connect for tests.
type subscription struct {
	cancel   context.CancelFunc
	handlers sync.WaitGroup
}

// subscribe connects the handler, the subscription is closed when the test ends.
func subscribe(t testing.TB, connect func(context.Context, string, string, Handler, ...ConsumerOption) error, ctx context.Context, topic, channel string, handler Handler, options ...ConsumerOption) *subscription {
	ctx, cancel := context.WithCancel(ctx)
	s := &subscription{cancel: cancel}
	tracked := HandlerFunc(func(ctx context.Context, m *Message) error {
		s.handlers.Add(1)
		defer s.handlers.Done()
		return handler.HandleMessage(ctx, m)
	})
	require.NoError(t, connect(ctx, topic, channel, tracked, options...))
	t.Cleanup(func() { s.Close() })

	return s
}

// Close the subscription and wait for in progress handlers to return.
func (t *subscription) Close() error {
	t.cancel()
	t.handlers.Wait()
	return nil
}
