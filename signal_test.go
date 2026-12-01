package egq

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSignal(t *testing.T) {
	t.Run("notifying without waiters allocates nothing", func(t *testing.T) {
		var s signal
		require.Zero(t, testing.AllocsPerRun(100, s.notify))
		require.Nil(t, s.c)
	})

	t.Run("waiters share the channel closed by the next notification", func(t *testing.T) {
		var s signal
		seen := s.seq
		a, ok := s.wait(seen)
		require.True(t, ok)
		b, ok := s.wait(seen)
		require.True(t, ok)
		require.Equal(t, a, b)

		s.notify()
		_, open := <-a
		require.False(t, open)
		require.Nil(t, s.c)
	})

	t.Run("a notification since observing means there is nothing to wait for", func(t *testing.T) {
		var s signal
		seen := s.seq
		s.notify()
		c, ok := s.wait(seen)
		require.False(t, ok)
		require.Nil(t, c)
		require.Nil(t, s.c, "no channel is created")
	})
}
