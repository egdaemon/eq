// Package testx are small helpers for tests.
package testx

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// MustT is a small language extension for the common value, error return pattern.
func MustT[T any](v T, err error) func(t testing.TB) T {
	return func(t testing.TB) T {
		t.Helper()
		require.NoError(t, err)
		return v
	}
}

// Receive a value from the channel or fail the test after the timeout.
func Receive[T any](t testing.TB, c <-chan T, timeout time.Duration) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(timeout):
		require.FailNow(t, "timed out waiting to receive")
		panic("unreachable")
	}
}

// Nothing is received from the channel within the duration.
func Nothing[T any](t testing.TB, c <-chan T, d time.Duration) {
	t.Helper()
	select {
	case v := <-c:
		require.FailNow(t, "unexpected value received", "%v", v)
	case <-time.After(d):
	}
}
