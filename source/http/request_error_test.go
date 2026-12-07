package http

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRedactRequestError(t *testing.T) {
	plain := errors.New("nil Context")
	require.Same(t, plain, redactRequestError(nil, plain))
	for _, tc := range []struct {
		name, target, wantURL, message string
		cause                          error
	}{
		{"empty query", "https://user@host/a/../b?", "https://host/a/../b", "context canceled", context.Canceled},
		{"echoed query", "https://host/key?token=secret", "https://host/key", "HTTP request failed", errors.New("timeout fetching https://host/key?token=secret")},
		{"incidental digit", "http://host/key?1", "http://host/key", "dial tcp 127.0.0.1:1: connect: connection refused", errors.New("dial tcp 127.0.0.1:1: connect: connection refused")},
		{"opaque URL", "other:user:password?query", "other:", "EOF", io.EOF},
		{"nested URL error", "https://host/path", "https://host/path", "HTTP request failed", fmt.Errorf("request: %w", &url.Error{Op: "Get", URL: "https://cdn/key?token=secret", Err: io.EOF})},
		{"timeout", "https://host/path", "https://host/path", "context deadline exceeded", context.DeadlineExceeded},
		{"EOF", "https://host", "https://host", "EOF", io.EOF},
		{"HTTPS mismatch", "https://host", "https://host", http.ErrSchemeMismatch.Error(), http.ErrSchemeMismatch},
		{"DNS", "https://host", "https://host", "lookup host: no such host", &net.DNSError{Name: "host", Err: "no such host", IsNotFound: true}},
		{"connect", "https://host", "https://host", "dial: " + syscall.ECONNREFUSED.Error(), fmt.Errorf("dial: %w", syscall.ECONNREFUSED)},
		{"scheme", "unknown://host", "unknown://host", `unsupported protocol scheme "unknown"`, errors.New(`unsupported protocol scheme "unknown"`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := redactRequestError(nil, &url.Error{Op: "Get", URL: tc.target, Err: tc.cause})
			var got *url.Error
			require.ErrorAs(t, err, &got)
			require.Equal(t, tc.wantURL, got.URL)
			require.Equal(t, tc.message, got.Err.Error())
			require.ErrorIs(t, err, tc.cause)
			require.Equal(t, tc.cause == context.DeadlineExceeded, got.Timeout())
			require.Equal(t, tc.cause == context.DeadlineExceeded, got.Temporary())
		})
	}
}

func TestRedactRequestError_RejectedTimeout(t *testing.T) {
	err := redactRequestError(&http.Response{}, &url.Error{Op: "Get", URL: "/next?token=secret", Err: context.DeadlineExceeded})
	var got *url.Error
	require.ErrorAs(t, err, &got)
	require.EqualError(t, err, `Get "/next": redirect rejected`)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.True(t, got.Timeout())
	require.True(t, got.Temporary())
}
