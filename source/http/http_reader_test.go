package http

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/source"
)

func TestHttpReader_ReadContextCancellation(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if requests <= 2 {
			w.Header().Set("Content-Range", "bytes 0-0/2")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("x"))
			return
		}
		<-r.Context().Done()
	}))
	defer server.Close()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)
	contextReader, ok := reader.(source.ContextReader)
	require.True(t, ok)
	contextOpener, ok := reader.(source.ContextOpener)
	require.True(t, ok)
	opened, err := contextOpener.OpenContext(context.Background(), "")
	require.NoError(t, err)
	require.NoError(t, opened.Close())
	contextCloner, ok := reader.(source.ContextCloner)
	require.True(t, ok)
	cloned, err := contextCloner.CloneContext(context.Background())
	require.NoError(t, err)
	require.NoError(t, cloned.Close())

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = contextReader.ReadContext(ctx, make([]byte, 1))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = contextCloner.CloneContext(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// Mock data for testing
var testData = []byte("Hello, this is test data for HTTP reader testing with parquet file content simulation")

// testSize is len(testData) as it appears in a Content-Range header.
var testSize = strconv.Itoa(len(testData))

// Helper function to create a test HTTP server that supports range requests
func createTestServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(serveRange))
}

// serveRange answers a single-range request for testData.
func serveRange(w http.ResponseWriter, r *http.Request) {
	rangeHeader := r.Header.Get("Range")

	if rangeHeader == "" {
		// No range header - return full content
		w.Header().Set("Content-Length", strconv.Itoa(len(testData)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(testData)
		return
	}

	// Parse range header: "bytes=start-end"
	rangeStr := strings.TrimPrefix(rangeHeader, "bytes=")
	parts := strings.Split(rangeStr, "-")
	if len(parts) != 2 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	start, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	end, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	// Validate range
	if start < 0 || end >= int64(len(testData)) || start > end {
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}

	// Set range response headers
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(testData)))
	w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	w.WriteHeader(http.StatusPartialContent)

	// Write the requested range
	_, _ = w.Write(testData[start : end+1])
}

// createProbedServer answers the first request, the constructor's size probe, and hands every later request to respond.
func createProbedServer(respond http.HandlerFunc) *httptest.Server {
	// Counting rather than matching the probe's range keeps a one-byte read at offset 0 on respond.
	var probed atomic.Bool
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if probed.CompareAndSwap(false, true) {
			serveRange(w, r)
			return
		}
		respond(w, r)
	}))
}

// rangeResponse answers 206 with contentRange and body, declaring contentLength, or chunked when it is negative.
func rangeResponse(contentRange string, body []byte, contentLength int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if contentRange != "" {
			w.Header().Set("Content-Range", contentRange)
		}
		if contentLength >= 0 {
			w.Header().Set("Content-Length", strconv.Itoa(contentLength))
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(body)
		if contentLength < 0 {
			// Flushing before the handler returns stops the server from adding a Content-Length.
			w.(http.Flusher).Flush()
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Helper function to create a test HTTP server that does NOT support range requests
func createNonRangeServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Ignore range header and return full content
		w.Header().Set("Content-Length", strconv.Itoa(len(testData)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(testData)
	}))
}

// Helper function to create a server that returns malformed Content-Range headers
func createMalformedRangeServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "malformed-range-header")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("test"))
	}))
}

// Helper function to create a server with unparseable size in Content-Range
func createUnparseableSizeServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "bytes 0-0/notanumber")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("x"))
	}))
}

// Note: Multipart file reader tests are complex due to the need to mock
// multipart.FileHeader and multipart.File interfaces. The existing basic
// test coverage should be sufficient for now, as the multipart wrapper
// is a simple passthrough implementation.

func TestHttpReader_Clone(t *testing.T) {
	requestCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		rangeHeader := r.Header.Get("Range")

		if rangeHeader == "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(testData)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(testData)
			return
		}

		rangeStr := strings.TrimPrefix(rangeHeader, "bytes=")
		parts := strings.Split(rangeStr, "-")
		if len(parts) != 2 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		start, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		end, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		if start < 0 || end >= int64(len(testData)) || start > end {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}

		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(testData)))
		w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(testData[start : end+1])
	}))
	defer server.Close()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)

	// Record the number of requests after creating the initial reader
	initialRequestCount := requestCount

	// Test Clone method
	clonedReader, err := reader.Clone()
	require.NoError(t, err)

	require.NotNil(t, clonedReader)

	// Verify it's a different instance
	require.NotSame(t, reader, clonedReader)

	// Verify that Clone() did not make any additional HTTP requests
	require.Equal(t, initialRequestCount, requestCount, "Clone() should not make additional HTTP requests")
}

func TestHttpReader_Close(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)

	// Test Close method (should not return error)
	err = reader.Close()
	require.NoError(t, err)
}

func TestHttpReader_Open(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)

	// Test Open method
	newReader, err := reader.Open("ignored")
	require.NoError(t, err)

	require.NotNil(t, newReader)

	// Verify it's a different instance
	require.NotSame(t, reader, newReader)
}

func TestHttpReader_Read(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)

	// Test reading first 10 bytes
	buffer := make([]byte, 10)
	n, err := reader.Read(buffer)
	require.NoError(t, err)

	require.Equal(t, 10, n)

	expected := testData[:10]
	for i := 0; i < 10; i++ {
		require.Equal(t, expected[i], buffer[i], "Byte %d mismatch", i)
	}
}

func TestHttpReader_ReadSingleByte(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)

	// Test reading exactly 1 byte (this was the bug case)
	buffer := make([]byte, 1)
	n, err := reader.Read(buffer)
	require.NoError(t, err)

	require.Equal(t, 1, n)
	require.Equal(t, testData[0], buffer[0], "First byte mismatch")

	// Read another single byte to ensure offset is updated correctly
	buffer2 := make([]byte, 1)
	n, err = reader.Read(buffer2)
	require.NoError(t, err)

	require.Equal(t, 1, n)
	require.Equal(t, testData[1], buffer2[0], "Second byte mismatch")
}

func TestHttpReader_ReadAfterSeek(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)

	// Seek to position 20
	_, err = reader.Seek(20, io.SeekStart)
	require.NoError(t, err)

	// Read 10 bytes from position 20
	buffer := make([]byte, 10)
	n, err := reader.Read(buffer)
	require.NoError(t, err)

	require.Equal(t, 10, n)

	expected := testData[20:30]
	for i := 0; i < 10; i++ {
		require.Equal(t, expected[i], buffer[i], "Byte %d mismatch", i)
	}
}

func TestHttpReader_ReadMultiple(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)

	// Read in two chunks to test multiple reads
	firstChunk := make([]byte, 30)
	n1, err := reader.Read(firstChunk)
	require.NoError(t, err)

	require.Equal(t, 30, n1)

	// Read the remaining data
	remainingSize := len(testData) - 30
	secondChunk := make([]byte, remainingSize)
	n2, err := reader.Read(secondChunk)
	require.NoError(t, err)

	require.Equal(t, remainingSize, n2)

	// Combine and verify
	totalRead := make([]byte, 0, len(testData))
	totalRead = append(totalRead, firstChunk[:n1]...)
	totalRead = append(totalRead, secondChunk[:n2]...)

	require.Equal(t, len(testData), len(totalRead))

	for i := 0; i < len(testData) && i < len(totalRead); i++ {
		require.Equal(t, testData[i], totalRead[i], "Byte %d mismatch", i)
	}
}

func TestHttpReader_Seek(t *testing.T) {
	size := int64(len(testData))
	tests := []struct {
		name   string
		offset int64
		whence int
		want   int64
		errMsg string
	}{
		{name: "seek_from_start", offset: 10, whence: io.SeekStart, want: 10},
		{name: "seek_current", offset: 5, whence: io.SeekCurrent, want: 25},
		{name: "seek_from_end", offset: -10, whence: io.SeekEnd, want: size - 10},
		{name: "seek_to_end", offset: 0, whence: io.SeekEnd, want: size},
		{name: "negative_from_start", offset: -1, whence: io.SeekStart, errMsg: "invalid offset -1"},
		{name: "negative_from_current", offset: -21, whence: io.SeekCurrent, errMsg: "invalid offset -1"},
		{name: "beyond_end_from_start", offset: size + 1, whence: io.SeekStart, errMsg: "invalid offset"},
		{name: "beyond_end_from_end", offset: 1, whence: io.SeekEnd, errMsg: "invalid offset"},
		{name: "invalid_whence", offset: 0, whence: 999, errMsg: "unknown whence"},
	}

	server := createTestServer()
	defer server.Close()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const start = 20
			_, err := reader.Seek(start, io.SeekStart)
			require.NoError(t, err)

			got, err := reader.Seek(tt.offset, tt.whence)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				require.Equal(t, int64(start), reader.(*httpReader).offset, "a failed seek must not move the reader")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
			require.Equal(t, tt.want, reader.(*httpReader).offset)
		})
	}
}

func TestNewHttpReader(t *testing.T) {
	tests := []struct {
		name               string
		setupServer        func() (string, func()) // returns URL and cleanup function
		dedicatedTransport bool
		ignoreTLS          bool
		extraHeaders       map[string]string
		errMsg             string // empty string means no error expected
	}{
		{
			name: "success",
			setupServer: func() (string, func()) {
				server := createTestServer()
				return server.URL, server.Close
			},
			dedicatedTransport: false,
			ignoreTLS:          false,
			extraHeaders:       nil,
			errMsg:             "",
		},
		{
			name: "dedicated_transport",
			setupServer: func() (string, func()) {
				server := createTestServer()
				return server.URL, server.Close
			},
			dedicatedTransport: true,
			ignoreTLS:          false,
			extraHeaders:       nil,
			errMsg:             "",
		},
		{
			name: "ignore_tls_error",
			setupServer: func() (string, func()) {
				server := createTestServer()
				return server.URL, server.Close
			},
			dedicatedTransport: false,
			ignoreTLS:          true,
			extraHeaders:       nil,
			errMsg:             "",
		},
		{
			name: "with_extra_headers",
			setupServer: func() (string, func()) {
				server := createTestServer()
				return server.URL, server.Close
			},
			dedicatedTransport: false,
			ignoreTLS:          false,
			extraHeaders: map[string]string{
				"Authorization": "Bearer token",
				"User-Agent":    "test-agent",
			},
			errMsg: "",
		},
		{
			name: "invalid_url",
			setupServer: func() (string, func()) {
				return "not-a-valid-url", func() {}
			},
			dedicatedTransport: false,
			ignoreTLS:          false,
			extraHeaders:       nil,
			errMsg:             "", // Any error is acceptable for invalid URL
		},
		{
			name: "malformed_content_range",
			setupServer: func() (string, func()) {
				server := createMalformedRangeServer()
				return server.URL, server.Close
			},
			dedicatedTransport: false,
			ignoreTLS:          false,
			extraHeaders:       nil,
			errMsg:             "invalid Content-Range",
		},
		{
			name: "no_range_support",
			setupServer: func() (string, func()) {
				server := createNonRangeServer()
				return server.URL, server.Close
			},
			dedicatedTransport: false,
			ignoreTLS:          false,
			extraHeaders:       nil,
			errMsg:             "does not support range",
		},
		{
			name: "unparseable_content_range_size",
			setupServer: func() (string, func()) {
				server := createUnparseableSizeServer()
				return server.URL, server.Close
			},
			dedicatedTransport: false,
			ignoreTLS:          false,
			extraHeaders:       nil,
			errMsg:             "invalid Content-Range",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url, cleanup := tt.setupServer()
			defer cleanup()

			reader, err := NewHttpReader(url, tt.dedicatedTransport, tt.ignoreTLS, tt.extraHeaders)

			if tt.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errMsg)
			} else if tt.name == "invalid_url" {
				// For invalid URL, just expect an error
				require.Error(t, err)
				require.Contains(t, err.Error(), "unsupported protocol scheme")
			} else {
				require.NoError(t, err)
				require.NotNil(t, reader)

				// For the success case, verify it implements the interface
				if tt.name == "success" {
					_ = source.ParquetFileReader(reader)
				}
			}
		})
	}
}

func TestNewHttpReader_ProbeResponse(t *testing.T) {
	tests := []struct {
		name         string
		status       int
		contentRange string
		extraRange   string // a second Content-Range value, when set
		body         string
		wantSize     int64
		errMsg       string
	}{
		{name: "exact_range", status: http.StatusPartialContent, contentRange: "bytes 0-0/85", body: "x", wantSize: 85},
		{name: "longer_range", status: http.StatusPartialContent, contentRange: "bytes 0-84/85", body: strings.Repeat("x", 85), wantSize: 85},
		{name: "mixed_case_unit", status: http.StatusPartialContent, contentRange: "Bytes 0-0/85", body: "x", wantSize: 85},
		{name: "body_shorter_than_range", status: http.StatusPartialContent, contentRange: "bytes 0-84/85", body: "x", errMsg: "Content-Length 1 does not match"},
		{name: "error_status", status: http.StatusForbidden, contentRange: "bytes 0-0/85", body: "<Error>AccessDenied</Error>", errMsg: "HTTP status 403"},
		{name: "range_ignored", status: http.StatusOK, contentRange: "bytes 0-0/85", body: "x", errMsg: "does not support range"},
		{name: "empty_object", status: http.StatusRequestedRangeNotSatisfiable, contentRange: "bytes */0", errMsg: "HTTP status 416"},
		{name: "no_unit", status: http.StatusPartialContent, contentRange: "garbage/85", errMsg: "invalid Content-Range"},
		{name: "negative_size", status: http.StatusPartialContent, contentRange: "bytes 0-0/-1", errMsg: "invalid Content-Range"},
		{name: "zero_size", status: http.StatusPartialContent, contentRange: "bytes 0-0/0", errMsg: "invalid Content-Range"},
		{name: "unknown_size", status: http.StatusPartialContent, contentRange: "bytes 0-0/*", errMsg: "has no object size"},
		{name: "wrong_start", status: http.StatusPartialContent, contentRange: "bytes 5-5/85", errMsg: "starts at 5"},
		{name: "two_content_ranges", status: http.StatusPartialContent, contentRange: "bytes 0-0/85", extraRange: "bytes 0-0/120", body: "x", errMsg: "2 Content-Range headers"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Range", tt.contentRange)
				if tt.extraRange != "" {
					w.Header().Add("Content-Range", tt.extraRange)
				}
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			}))
			defer server.Close()

			// A presigned URL carries credentials in its path and query, which errors must not repeat.
			reader, err := NewHttpReader(server.URL+"/key.parquet?X-Amz-Signature=secret", false, false, nil)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				require.Contains(t, err.Error(), server.URL+"/key.parquet")
				require.NotContains(t, err.Error(), "secret")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantSize, reader.(*httpReader).size)
		})
	}
}

func TestNewHttpReaderWithClient(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	customClient := &http.Client{}
	reader, err := NewHttpReaderWithClient(server.URL, customClient, nil)
	require.NoError(t, err)
	require.NotNil(t, reader)

	// Verify the custom client was used
	hr := reader.(*httpReader)
	require.Equal(t, customClient, hr.httpClient)

	// Verify reading works
	buf := make([]byte, 10)
	n, err := reader.Read(buf)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, testData[:10], buf)
}

func TestNewHttpReaderWithClient_NilClient(t *testing.T) {
	_, err := NewHttpReaderWithClient("http://example.com", nil, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "client must not be nil")
}

func TestNewHttpReaderWithClient_ExtraHeaders(t *testing.T) {
	var receivedHeaders http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header.Clone()
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(testData)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(testData[:1])
	}))
	defer server.Close()

	headers := map[string]string{
		"X-Custom-Header": "custom-value",
		"Authorization":   "Bearer test-token",
	}
	reader, err := NewHttpReaderWithClient(server.URL, &http.Client{}, headers)
	require.NoError(t, err)
	require.NotNil(t, reader)

	// Verify extra headers were sent during creation
	require.Equal(t, "custom-value", receivedHeaders.Get("X-Custom-Header"))
	require.Equal(t, "Bearer test-token", receivedHeaders.Get("Authorization"))
}

// Integration test with real-world HTTP endpoints
func TestHttp_reader_no_range_support(t *testing.T) {
	testCases := []struct {
		URL           string
		expectedError error
	}{
		{"https://no-such-host.tld/", errors.New("no such host")},
		{"https://www.google.com/", errors.New("does not support range")},
		{"https://github.com/hangxie/parquet-tools/raw/refs/heads/main/testdata/good.parquet", nil},
	}

	for _, tc := range testCases {
		_, err := NewHttpReader(tc.URL, false, false, map[string]string{})
		if tc.expectedError == nil {
			require.NoError(t, err, "expected nil error but got [%v]", err)
		} else {
			require.Error(t, err, "expected error like [%v] but got nil", tc.expectedError)
			require.Contains(t, err.Error(), tc.expectedError.Error(), "expected error like [%v] but got [%v]", tc.expectedError, err)
		}
	}
}

func TestHttpReader_ReadWithExtraHeaders(t *testing.T) {
	var receivedHeaders http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(testData)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(testData[:1])
	}))
	defer server.Close()

	headers := map[string]string{
		"X-Custom-Header": "custom-value",
		"Authorization":   "Bearer test-token",
	}
	reader, err := NewHttpReader(server.URL, false, false, headers)
	require.NoError(t, err)

	buf := make([]byte, 1)
	_, err = reader.Read(buf)
	require.NoError(t, err)

	// Verify extra headers were sent with the Read request
	require.Equal(t, "custom-value", receivedHeaders.Get("X-Custom-Header"))
	require.Equal(t, "Bearer test-token", receivedHeaders.Get("Authorization"))
}

func TestHttpReader_ReadRejectsBadResponses(t *testing.T) {
	partial := func(contentRange string, body []byte) http.HandlerFunc {
		return rangeResponse(contentRange, body, len(body))
	}
	chunked := func(contentRange string, body []byte) http.HandlerFunc {
		return rangeResponse(contentRange, body, -1)
	}
	tests := []struct {
		name    string
		respond http.HandlerFunc
		err     error
		errMsg  string
	}{
		{
			name: "error_status",
			respond: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte("<Error>AccessDenied</Error>"))
			},
			errMsg: "unexpected HTTP status 403",
		},
		{
			name: "range_ignored",
			respond: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(testData)
			},
			errMsg: "unexpected HTTP status 200",
		},
		{name: "missing_content_range", respond: partial("", testData[10:15]), errMsg: `invalid Content-Range ""`},
		{name: "wrong_unit", respond: partial("items 10-14/"+testSize, testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "missing_size", respond: partial("bytes 10-14", testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "unparseable_end", respond: partial("bytes 10-x/"+testSize, testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "end_before_start", respond: partial("bytes 10-9/"+testSize, testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "signed_position", respond: partial("bytes +10-14/"+testSize, testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "end_beyond_total", respond: partial("bytes 10-14/12", testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "end_at_total", respond: partial("bytes 10-14/14", testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "unparseable_total", respond: partial("bytes 10-14/x", testData[10:15]), errMsg: "invalid Content-Range"},
		{name: "total_changed", respond: partial("bytes 10-14/120", testData[10:15]), errMsg: "reports size 120, want " + testSize},
		{name: "unknown_total_past_size", respond: partial("bytes 10-"+testSize+"/*", testData[10:]), errMsg: "past size " + testSize},
		{name: "unknown_total_max_last_byte", respond: partial("bytes 10-9223372036854775807/*", testData[10:]), errMsg: "past size " + testSize},
		{name: "wrong_start", respond: partial("bytes 0-4/"+testSize, testData[0:5]), errMsg: "starts at 0"},
		{
			name: "two_content_ranges",
			respond: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Add("Content-Range", "bytes 10-14/"+testSize)
				w.Header().Add("Content-Range", "bytes 20-24/"+testSize)
				w.Header().Set("Content-Length", "5")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(testData[20:25])
			},
			errMsg: "2 Content-Range headers",
		},
		{name: "body_longer_than_range", respond: partial("bytes 10-14/"+testSize, testData[10:20]), errMsg: "Content-Length 10 does not match"},
		{name: "body_shorter_than_range", respond: partial("bytes 10-20/"+testSize, testData[10:15]), errMsg: "Content-Length 5 does not match"},
		{name: "empty_body", respond: partial("bytes 10-14/"+testSize, nil), errMsg: "Content-Length 0 does not match"},
		// The server declares the whole range but disconnects after the bytes the read needs.
		{name: "truncated_longer_range", respond: rangeResponse("bytes 10-20/"+testSize, testData[10:15], 11), err: io.ErrUnexpectedEOF},
		{name: "chunked_body_longer_than_range", respond: chunked("bytes 10-14/"+testSize, testData[10:20]), errMsg: "body is longer than the 5 bytes"},
		{name: "chunked_body_shorter_than_range", respond: chunked("bytes 10-20/"+testSize, testData[10:15]), err: io.ErrUnexpectedEOF},
		{name: "chunked_body_shorter_than_read", respond: chunked("bytes 10-14/"+testSize, testData[10:13]), err: io.ErrUnexpectedEOF},
		{name: "chunked_empty_body", respond: chunked("bytes 10-14/"+testSize, nil), err: io.ErrUnexpectedEOF},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := createProbedServer(tt.respond)
			defer server.Close()

			reader, err := NewHttpReader(server.URL, false, false, nil)
			require.NoError(t, err)
			_, err = reader.Seek(10, io.SeekStart)
			require.NoError(t, err)

			n, err := reader.Read(make([]byte, 5))
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				require.ErrorContains(t, err, tt.errMsg)
			}
			require.ErrorContains(t, err, "remote ["+server.URL+"]")
			require.Zero(t, n)
			require.Equal(t, int64(10), reader.(*httpReader).offset)
		})
	}
}

func TestHttpReader_ReadServedRangeLength(t *testing.T) {
	tests := []struct {
		name         string
		offset       int64
		contentRange string
		body         []byte
		chunked      bool
		want         []byte
	}{
		{name: "shorter_than_requested", offset: 10, contentRange: "bytes 10-12/" + testSize, body: testData[10:13], want: testData[10:13]},
		{name: "longer_than_requested", offset: 10, contentRange: "bytes 10-20/" + testSize, body: testData[10:21], want: testData[10:15]},
		{name: "unknown_total", offset: 10, contentRange: "bytes 10-14/*", body: testData[10:15], want: testData[10:15]},
		{name: "unknown_total_at_last_byte", offset: 80, contentRange: "bytes 80-84/*", body: testData[80:], want: testData[80:]},
		{name: "mixed_case_unit", offset: 10, contentRange: "Bytes 10-14/" + testSize, body: testData[10:15], want: testData[10:15]},
		{name: "upper_case_unit", offset: 10, contentRange: "BYTES 10-14/" + testSize, body: testData[10:15], want: testData[10:15]},
		{name: "chunked_exact", offset: 10, contentRange: "bytes 10-14/" + testSize, body: testData[10:15], chunked: true, want: testData[10:15]},
		{name: "chunked_shorter_than_requested", offset: 10, contentRange: "bytes 10-12/" + testSize, body: testData[10:13], chunked: true, want: testData[10:13]},
		{name: "chunked_longer_than_requested", offset: 10, contentRange: "bytes 10-20/" + testSize, body: testData[10:21], chunked: true, want: testData[10:15]},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			contentLength := len(tt.body)
			if tt.chunked {
				contentLength = -1
			}
			server := createProbedServer(rangeResponse(tt.contentRange, tt.body, contentLength))
			defer server.Close()

			reader, err := NewHttpReader(server.URL, false, false, nil)
			require.NoError(t, err)
			_, err = reader.Seek(tt.offset, io.SeekStart)
			require.NoError(t, err)

			buf := make([]byte, 5)
			n, err := reader.Read(buf)
			require.NoError(t, err)
			require.Equal(t, tt.want, buf[:n])
			require.Equal(t, tt.offset+int64(n), reader.(*httpReader).offset)
		})
	}
}

func TestHttpReader_ReadOneByteAtStart(t *testing.T) {
	// This read sends the same Range as the constructor's probe, so its bad response must still reach the reader.
	server := createProbedServer(rangeResponse("bytes 1-1/"+testSize, testData[1:2], 1))
	defer server.Close()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)

	n, err := reader.Read(make([]byte, 1))
	require.ErrorContains(t, err, "starts at 1")
	require.Zero(t, n)
}

func TestHttpReader_ReadPastDeclaredLength(t *testing.T) {
	// An HTTP/2 server can send more DATA than its Content-Length. Go's
	// transport reports that only on a read after the declared bytes, and an
	// HTTP/1 test server cannot send it at all, so a fake transport stands in.
	tests := []struct {
		name   string
		body   io.Reader
		errMsg string
	}{
		{name: "extra_bytes", body: bytes.NewReader(testData[10:16]), errMsg: "body is longer than the 5 bytes"},
		{
			name:   "transport_error",
			body:   io.MultiReader(bytes.NewReader(testData[10:15]), iotest.ErrReader(errors.New("server replied with more than declared Content-Length"))),
			errMsg: "more than declared Content-Length",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			probed := false
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				resp := &http.Response{StatusCode: http.StatusPartialContent, Header: http.Header{}, Request: r}
				if !probed {
					probed = true
					resp.Header.Set("Content-Range", "bytes 0-0/"+testSize)
					resp.ContentLength, resp.Body = 1, io.NopCloser(bytes.NewReader(testData[:1]))
					return resp, nil
				}
				resp.Header.Set("Content-Range", "bytes 10-14/"+testSize)
				resp.ContentLength, resp.Body = 5, io.NopCloser(tt.body)
				return resp, nil
			})}

			reader, err := NewHttpReaderWithClient("http://example.test/key.parquet", client, nil)
			require.NoError(t, err)
			_, err = reader.Seek(10, io.SeekStart)
			require.NoError(t, err)

			n, err := reader.Read(make([]byte, 5))
			require.ErrorContains(t, err, tt.errMsg)
			require.Zero(t, n)
			require.Equal(t, int64(10), reader.(*httpReader).offset)
		})
	}
}

func TestHttpReader_ReadWithoutRequest(t *testing.T) {
	tests := []struct {
		name   string
		offset int64
		whence int
		buf    []byte
		err    error
	}{
		{name: "at_end", offset: 0, whence: io.SeekEnd, buf: make([]byte, 10), err: io.EOF},
		{name: "empty_buffer_at_end", offset: 0, whence: io.SeekEnd, buf: nil, err: io.EOF},
		{name: "empty_buffer", offset: 10, whence: io.SeekStart, buf: nil, err: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				serveRange(w, r)
			}))
			defer server.Close()

			reader, err := NewHttpReader(server.URL, false, false, nil)
			require.NoError(t, err)
			_, err = reader.Seek(tt.offset, tt.whence)
			require.NoError(t, err)

			n, err := reader.Read(tt.buf)
			require.Equal(t, tt.err, err) // io.EOF must not be wrapped
			require.Zero(t, n)
			require.Equal(t, int32(1), requests.Load(), "only the constructor's probe should reach the server")
		})
	}
}

func TestHttpReader_ReadPastEnd(t *testing.T) {
	server := createTestServer()
	defer server.Close()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)
	_, err = reader.Seek(-3, io.SeekEnd)
	require.NoError(t, err)

	// The request is capped at the remaining bytes, so the server sees a satisfiable range.
	buf := make([]byte, 10)
	n, err := reader.Read(buf)
	require.NoError(t, err)
	require.Equal(t, testData[len(testData)-3:], buf[:n])

	n, err = reader.Read(buf)
	require.Equal(t, io.EOF, err)
	require.Zero(t, n)

	_, err = reader.Seek(0, io.SeekStart)
	require.NoError(t, err)
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, testData, data)
}

func TestHttpReader_ReadServerDown(t *testing.T) {
	server := createTestServer()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)

	// Shut down the server so Read's client.Do fails
	server.Close()

	buf := make([]byte, 10)
	_, err = reader.Read(buf)
	require.Error(t, err)
	require.Contains(t, err.Error(), "connection refused")
}

func TestNewHttpReader_ConcurrentSafety(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Range", "bytes 0-0/1000")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("x"))
	}))
	defer server.Close()

	const numGoroutines = 100
	results := make(chan error, numGoroutines)

	// Test concurrent calls with different configurations to trigger race conditions
	for i := 0; i < numGoroutines; i++ {
		go func(idx int) {
			// Alternate between dedicated transport and shared transport
			dedicatedTransport := idx%2 == 0
			ignoreTLS := idx%3 == 0

			reader, err := NewHttpReader(server.URL, dedicatedTransport, ignoreTLS, nil)
			if err != nil {
				results <- err
				return
			}
			defer func() {
				_ = reader.Close()
			}()

			// Verify we got a valid reader
			if reader == nil {
				results <- fmt.Errorf("reader is nil")
				return
			}

			results <- nil
		}(i)
	}

	// Collect all results
	for i := 0; i < numGoroutines; i++ {
		err := <-results
		require.NoError(t, err)
	}
}

func TestHttpReader_ReadUsesReadFull(t *testing.T) {
	// Server that sends data in a way that might cause short reads
	// by closing the connection after partial write
	server := createTestServer()
	defer server.Close()

	reader, err := NewHttpReader(server.URL, false, false, nil)
	require.NoError(t, err)

	// Read exactly the number of bytes available in the range
	buf := make([]byte, 10)
	n, err := reader.Read(buf)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, testData[:10], buf)
}

func TestHttpReader_RequestErrors(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	})}
	for _, phase := range []struct {
		name string
		run  func(string) error
	}{
		{"probe", func(uri string) error {
			_, err := NewHttpReaderWithClient(uri, client, nil)
			return err
		}},
		{"read", func(uri string) error {
			r := &httpReader{url: uri, httpClient: client, size: 1}
			_, err := r.Read(make([]byte, 1))
			return err
		}},
	} {
		t.Run(phase.name, func(t *testing.T) {
			const uri = "https://user:password@store.example:8443/private%2Fkey?X-Amz-Signature=secret#fragment"
			err := phase.run(uri)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			var urlErr *url.Error
			require.ErrorAs(t, err, &urlErr)
			require.True(t, urlErr.Timeout())
			require.EqualError(t, err, `Get "https://store.example:8443/private%2Fkey": context deadline exceeded`)
			for _, malformed := range []string{"https://store.example/%zz?X-Amz-Signature=secret", strings.TrimSuffix(uri, "#fragment") + "\n"} {
				err := phase.run(malformed)
				require.ErrorAs(t, err, &urlErr)
				require.NotContains(t, err.Error(), "secret")
				require.EqualError(t, err, `parse "<redacted>": invalid request URL`)
			}
		})
	}
}

func TestHttpReader_RedirectErrors(t *testing.T) {
	t.Run("malformed location", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "https://cdn.example/%zz?X-Amz-Signature=secret")
			w.WriteHeader(http.StatusFound)
		}))
		defer server.Close()
		_, err := NewHttpReaderWithClient(server.URL+"/start", server.Client(), nil)
		require.EqualError(t, err, fmt.Sprintf("Get %q: invalid redirect URL", server.URL+"/start"))
		require.NotContains(t, err.Error(), "secret")
	})

	t.Run("relative location after host change", func(t *testing.T) {
		next := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "/second?X-Amz-Signature=secret")
			w.WriteHeader(http.StatusFound)
		}))
		defer next.Close()
		first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, next.URL+"/first", http.StatusFound)
		}))
		defer first.Close()
		client := first.Client()
		rejected := errors.New("policy rejected URL with X-Amz-Signature=secret")
		client.CheckRedirect = func(_ *http.Request, via []*http.Request) error {
			if len(via) == 2 {
				return rejected
			}
			return nil
		}
		_, err := NewHttpReaderWithClient(first.URL, client, nil)
		var urlErr *url.Error
		require.ErrorAs(t, err, &urlErr)
		require.Equal(t, next.URL+"/second", urlErr.URL)
		require.ErrorIs(t, err, rejected)
		require.ErrorContains(t, err, "redirect rejected")
		require.NotContains(t, err.Error(), "secret")
	})
}

func TestHttpReader_TransportDiagnostics(t *testing.T) {
	t.Run("untrusted certificate", func(t *testing.T) {
		server := httptest.NewTLSServer(http.NotFoundHandler())
		defer server.Close()
		_, err := NewHttpReaderWithClient(server.URL+"/key?sig=secret", &http.Client{}, nil)
		require.ErrorContains(t, err, "x509:")
		require.NotContains(t, err.Error(), "secret")
	})
	t.Run("redirect limit", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/loop?sig=secret", http.StatusFound)
		}))
		defer server.Close()
		_, err := NewHttpReaderWithClient(server.URL, server.Client(), nil)
		require.ErrorContains(t, err, "stopped after 10 redirects")
		require.NotContains(t, err.Error(), "secret")
	})
	t.Run("client timeout with inner client", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		defer server.Close()
		client := &http.Client{
			Transport: roundTripFunc(server.Client().Do),
			Timeout:   50 * time.Millisecond,
		}
		_, err := NewHttpReaderWithClient(server.URL+"/key?X-Amz-Signature=secret", client, nil)
		require.EqualError(t, err, fmt.Sprintf("Get %q: HTTP request failed", server.URL+"/key"))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		var urlErr *url.Error
		require.ErrorAs(t, err, &urlErr)
		require.True(t, urlErr.Timeout())
	})
	t.Run("client timeout", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		defer server.Close()
		client := server.Client()
		client.Timeout = 50 * time.Millisecond
		_, err := NewHttpReaderWithClient(server.URL+"/key?sig=secret", client, nil)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "Client.Timeout exceeded while awaiting headers")
		require.NotContains(t, err.Error(), "secret")
	})
}
