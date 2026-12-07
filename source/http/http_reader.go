package http

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/hangxie/parquet-go/v3/source"
)

// Compile time check that *httpReader implement the source.ParquetFileReader interface.
var _ source.ParquetFileReader = (*httpReader)(nil)

type httpReader struct {
	url          string
	size         int64
	offset       int64
	httpClient   *http.Client
	extraHeaders map[string]string
}

const (
	rangeHeader        = "Range"
	rangeFormat        = "bytes=%d-%d"
	contentRangeHeader = "Content-Range"
)

// NewHttpReaderWithClient creates an HTTP-based ParquetFileReader using the provided client.
func NewHttpReaderWithClient(uri string, client *http.Client, extraHeaders map[string]string) (source.ParquetFileReader, error) {
	return NewHttpReaderWithClientAndContext(context.Background(), uri, client, extraHeaders)
}

// NewHttpReaderWithClientAndContext creates an HTTP reader and uses ctx for
// the initial range request.
func NewHttpReaderWithClientAndContext(ctx context.Context, uri string, client *http.Client, extraHeaders map[string]string) (source.ParquetFileReader, error) {
	if client == nil {
		return nil, fmt.Errorf("client must not be nil")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, uri, nil)
	if err != nil {
		return nil, redactRequestError(nil, err)
	}
	for k, v := range extraHeaders {
		req.Header.Add(k, v)
	}
	req.Header.Add(rangeHeader, fmt.Sprintf(rangeFormat, 0, 0))
	resp, err := client.Do(req)
	if err != nil {
		return nil, redactRequestError(resp, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	endpoint := responseURL(resp, req)
	switch resp.StatusCode {
	case http.StatusPartialContent:
	case http.StatusOK:
		return nil, fmt.Errorf("remote [%s] does not support range", displayURL(endpoint))
	default:
		return nil, fmt.Errorf("remote [%s] answered the size probe with HTTP status %d", displayURL(endpoint), resp.StatusCode)
	}

	// Every later read is checked against this size, so it must be known and start at byte 0.
	value, err := contentRangeValue(resp)
	if err != nil {
		return nil, fmt.Errorf("remote [%s]: %w", displayURL(endpoint), err)
	}
	first, last, size, err := parseContentRange(value)
	switch {
	case err != nil:
	case first != 0:
		err = fmt.Errorf("%s %q starts at %d", contentRangeHeader, value, first)
	case size == unknownSize:
		err = fmt.Errorf("%s %q has no object size", contentRangeHeader, value)
	default:
		err = checkContentLength(resp, first, last)
	}
	if err != nil {
		return nil, fmt.Errorf("remote [%s]: %w", displayURL(endpoint), err)
	}

	return &httpReader{
		url:          uri,
		size:         size,
		offset:       0,
		httpClient:   client,
		extraHeaders: extraHeaders,
	}, nil
}

// NewHttpReader creates an HTTP-based ParquetFileReader.
//
// Deprecated: use NewHttpReaderWithContext.
func NewHttpReader(uri string, dedicatedTransport, ignoreTLSError bool, extraHeaders map[string]string) (source.ParquetFileReader, error) {
	return NewHttpReaderWithContext(context.Background(), uri, dedicatedTransport, ignoreTLSError, extraHeaders)
}

// NewHttpReaderWithContext creates an HTTP reader and uses ctx for the initial
// range request.
func NewHttpReaderWithContext(ctx context.Context, uri string, dedicatedTransport, ignoreTLSError bool, extraHeaders map[string]string) (source.ParquetFileReader, error) {
	var transport *http.Transport
	if dedicatedTransport {
		transport = &http.Transport{}
	} else {
		// Clone the default transport to avoid race conditions
		defaultTransport := http.DefaultTransport.(*http.Transport)
		transport = defaultTransport.Clone()
	}
	transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: ignoreTLSError}
	client := &http.Client{Transport: transport}

	return NewHttpReaderWithClientAndContext(ctx, uri, client, extraHeaders)
}

func (r *httpReader) Open(_ string) (source.ParquetFileReader, error) {
	return NewHttpReaderWithClient(r.url, r.httpClient, r.extraHeaders)
}

func (r *httpReader) OpenContext(ctx context.Context, _ string) (source.ParquetFileReader, error) {
	return NewHttpReaderWithClientAndContext(ctx, r.url, r.httpClient, r.extraHeaders)
}

func (r httpReader) Clone() (source.ParquetFileReader, error) {
	// Create a new instance without making an HTTP request
	// since we already have all the necessary information
	return &httpReader{
		url:          r.url,
		size:         r.size,
		offset:       0,
		httpClient:   r.httpClient,
		extraHeaders: r.extraHeaders,
	}, nil
}

func (r httpReader) CloneContext(ctx context.Context) (source.ParquetFileReader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r.Clone()
}

func (r *httpReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += r.offset
	case io.SeekEnd:
		offset += r.size
	default:
		return 0, fmt.Errorf("unknown whence: %d", whence)
	}

	if offset < 0 || offset > r.size {
		return 0, fmt.Errorf("invalid offset %d for size %d", offset, r.size)
	}
	r.offset = offset
	return r.offset, nil
}

func (r *httpReader) Read(b []byte) (int, error) {
	return r.ReadContext(context.Background(), b)
}

func (r *httpReader) ReadContext(ctx context.Context, b []byte) (int, error) {
	if r.offset >= r.size {
		return 0, io.EOF
	}
	if len(b) == 0 {
		return 0, nil
	}
	// A range past the end would get a 416, so ask only for what is left.
	if remaining := r.size - r.offset; int64(len(b)) > remaining {
		b = b[:remaining]
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.url, nil)
	if err != nil {
		return 0, redactRequestError(nil, err)
	}

	for k, v := range r.extraHeaders {
		req.Header.Add(k, v)
	}
	req.Header.Add(rangeHeader, fmt.Sprintf(rangeFormat, r.offset, r.offset+int64(len(b))-1))
	resp, err := r.httpClient.Do(req)
	if err != nil {
		return 0, redactRequestError(resp, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	last, err := r.checkRangeResponse(resp)
	if err != nil {
		return 0, fmt.Errorf("remote [%s]: %w", displayURL(responseURL(resp, req)), err)
	}
	served := last - r.offset + 1
	if served < int64(len(b)) {
		b = b[:served]
	}

	if err := readRange(resp.Body, b, served); err != nil {
		return 0, fmt.Errorf("remote [%s]: range read at offset %d: %w", displayURL(responseURL(resp, req)), r.offset, err)
	}
	r.offset += int64(len(b))
	return len(b), nil
}

// readRange fills b from body and checks the body's length against the served range.
func readRange(body io.Reader, b []byte, served int64) error {
	if _, err := io.ReadFull(body, b); err != nil {
		if errors.Is(err, io.EOF) {
			// The server promised these bytes, so an empty body is not the end of the file.
			return io.ErrUnexpectedEOF
		}
		return err
	}

	// One more byte shows whether the body ends with the range. A declared
	// Content-Length does not make this redundant: the transport reports a
	// short body, or HTTP/2 data past it, only on a later read. A range longer
	// than b is not read to its end, so only its first extra byte is checked.
	var next [1]byte
	_, err := io.ReadFull(body, next[:])
	switch {
	case err == nil && served == int64(len(b)):
		return fmt.Errorf("body is longer than the %d bytes in %s", served, contentRangeHeader)
	case errors.Is(err, io.EOF) && served > int64(len(b)):
		return io.ErrUnexpectedEOF
	case errors.Is(err, io.EOF):
		return nil
	}
	return err
}

// checkRangeResponse returns the last byte offset of a 206 response that starts at r.offset.
func (r *httpReader) checkRangeResponse(resp *http.Response) (int64, error) {
	// An error page, or the whole object from a server that ignored Range, is not file data.
	if resp.StatusCode != http.StatusPartialContent {
		return 0, fmt.Errorf("range read at offset %d: unexpected HTTP status %d", r.offset, resp.StatusCode)
	}
	value, err := contentRangeValue(resp)
	if err != nil {
		return 0, fmt.Errorf("range read at offset %d: %w", r.offset, err)
	}
	first, last, size, err := parseContentRange(value)
	if err != nil {
		return 0, fmt.Errorf("range read at offset %d: %w", r.offset, err)
	}
	if first != r.offset {
		return 0, fmt.Errorf("range read at offset %d: %s %q starts at %d", r.offset, contentRangeHeader, value, first)
	}
	// A different size means the object changed since the probe, so its bytes cannot be mixed with earlier reads.
	if size != unknownSize && size != r.size {
		return 0, fmt.Errorf("range read at offset %d: %s %q reports size %d, want %d", r.offset, contentRangeHeader, value, size, r.size)
	}
	// With a "*" length, a last byte past the probed size is the only sign the object grew.
	if last >= r.size {
		return 0, fmt.Errorf("range read at offset %d: %s %q ends past size %d", r.offset, contentRangeHeader, value, r.size)
	}
	if err := checkContentLength(resp, first, last); err != nil {
		return 0, fmt.Errorf("range read at offset %d: %w", r.offset, err)
	}
	return last, nil
}

func (r *httpReader) Close() error {
	return nil
}
