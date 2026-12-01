package http

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// contentRangeValue returns the response's Content-Range, rejecting several since they make the served range ambiguous.
func contentRangeValue(resp *http.Response) (string, error) {
	values := resp.Header.Values(contentRangeHeader)
	if len(values) > 1 {
		return "", fmt.Errorf("%d %s headers %q", len(values), contentRangeHeader, values)
	}
	return resp.Header.Get(contentRangeHeader), nil
}

// unknownSize is what parseContentRange returns for a "*" complete length.
const unknownSize = -1

// parseContentRange returns the first and last byte offsets and the complete length of a "bytes first-last/length" value.
func parseContentRange(value string) (int64, int64, int64, error) {
	unit, spec, _ := strings.Cut(value, " ")
	span, sizeText, hasSize := strings.Cut(spec, "/")
	firstText, lastText, hasDash := strings.Cut(span, "-")
	first, firstErr := parsePosition(firstText)
	last, lastErr := parsePosition(lastText)
	size, sizeErr := int64(unknownSize), error(nil)
	if sizeText != "*" {
		size, sizeErr = parsePosition(sizeText)
	}

	// Range units are case-insensitive (RFC 9110 section 14.1), and a valid
	// range has first <= last < complete length (section 14.4).
	valid := strings.EqualFold(unit, "bytes") && hasSize && hasDash &&
		firstErr == nil && lastErr == nil && sizeErr == nil &&
		first <= last && (size == unknownSize || last < size)
	if !valid {
		return 0, 0, 0, fmt.Errorf("invalid %s %q", contentRangeHeader, value)
	}
	return first, last, size, nil
}

// parsePosition parses an unsigned decimal that fits in int64, the only form RFC 9110 allows for positions and lengths.
func parsePosition(text string) (int64, error) {
	v, err := strconv.ParseUint(text, 10, 63)
	return int64(v), err
}

// checkContentLength rejects a declared Content-Length that differs from the length of the range first-last.
func checkContentLength(resp *http.Response, first, last int64) error {
	if resp.ContentLength >= 0 && resp.ContentLength != last-first+1 {
		return fmt.Errorf("Content-Length %d does not match %s %q", resp.ContentLength, contentRangeHeader, resp.Header.Get(contentRangeHeader))
	}
	return nil
}
