package http

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseContentRange(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  [3]int64 // first, last, size
		err   bool
	}{
		{name: "known_size", value: "bytes 10-14/85", want: [3]int64{10, 14, 85}},
		{name: "unknown_size", value: "bytes 10-14/*", want: [3]int64{10, 14, unknownSize}},
		{name: "mixed_case_unit", value: "Bytes 0-0/1", want: [3]int64{0, 0, 1}},
		{name: "max_position", value: "bytes 0-9223372036854775806/9223372036854775807", want: [3]int64{0, 9223372036854775806, 9223372036854775807}},
		{name: "empty", value: "", err: true},
		{name: "other_unit", value: "items 10-14/85", err: true},
		{name: "unit_without_space", value: "bytes10-14/85", err: true},
		{name: "unsatisfied_range", value: "bytes */85", err: true},
		{name: "missing_size", value: "bytes 10-14", err: true},
		{name: "missing_dash", value: "bytes 10/85", err: true},
		{name: "signed_first", value: "bytes +10-14/85", err: true},
		{name: "negative_size", value: "bytes 0-0/-1", err: true},
		{name: "position_overflow", value: "bytes 0-9223372036854775808/*", err: true},
		{name: "last_before_first", value: "bytes 10-9/85", err: true},
		{name: "last_at_size", value: "bytes 10-14/14", err: true},
		{name: "zero_size", value: "bytes 0-0/0", err: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			first, last, size, err := parseContentRange(tt.value)
			if tt.err {
				require.ErrorContains(t, err, "invalid Content-Range")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, [3]int64{first, last, size})
		})
	}
}

func TestContentRangeValue(t *testing.T) {
	tests := []struct {
		name   string
		values []string
		want   string
		errMsg string
	}{
		{name: "missing", values: nil, want: ""},
		{name: "one", values: []string{"bytes 10-14/85"}, want: "bytes 10-14/85"},
		{name: "two", values: []string{"bytes 10-14/85", "bytes 20-24/85"}, errMsg: `2 Content-Range headers ["bytes 10-14/85" "bytes 20-24/85"]`},
		{name: "two_identical", values: []string{"bytes 10-14/85", "bytes 10-14/85"}, errMsg: "2 Content-Range headers"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := &http.Response{Header: http.Header{}}
			for _, v := range tt.values {
				resp.Header.Add("Content-Range", v)
			}
			got, err := contentRangeValue(resp)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestCheckContentLength(t *testing.T) {
	tests := []struct {
		name          string
		contentLength int64
		err           bool
	}{
		{name: "matches_range", contentLength: 5},
		{name: "unknown", contentLength: -1},
		{name: "shorter", contentLength: 4, err: true},
		{name: "longer", contentLength: 6, err: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := &http.Response{ContentLength: tt.contentLength, Header: http.Header{}}
			resp.Header.Set("Content-Range", "bytes 10-14/85")
			err := checkContentLength(resp, 10, 14)
			if tt.err {
				require.ErrorContains(t, err, `does not match Content-Range "bytes 10-14/85"`)
				return
			}
			require.NoError(t, err)
		})
	}
}
