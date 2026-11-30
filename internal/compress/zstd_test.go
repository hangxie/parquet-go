package compress

import (
	"bytes"
	"math/rand/v2"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/parquet"
)

func TestCodec_ZSTD(t *testing.T) {
	c := DefaultCompressor()
	raw := []byte{1, 2, 3}
	compressed := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x4, 0x0, 0x19, 0x0, 0x0, 0x1, 0x2, 0x3, 0xa5, 0xe5, 0x4e, 0xc}

	actual, err := c.Compress(raw, parquet.CompressionCodec_ZSTD)
	require.NoError(t, err)
	require.Equal(t, compressed, actual)

	uncompressed, err := c.Uncompress(compressed, parquet.CompressionCodec_ZSTD)
	require.NoError(t, err)
	require.Equal(t, raw, uncompressed)

	for _, limit := range []int64{DefaultMaxDecompressedSize, NoSizeLimit} {
		_, err = c.WithMaxDecompressedSize(limit).Uncompress([]byte{0}, parquet.CompressionCodec_ZSTD)
		require.ErrorContains(t, err, "zstd decode: unexpected EOF")
	}
}

func TestZstdCompressionLevel(t *testing.T) {
	t.Run("valid level round-trip", func(t *testing.T) {
		c, err := NewCompressor(WithCompressionLevel(parquet.CompressionCodec_ZSTD, 10))
		require.NoError(t, err)

		input := []byte("test data for zstd level testing, needs enough data to compress")
		compressed, err := c.Compress(input, parquet.CompressionCodec_ZSTD)
		require.NoError(t, err)
		require.NotNil(t, compressed)

		output, err := c.Uncompress(compressed, parquet.CompressionCodec_ZSTD)
		require.NoError(t, err)
		require.Equal(t, input, output)
	})

	t.Run("different levels produce valid output", func(t *testing.T) {
		for _, level := range []int{1, 5, 15, 22} {
			c, err := NewCompressor(WithCompressionLevel(parquet.CompressionCodec_ZSTD, level))
			require.NoError(t, err)

			input := []byte("test data for zstd level testing, needs enough data to compress")
			compressed, err := c.Compress(input, parquet.CompressionCodec_ZSTD)
			require.NoError(t, err)

			output, err := c.Uncompress(compressed, parquet.CompressionCodec_ZSTD)
			require.NoError(t, err)
			require.Equal(t, input, output)
		}
	})
}

func TestZstdSizeLimitBeforeDecode(t *testing.T) {
	// Compress data large enough to exceed a small limit
	input := make([]byte, 5000)
	for i := range input {
		input[i] = byte(i % 10)
	}

	compressed, err := DefaultCompressor().Compress(input, parquet.CompressionCodec_ZSTD)
	require.NoError(t, err)

	// Zstd frame header declares frame content size — the check should
	// reject it before decoding
	smallLimit, err := NewCompressor(WithMaxDecompressedSize(100))
	require.NoError(t, err)

	_, err = smallLimit.Uncompress(compressed, parquet.CompressionCodec_ZSTD)
	require.ErrorIs(t, err, ErrDecompressedSizeExceeded)
	require.Contains(t, err.Error(), "zstd frame content size")
}

func TestZstdConcatenatedFramesStopAtLimit(t *testing.T) {
	c := DefaultCompressor()
	frame, err := c.Compress([]byte("page"), parquet.CompressionCodec_ZSTD)
	require.NoError(t, err)
	// The second frame exceeds the declaration before the invalid trailing frame.
	buf := append(append([]byte{}, frame...), frame...)
	got, err := c.UncompressWithExpectedSize(buf, parquet.CompressionCodec_ZSTD, 8)
	require.NoError(t, err)
	require.Equal(t, []byte("pagepage"), got)
	buf = append(buf, 0xff)
	_, err = c.UncompressWithExpectedSize(buf, parquet.CompressionCodec_ZSTD, 4)
	require.ErrorContains(t, err, "exceeds declared page size")
}

func zstdStream(tb testing.TB, data []byte) []byte {
	tb.Helper()
	var buf bytes.Buffer
	w, err := zstd.NewWriter(&buf)
	require.NoError(tb, err)
	_, err = w.Write(data)
	require.NoError(tb, err)
	require.NoError(tb, w.Flush())
	require.NoError(tb, w.Close())
	var h zstd.Header
	require.NoError(tb, h.Decode(buf.Bytes()))
	require.False(tb, h.HasFCS)
	return buf.Bytes()
}

func BenchmarkZstdDeclaredPage(b *testing.B) {
	c := DefaultCompressor()
	page := bytes.Repeat([]byte("page"), 1<<18)
	withSize, err := c.Compress(page, parquet.CompressionCodec_ZSTD)
	require.NoError(b, err)
	for _, tc := range []struct {
		name string
		buf  []byte
	}{
		{"with-content-size", withSize},
		{"without-content-size", zstdStream(b, page)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(page)))
			b.ReportAllocs()
			for b.Loop() {
				_, err := c.UncompressWithExpectedSize(tc.buf, parquet.CompressionCodec_ZSTD, int64(len(page)))
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestZstdStreamWithoutContentSize(t *testing.T) {
	// Repeated values amid pseudo-random bytes exercise compressed blocks with long literal runs.
	data := make([]byte, 1<<20)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range data {
		data[i] = byte(rng.Uint32())
		if i%16 < 4 {
			data[i] = 0
		}
	}
	c := DefaultCompressor()
	for _, size := range []int{128 << 10, 200 << 10, len(data)} {
		page := data[:size]
		buf := zstdStream(t, page)
		got, err := c.UncompressWithExpectedSize(buf, parquet.CompressionCodec_ZSTD, int64(size))
		require.NoError(t, err)
		require.Equal(t, page, got)
		unlimited := c.WithMaxDecompressedSize(NoSizeLimit)
		got, err = unlimited.Uncompress(buf, parquet.CompressionCodec_ZSTD)
		require.NoError(t, err)
		require.Equal(t, page, got)
		// A short destination inside a compressed block can produce a distinct decoder error.
		_, err = c.UncompressWithExpectedSize(buf, parquet.CompressionCodec_ZSTD, 1000)
		require.ErrorContains(t, err, "exceeds declared page size 1000")
		_, err = c.UncompressWithExpectedSize(buf, parquet.CompressionCodec_ZSTD, int64(size)-1)
		require.ErrorContains(t, err, "exceeds declared page size")
	}
}
