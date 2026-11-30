//go:build !no_zstd
// +build !no_zstd

package compress

import (
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/klauspost/compress/zstd"

	"github.com/hangxie/parquet-go/v3/parquet"
)

func init() {
	enc, _ := zstd.NewWriter(nil, zstd.WithZeroFrames(true))
	defaultCodecs[parquet.CompressionCodec_ZSTD] = &codec{
		compress: func(buf []byte) ([]byte, error) {
			return enc.EncodeAll(buf, nil), nil
		},
		uncompress: zstdUncompress,
	}
	codecFactories[parquet.CompressionCodec_ZSTD] = newZSTDCompressor
}

var (
	zstdBounded, _   = zstd.NewReader(nil, zstd.WithDecodeAllCapLimit(true))
	zstdUnlimited, _ = zstd.NewReader(nil)
)

func zstdUncompress(buf []byte, maxSize int64) ([]byte, error) {
	if maxSize < 0 {
		out, err := zstdUnlimited.DecodeAll(buf, nil)
		if err != nil {
			return nil, fmt.Errorf("zstd decode: %w", err)
		}
		return out, nil
	}

	// Each encoded block needs at least four bytes to produce up to 128 KiB.
	const maxExpansion = (128 << 10) / 4
	limit := min(maxSize, int64(math.MaxInt))
	if int64(len(buf)) <= math.MaxInt64/maxExpansion {
		limit = min(limit, int64(len(buf))*maxExpansion)
	}
	var h zstd.Header
	if h.Decode(buf) == nil && h.HasFCS && h.FrameContentSize > uint64(maxSize) {
		return nil, &outputSizeError{fmt.Sprintf("zstd frame content size %d", h.FrameContentSize), maxSize}
	}
	out, err := zstdBounded.DecodeAll(buf, make([]byte, 0, limit))
	if err == nil {
		return out, nil
	}
	if limit == maxSize {
		if errors.Is(err, zstd.ErrDecoderSizeExceeded) {
			return nil, &outputSizeError{"zstd output", limit}
		}
		// Sequence decoding can report a short destination as an oversized block.
		if strings.HasPrefix(err.Error(), "output bigger than max block size (") {
			return nil, &outputSizeError{"invalid zstd block or decompression output", limit}
		}
	}
	return nil, fmt.Errorf("zstd decode: %w", err)
}

func newZSTDCompressor(level *int) (*codec, error) {
	opts := []zstd.EOption{
		zstd.WithZeroFrames(true),
	}
	if level != nil {
		opts = append(opts, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(*level)))
	}
	enc, err := zstd.NewWriter(nil, opts...)
	if err != nil {
		return nil, fmt.Errorf("create zstd encoder: %w", err)
	}
	return &codec{
		compress: func(buf []byte) ([]byte, error) {
			return enc.EncodeAll(buf, nil), nil
		},
		uncompress: zstdUncompress,
	}, nil
}
