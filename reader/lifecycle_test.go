package reader

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/source"
)

type closeErrorReader struct{}

func (closeErrorReader) Read([]byte) (int, error) { return 0, io.EOF }

func (closeErrorReader) Seek(int64, int) (int64, error) { return 0, nil }

func (closeErrorReader) Close() error { return io.ErrClosedPipe }

func (r closeErrorReader) Open(string) (source.ParquetFileReader, error) { return r, nil }

func (r closeErrorReader) Clone() (source.ParquetFileReader, error) { return r, nil }

type closeTrackingFile struct {
	closeErrorReader
	closed bool
}

func (f *closeTrackingFile) Close() error {
	f.closed = true
	return nil
}

func TestLifecycleWithAlreadyCancelledContext(t *testing.T) {
	tests := []struct {
		name       string
		run        func(*ParquetReader, context.Context) error
		wantClosed bool
	}{
		{name: "reset", run: func(pr *ParquetReader, ctx context.Context) error { return pr.ResetWithContext(ctx) }},
		{name: "stop", wantClosed: true, run: func(pr *ParquetReader, ctx context.Context) error { return pr.ReadStopWithContext(ctx) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			files := []*closeTrackingFile{{}, {}}
			pr := &ParquetReader{ColumnBuffers: map[string]*ColumnBufferType{
				"first":  {PFile: files[0]},
				"second": {PFile: files[1]},
			}}
			require.ErrorIs(t, tt.run(pr, ctx), context.Canceled)
			for _, file := range files {
				require.Equal(t, tt.wantClosed, file.closed)
			}
		})
	}
}

func TestLifecycleWithContextCloseErrors(t *testing.T) {
	tests := []struct {
		name string
		run  func(*ParquetReader) error
	}{
		{name: "reset", run: func(pr *ParquetReader) error { return pr.ResetWithContext(context.Background()) }},
		{name: "stop", run: func(pr *ParquetReader) error { return pr.ReadStopWithContext(context.Background()) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pr := &ParquetReader{ColumnBuffers: map[string]*ColumnBufferType{
				"column": {PFile: closeErrorReader{}},
			}}
			err := tt.run(pr)
			require.Error(t, err)
			require.True(t, errors.Is(err, io.ErrClosedPipe))
		})
	}
}

type cancelOnColumnOpen struct {
	source.ParquetFileReader
	remaining int
	cancel    context.CancelFunc
}

func (r *cancelOnColumnOpen) Clone() (source.ParquetFileReader, error) {
	clone, err := r.ParquetFileReader.Clone()
	r.remaining--
	if err == nil && r.remaining == 0 {
		return cancelAfterSeek{clone, r.cancel}, nil
	}
	return clone, err
}

type cancelAfterSeek struct {
	source.ParquetFileReader
	cancel context.CancelFunc
}

func (f cancelAfterSeek) Seek(offset int64, whence int) (int64, error) {
	pos, err := f.ParquetFileReader.Seek(offset, whence)
	f.cancel()
	return pos, err
}

type cancelDuringClose struct {
	source.ParquetFileReader
	cancel context.CancelFunc
}

func (f cancelDuringClose) Close() error {
	f.cancel()
	return f.ParquetFileReader.Close()
}

func TestAlreadyCancelledResetPreservesPosition(t *testing.T) {
	pr := newCancellationReader(t)
	rows := make([]cancellationRow, 1)
	require.NoError(t, pr.ReadWithContext(t.Context(), &rows))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := pr.ResetWithContext(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, ErrResetRequired)
	require.NoError(t, pr.ReadWithContext(t.Context(), &rows))
	require.Equal(t, []cancellationRow{{1, 1, 1}}, rows)
}

func TestCancelledResetRequiresRecovery(t *testing.T) {
	for _, stage := range []string{"closing", "after first replacement"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			pr := newCancellationReader(t)
			rows := make([]cancellationRow, 3)
			require.NoError(t, pr.ReadWithContext(ctx, &rows))
			resetCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			if stage == "closing" {
				for _, cb := range pr.ColumnBuffers {
					cb.PFile = cancelDuringClose{cb.PFile, cancel}
				}
			} else {
				pr.PFile = &cancelOnColumnOpen{pr.PFile, 1, cancel}
			}
			err := pr.ResetWithContext(resetCtx)
			require.ErrorIs(t, err, context.Canceled)
			require.ErrorIs(t, err, ErrResetRequired)
			requireResetForCursorOperations(t, pr)
			require.NoError(t, pr.ResetWithContext(ctx))
			require.NoError(t, pr.ReadWithContext(ctx, &rows))
			require.Equal(t, []cancellationRow{{0, 0, 0}, {1, 1, 1}, {2, 2, 2}}, rows)
		})
	}
}
