package reader

import (
	"context"
	"fmt"

	"golang.org/x/sync/errgroup"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/source"
)

// NewParquetColumnReader creates a parquet column reader.
//
// Deprecated: use NewParquetColumnReaderWithContext.
func NewParquetColumnReader(pFile source.ParquetFileReader, opts ...ReaderOption) (*ParquetReader, error) {
	return NewParquetColumnReaderWithContext(context.Background(), pFile, opts...)
}

// NewParquetColumnReaderWithContext creates a parquet column reader using ctx.
func NewParquetColumnReaderWithContext(ctx context.Context, pFile source.ParquetFileReader, opts ...ReaderOption) (*ParquetReader, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	res := new(ParquetReader)
	res.PFile = pFile
	res.defaultCtx = ctx
	res.ctx = ctx

	if err := applyReaderDefaults(res, opts); err != nil {
		return nil, fmt.Errorf("apply reader options: %w", err)
	}
	if err := res.ReadFooterWithContext(ctx); err != nil {
		return nil, fmt.Errorf("read footer: %w", err)
	}
	res.ColumnBuffers = make(map[string]*ColumnBufferType)
	res.SchemaHandler = res.fileSchemaHandler()
	if err := res.validateColumnKeyPaths(); err != nil {
		return res, err
	}

	return res, nil
}

// SkipRows skips num rows across all value columns in parallel.
//
// Deprecated: use SkipRowsWithContext.
func (pr *ParquetReader) SkipRows(num int64) error {
	return pr.SkipRowsWithContext(pr.defaultContext(), num)
}

// SkipRowsWithContext skips num rows across all value columns using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) SkipRowsWithContext(ctx context.Context, num int64) error {
	if err := pr.setRowCursorContext(ctx); err != nil {
		return err
	}
	if num <= 0 {
		return nil
	}
	if len(pr.SchemaHandler.ValueColumns) == 0 {
		pr.noColumnRowsRead += min(num, pr.noColumnRowsLeft())
		return nil
	}

	for _, pathStr := range pr.SchemaHandler.ValueColumns {
		if _, ok := pr.ColumnBuffers[pathStr]; !ok {
			cb, err := pr.newColumnBuffer(pathStr)
			if err != nil {
				return fmt.Errorf("create column buffer for %s: %w", columnDisplayName(pr.SchemaHandler, pathStr), err)
			}
			pr.ColumnBuffers[pathStr] = cb
		}
	}

	started, err := pr.visitColumns("", func(path string) error {
		if _, err := pr.ColumnBuffers[path].SkipRows(num); err != nil {
			return fmt.Errorf("skip rows for column %s: %w", columnDisplayName(pr.SchemaHandler, path), err)
		}
		return nil
	})
	if err != nil && started && !pr.resetRequired {
		return pr.requireReset(err)
	}
	return err
}

// visitColumns reports whether any column operation started and invalidates the cursor if one failed.
func (pr *ParquetReader) visitColumns(prefix string, visit func(string) error) (bool, error) {
	g, ctx := errgroup.WithContext(pr.context())
	slots := make(chan struct{}, max(1, pr.np))
	started := false
	var dispatchErr error
	for path := range pr.ColumnBuffers {
		if prefix != "" && !common.IsChildPath(prefix, path) {
			continue
		}
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
		}
		if dispatchErr = ctx.Err(); dispatchErr != nil {
			break
		}
		started = true
		g.Go(func() error {
			defer func() { <-slots }()
			return visit(path)
		})
	}
	if err := g.Wait(); err != nil {
		return started, pr.requireReset(err)
	}
	return started, dispatchErr
}

// SkipRowsByPath skips num rows in the column identified by pathStr. pathStr
// components must be separated by common.ParGoPathDelimiter (build it with
// common.PathToStr); "." is an ordinary character in a name, not a separator.
//
// Deprecated: use SkipRowsByPathWithContext.
func (pr *ParquetReader) SkipRowsByPath(pathStr string, num int64) error {
	return pr.SkipRowsByPathWithContext(pr.defaultContext(), pathStr, num)
}

// SkipRowsByPathWithContext skips rows in a column using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) SkipRowsByPathWithContext(ctx context.Context, pathStr string, num int64) error {
	if err := pr.setCursorContext(ctx); err != nil {
		return err
	}

	if pr.SchemaHandler == nil {
		return fmt.Errorf("SchemaHandler is nil")
	}

	pathStr, err := pr.SchemaHandler.ConvertToInPathStr(pathStr)
	if num <= 0 || len(pathStr) <= 0 || err != nil {
		if err != nil {
			return fmt.Errorf("convert path: %w", err)
		}
		return nil
	}

	if _, ok := pr.SchemaHandler.MapIndex[pathStr]; !ok {
		return fmt.Errorf("path %s not found", columnDisplayName(pr.SchemaHandler, pathStr))
	}

	if pr.ColumnBuffers == nil {
		return fmt.Errorf("ColumnBuffers is nil")
	}

	if _, ok := pr.ColumnBuffers[pathStr]; !ok {
		cb, err := pr.newColumnBuffer(pathStr)
		if err != nil {
			return fmt.Errorf("init column buffer for %v: %w", columnDisplayName(pr.SchemaHandler, pathStr), err)
		}
		pr.ColumnBuffers[pathStr] = cb
	}

	if cb, ok := pr.ColumnBuffers[pathStr]; !ok {
		return fmt.Errorf("path %s not found", columnDisplayName(pr.SchemaHandler, pathStr))
	} else if cb.cursorInvalid {
		return ErrResetRequired
	} else if _, err := cb.SkipRows(int64(num)); err != nil {
		return pr.invalidateColumn(cb, fmt.Errorf("skip rows by path %v: %w", columnDisplayName(pr.SchemaHandler, pathStr), err))
	}

	return nil
}

// SkipRowsByIndex skips rows by index and returns any errors encountered.
// This is the error-returning version of SkipRowsByIndex.
//
// Deprecated: use SkipRowsByIndexWithContext.
func (pr *ParquetReader) SkipRowsByIndex(index, num int64) error {
	return pr.SkipRowsByIndexWithContext(pr.defaultContext(), index, num)
}

// SkipRowsByIndexWithContext skips rows by column index using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) SkipRowsByIndexWithContext(ctx context.Context, index, num int64) error {
	if err := pr.setCursorContext(ctx); err != nil {
		return err
	}
	if pr.SchemaHandler == nil {
		return fmt.Errorf("SchemaHandler is nil")
	}
	if index < 0 || index >= int64(len(pr.SchemaHandler.ValueColumns)) {
		return fmt.Errorf("index %d out of range [0, %d)", index, len(pr.SchemaHandler.ValueColumns))
	}
	pathStr := pr.SchemaHandler.ValueColumns[index]
	if err := pr.SkipRowsByPathWithContext(ctx, pathStr, num); err != nil {
		return fmt.Errorf("skip rows by path %s: %w", columnDisplayName(pr.SchemaHandler, pathStr), err)
	}
	return nil
}

// ReadColumnByPath reads column by path in schema. pathStr components must be
// separated by common.ParGoPathDelimiter (build it with common.PathToStr); "." is
// an ordinary character in a name, not a separator.
//
// Deprecated: use ReadColumnByPathWithContext.
func (pr *ParquetReader) ReadColumnByPath(pathStr string, num int64) (values []any, rls, dls []int32, err error) {
	return pr.ReadColumnByPathWithContext(pr.defaultContext(), pathStr, num)
}

// ReadColumnByPathWithContext reads a column by path using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) ReadColumnByPathWithContext(ctx context.Context, pathStr string, num int64) (values []any, rls, dls []int32, err error) {
	if err := pr.setCursorContext(ctx); err != nil {
		return nil, nil, nil, err
	}

	pathStr, err = pr.SchemaHandler.ConvertToInPathStr(pathStr)
	if num <= 0 || len(pathStr) <= 0 || err != nil {
		if err != nil {
			return []any{}, []int32{}, []int32{}, fmt.Errorf("convert path: %w", err)
		}
		return []any{}, []int32{}, []int32{}, nil
	}

	if _, ok := pr.SchemaHandler.MapIndex[pathStr]; !ok {
		return []any{}, []int32{}, []int32{}, fmt.Errorf("path %s not found", columnDisplayName(pr.SchemaHandler, pathStr))
	}

	if _, ok := pr.ColumnBuffers[pathStr]; !ok {
		cb, err := pr.newColumnBuffer(pathStr)
		if err != nil {
			return []any{}, []int32{}, []int32{}, fmt.Errorf("init column buffer for %s: %w", columnDisplayName(pr.SchemaHandler, pathStr), err)
		}
		pr.ColumnBuffers[pathStr] = cb
	}

	if cb, ok := pr.ColumnBuffers[pathStr]; ok {
		if cb.cursorInvalid {
			return nil, nil, nil, ErrResetRequired
		}
		table, _, rerr := cb.ReadRows(int64(num))
		if rerr != nil {
			return []any{}, []int32{}, []int32{}, pr.invalidateColumn(cb, fmt.Errorf("read rows %v: %w", columnDisplayName(pr.SchemaHandler, pathStr), rerr))
		}
		return pr.inspectionValues(table.Values), table.RepetitionLevels, table.DefinitionLevels, nil
	}
	return []any{}, []int32{}, []int32{}, fmt.Errorf("path %s not found", columnDisplayName(pr.SchemaHandler, pathStr))
}

// ReadColumnByIndex reads column by index. The index of first column is 0.
//
// Deprecated: use ReadColumnByIndexWithContext.
func (pr *ParquetReader) ReadColumnByIndex(index, num int64) ([]any, []int32, []int32, error) {
	return pr.ReadColumnByIndexWithContext(pr.defaultContext(), index, num)
}

// ReadColumnByIndexWithContext reads a column by index using ctx. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) ReadColumnByIndexWithContext(ctx context.Context, index, num int64) ([]any, []int32, []int32, error) {
	if err := pr.setCursorContext(ctx); err != nil {
		return nil, nil, nil, err
	}
	if index < 0 || index >= int64(len(pr.SchemaHandler.ValueColumns)) {
		return nil, nil, nil, fmt.Errorf("index %v out of range [0, %v)", index, len(pr.SchemaHandler.ValueColumns))
	}
	pathStr := pr.SchemaHandler.ValueColumns[index]
	values, rls, dls, err := pr.ReadColumnByPathWithContext(ctx, pathStr, num)
	if err != nil {
		return values, rls, dls, fmt.Errorf("read column by index %v: %w", index, err)
	}
	return values, rls, dls, nil
}
