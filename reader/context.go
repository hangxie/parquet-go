package reader

import (
	"context"
	"fmt"
)

func (pr *ParquetReader) context() context.Context {
	if pr.ctx == nil {
		return context.Background()
	}
	return pr.ctx
}

func (pr *ParquetReader) defaultContext() context.Context {
	if pr.defaultCtx == nil {
		return context.Background()
	}
	return pr.defaultCtx
}

func (pr *ParquetReader) setContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pr.ctx = ctx
	for _, cb := range pr.ColumnBuffers {
		if cb == nil {
			continue
		}
		cb.PageReadOptions.Context = ctx
	}
	return nil
}

// setCursorContext prepares a column read or skip, which a failed row operation blocks.
func (pr *ParquetReader) setCursorContext(ctx context.Context) error {
	if pr.resetRequired {
		return ErrResetRequired
	}
	return pr.setContext(ctx)
}

// setRowCursorContext prepares a row read or skip, which any failed operation blocks since it moves every column.
func (pr *ParquetReader) setRowCursorContext(ctx context.Context) error {
	if pr.rowResetRequired {
		return ErrResetRequired
	}
	return pr.setCursorContext(ctx)
}

func (pr *ParquetReader) requireReset(cause error) error {
	pr.resetRequired = true
	return fmt.Errorf("%w: %w", ErrResetRequired, cause)
}

// invalidateColumn blocks cb until its buffer is replaced, and row operations until a reset realigns every column.
func (pr *ParquetReader) invalidateColumn(cb *ColumnBufferType, cause error) error {
	cb.cursorInvalid = true
	pr.rowResetRequired = true
	return fmt.Errorf("%w: %w", ErrResetRequired, cause)
}
