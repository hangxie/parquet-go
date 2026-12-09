package writer

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/hangxie/parquet-go/v3/internal/layout"
)

// maxListedRows caps how many dropped rows an error describes.
const maxListedRows = 3

// rowError is a row a flush dropped, numbered from zero in the order the writer accepted rows.
type rowError struct {
	row int64
	err error
}

// droppedRows reports the rows a flush could not write; every row it does not name was written.
type droppedRows []rowError

func (d droppedRows) Error() string {
	var b strings.Builder
	noun := "rows"
	if len(d) == 1 {
		noun = "row"
	}
	fmt.Fprintf(&b, "dropped %d %s that cannot be written", len(d), noun)
	for i, r := range d {
		if i == maxListedRows {
			fmt.Fprintf(&b, "; and %d more", len(d)-i)
			break
		}
		fmt.Fprintf(&b, "; row %d: %v", r.row, r.err)
	}
	return b.String()
}

func (d droppedRows) Unwrap() []error {
	errs := make([]error, len(d))
	for i, r := range d {
		errs[i] = r.err
	}
	return errs
}

func isDroppedRows(err error) bool {
	var d droppedRows
	return errors.As(err, &d)
}

// dropRows writes the buffered rows that convert on their own and drops the rest, since batchErr spoiled the batch.
func (pw *ParquetWriter) dropRows(batchErr error) error {
	first := pw.rowsBuffered - int64(len(pw.objs))
	var dropped droppedRows
	good := make([]any, 0, len(pw.objs))
	goodRows := make([]int64, 0, len(pw.objs))
	for i, obj := range pw.objs {
		if err := pw.checkRow(obj); err != nil {
			dropped = append(dropped, rowError{first + int64(i), err})
			continue
		}
		good = append(good, obj)
		goodRows = append(goodRows, first+int64(i))
	}
	if pw.context().Err() != nil {
		// The checks may have failed only because the context ended, so no row is blamed.
		return fmt.Errorf("flush objects: %w", batchErr)
	}
	if len(good) > 0 {
		batch, err := pw.convertRows(good)
		if err != nil {
			// No single row explains the failure, so the rows that passed alone are dropped with it.
			for _, row := range goodRows {
				dropped = append(dropped, rowError{row, err})
			}
			slices.SortFunc(dropped, func(a, b rowError) int { return cmp.Compare(a.row, b.row) })
		} else {
			pw.commitBatch(batch, len(good))
		}
	}
	if len(dropped) == 0 {
		return nil
	}
	return dropped
}

// checkRow converts obj alone, without touching the writer's pages or dictionaries, and reports why it fails.
func (pw *ParquetWriter) checkRow(obj any) error {
	tableMap, err := pw.marshalFunc([]any{obj}, pw.SchemaHandler)
	if err != nil {
		return err
	}
	for name, table := range *tableMap {
		if !usesDictionaryEncoding(table) {
			_, err = pw.convertTableToPages(name, table)
		} else {
			dictRec := layout.NewDictRecWithLimit(*table.Schema.Type, pw.maxDictionarySize)
			_, err = pw.dictTableToPages(dictRec, name, table, pw.tableCompressionCodec(table), pw.compressorForColumn(name))
		}
		if err != nil {
			return err
		}
	}
	return nil
}
