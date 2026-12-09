package writer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/internal/bloomfilter"
	"github.com/hangxie/parquet-go/v3/internal/cycle"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/reader"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/source/buffer"
)

type flushRow struct {
	Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY, bloomfilter=true"`
	ID   string `parquet:"name=id, type=FIXED_LEN_BYTE_ARRAY, length=4"`
}

func readFlushRows(t *testing.T, data []byte) []flushRow {
	t.Helper()
	pr, pf, err := createTestParquetReader(data, new(flushRow), reader.WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pf.Close() }()
	rows := make([]flushRow, pr.GetNumRows())
	require.NoError(t, pr.ReadWithContext(t.Context(), &rows))
	return rows
}

// TestFlushDropsRowsItCannotWrite pins that a flush writes the rows it can and drops, and names, the rest.
func TestFlushDropsRowsItCannotWrite(t *testing.T) {
	rows := []flushRow{{"a", "0001"}, {"bad", "toolong"}, {"c", "0003"}, {"bad2", "x"}, {"e", "0005"}}
	good := []flushRow{rows[0], rows[2], rows[4]}
	for _, np := range []int64{1, 3} {
		for _, copyRows := range []bool{true, false} {
			t.Run(fmt.Sprintf("np=%d/copy=%t", np, copyRows), func(t *testing.T) {
				pw, buf, err := createTestParquetWriter(new(flushRow), WithNP(np), WithRowCopy(copyRows))
				require.NoError(t, err)
				for _, r := range rows {
					require.NoError(t, pw.WriteWithContext(t.Context(), r))
				}
				err = pw.FlushWithContext(t.Context(), false)
				require.ErrorContains(t, err, "dropped 2 rows that cannot be written")
				require.ErrorContains(t, err, "row 1: ")
				require.ErrorContains(t, err, "value of length 7 does not match column length 4")
				require.ErrorContains(t, err, "row 3: ")
				require.Empty(t, pw.objs)

				// The dropped rows leave nothing behind in the dictionary or the bloom filter.
				var dict []any
				pw.DictRecs.Range(func(_, v any) bool {
					dict = append(dict, v.(*layout.DictRecType).DictSlice...)
					return true
				})
				require.ElementsMatch(t, []any{"a", "c", "e"}, dict)
				require.Len(t, pw.bloomFilters, 1)
				for _, filter := range pw.bloomFilters {
					for value, want := range map[string]bool{"a": true, "e": true, "bad": false, "bad2": false} {
						h, err := bloomfilter.HashValue(value, parquet.Type_BYTE_ARRAY)
						require.NoError(t, err)
						require.Equal(t, want, filter.Check(h), value)
					}
				}

				require.NoError(t, pw.WriteStopWithContext(t.Context()))
				require.Equal(t, int64(3), pw.Footer.NumRows)
				require.Equal(t, good, readFlushRows(t, buf.Bytes()))
			})
		}
	}
}

func TestFlushDropsRowsFromTheCallThatFlushes(t *testing.T) {
	t.Run("write", func(t *testing.T) {
		// A one-byte page makes every Write flush, so the bad row's own Write reports it.
		pw, buf, err := createTestParquetWriter(new(flushRow), WithNP(1), WithPageSize(1))
		require.NoError(t, err)
		require.NoError(t, pw.WriteWithContext(t.Context(), flushRow{"a", "0001"}))
		err = pw.WriteWithContext(t.Context(), flushRow{"bad", "toolong"})
		require.ErrorContains(t, err, "dropped 1 row that cannot be written; row 1: ")
		require.NoError(t, pw.WriteWithContext(t.Context(), flushRow{"c", "0003"}))
		require.NoError(t, pw.WriteStopWithContext(t.Context()))
		require.Equal(t, []flushRow{{"a", "0001"}, {"c", "0003"}}, readFlushRows(t, buf.Bytes()))
	})

	t.Run("numbering continues across flushes", func(t *testing.T) {
		pw, _, err := createTestParquetWriter(new(flushRow), WithNP(1))
		require.NoError(t, err)
		require.NoError(t, pw.WriteWithContext(t.Context(), flushRow{"a", "0001"}))
		require.NoError(t, pw.WriteWithContext(t.Context(), flushRow{"b", "0002"}))
		require.NoError(t, pw.FlushWithContext(t.Context(), true))
		require.NoError(t, pw.WriteWithContext(t.Context(), flushRow{"c", "0003"}))
		require.NoError(t, pw.WriteWithContext(t.Context(), flushRow{"bad", "x"}))
		require.ErrorContains(t, pw.FlushWithContext(t.Context(), false), "; row 3: ")
	})

	t.Run("write stop finishes the file", func(t *testing.T) {
		var buf bytes.Buffer
		pw, err := NewJSONWriterFromWriterWithContext(t.Context(), `{"Tag":"name=parquet-go-root","Fields":[{"Tag":"name=x, type=INT64"}]}`, &buf)
		require.NoError(t, err)
		for i := range 10 {
			require.NoError(t, pw.WriteWithContext(t.Context(), fmt.Sprintf(`{"x":%d}`, i)))
			require.NoError(t, pw.WriteWithContext(t.Context(), fmt.Sprintf(`{"not-x":%d}`, i)))
		}
		err = pw.WriteStopWithContext(t.Context())
		require.ErrorContains(t, err, "dropped 10 rows that cannot be written; row 1: ")
		require.ErrorContains(t, err, "nil value encountered for REQUIRED field")
		require.ErrorContains(t, err, "; and 7 more")
		require.NoError(t, pw.WriteStopWithContext(t.Context()), "the file was finished")

		pr, err := reader.NewParquetReaderWithContext(t.Context(), buffer.NewBufferReaderFromBytes(buf.Bytes()), nil, reader.WithNP(1))
		require.NoError(t, err)
		require.Equal(t, int64(10), pr.GetNumRows())
		require.NoError(t, pr.ReadStopWithContext(t.Context()))
	})
}

func TestFlushKeepsRowsWhenItsContextEnds(t *testing.T) {
	pw, buf, err := createTestParquetWriter(new(flushRow), WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.WriteWithContext(t.Context(), flushRow{"a", "0001"}))
	ctx, cancel := context.WithCancel(t.Context())
	marshal := pw.marshalFunc
	pw.marshalFunc = func(src []any, sh *schema.SchemaHandler) (*map[string]*layout.Table, error) {
		cancel()
		return nil, ctx.Err()
	}
	require.ErrorIs(t, pw.FlushWithContext(ctx, true), context.Canceled)
	require.Len(t, pw.objs, 1)

	pw.marshalFunc = marshal
	require.NoError(t, pw.WriteStopWithContext(t.Context()))
	require.Equal(t, []flushRow{{"a", "0001"}}, readFlushRows(t, buf.Bytes()))
}

func TestFlushWriteFailureLeavesFileIncomplete(t *testing.T) {
	// The first write is the header, so the second, the row group's first page, fails.
	pw, err := NewParquetWriterWithContext(t.Context(), &failOnWriteN{failOn: 2}, new(flushRow), WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.WriteWithContext(t.Context(), flushRow{"a", "0001"}))
	require.ErrorIs(t, pw.FlushWithContext(t.Context(), true), errWrite)

	for name, err := range map[string]error{
		"write":      pw.WriteWithContext(t.Context(), flushRow{"b", "0002"}),
		"flush":      pw.FlushWithContext(t.Context(), true),
		"write stop": pw.WriteStopWithContext(t.Context()),
	} {
		require.ErrorContains(t, err, "file is incomplete", name)
		require.ErrorIs(t, err, errWrite, name)
	}
}

func TestFlushRollsBackAnExistingDictionary(t *testing.T) {
	pw, buf, err := createTestParquetWriter(new(flushRow), WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.WriteWithContext(t.Context(), flushRow{"a", "0001"}))
	require.NoError(t, pw.FlushWithContext(t.Context(), false))
	// "zzz" enters the dictionary before the id column fails, so it must be taken out again.
	require.NoError(t, pw.WriteWithContext(t.Context(), flushRow{"zzz", "toolong"}))
	require.NoError(t, pw.WriteWithContext(t.Context(), flushRow{"b", "0002"}))
	require.ErrorContains(t, pw.FlushWithContext(t.Context(), false), "; row 1: ")

	var dict []any
	pw.DictRecs.Range(func(_, v any) bool {
		dict = append(dict, v.(*layout.DictRecType).DictSlice...)
		return true
	})
	require.Equal(t, []any{"a", "b"}, dict)
	require.NoError(t, pw.WriteStopWithContext(t.Context()))
	require.Equal(t, []flushRow{{"a", "0001"}, {"b", "0002"}}, readFlushRows(t, buf.Bytes()))
}

func TestFlushDroppedRowKeepsItsError(t *testing.T) {
	type variantRow struct {
		V any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	selfMap := map[string]any{}
	selfMap["self"] = selfMap
	pw, _, err := createTestParquetWriter(new(variantRow), WithNP(1), WithRowCopy(false))
	require.NoError(t, err)
	require.NoError(t, pw.WriteWithContext(t.Context(), variantRow{V: int64(1)}))
	require.NoError(t, pw.WriteWithContext(t.Context(), variantRow{V: selfMap}))
	err = pw.WriteStopWithContext(t.Context())
	require.ErrorContains(t, err, "dropped 1 row that cannot be written; row 1: ")
	require.True(t, cycle.IsCycle(err))
	require.Equal(t, int64(1), pw.Footer.NumRows)
}

// TestFlushBatchOnlyFailures covers failures no single row explains, using a marshal stub.
func TestFlushBatchOnlyFailures(t *testing.T) {
	batchErr := errors.New("batch failed")
	rows := []flushRow{{"a", "0001"}, {"b", "0002"}, {"c", "0003"}}
	setup := func(t *testing.T) (*ParquetWriter, func([]any, *schema.SchemaHandler) (*map[string]*layout.Table, error)) {
		pw, _, err := createTestParquetWriter(new(flushRow), WithNP(1))
		require.NoError(t, err)
		for _, r := range rows {
			require.NoError(t, pw.WriteWithContext(t.Context(), r))
		}
		return pw, pw.marshalFunc
	}

	t.Run("passes on retry", func(t *testing.T) {
		pw, marshal := setup(t)
		calls := 0
		pw.marshalFunc = func(src []any, sh *schema.SchemaHandler) (*map[string]*layout.Table, error) {
			calls++
			if calls == 1 {
				return nil, batchErr
			}
			return marshal(src, sh)
		}
		require.NoError(t, pw.FlushWithContext(t.Context(), true))
		require.Equal(t, int64(3), pw.Footer.NumRows)
	})

	t.Run("fails again on retry", func(t *testing.T) {
		pw, marshal := setup(t)
		pw.marshalFunc = func(src []any, sh *schema.SchemaHandler) (*map[string]*layout.Table, error) {
			if len(src) > 1 {
				return nil, batchErr
			}
			return marshal(src, sh)
		}
		err := pw.FlushWithContext(t.Context(), true)
		require.ErrorContains(t, err, "dropped 3 rows that cannot be written; row 0: batch failed; row 1: batch failed; row 2: batch failed")
		require.ErrorIs(t, err, batchErr)
		require.Empty(t, pw.objs)
		pw.marshalFunc = marshal
		require.NoError(t, pw.WriteStopWithContext(t.Context()))
		require.Zero(t, pw.Footer.NumRows)
	})

	t.Run("context ends during the checks", func(t *testing.T) {
		pw, marshal := setup(t)
		ctx, cancel := context.WithCancel(t.Context())
		pw.marshalFunc = func(src []any, sh *schema.SchemaHandler) (*map[string]*layout.Table, error) {
			if len(src) == 1 {
				cancel()
			}
			return nil, batchErr
		}
		err := pw.FlushWithContext(ctx, true)
		require.ErrorIs(t, err, batchErr)
		require.NotContains(t, err.Error(), "dropped")
		require.Len(t, pw.objs, 3)
		pw.marshalFunc = marshal
		require.NoError(t, pw.WriteStopWithContext(t.Context()))
		require.Equal(t, int64(3), pw.Footer.NumRows)
	})
}
