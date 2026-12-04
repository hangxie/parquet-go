package reader

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/source/buffer"
	"github.com/hangxie/parquet-go/v3/writer"
)

func TestReaderColumnSchemaMismatch(t *testing.T) {
	type group struct {
		Value int64 `parquet:"name=value, type=INT64"`
	}
	type row struct {
		Items []group `parquet:"name=items, repetitiontype=REPEATED"`
		Group *group  `parquet:"name=group"`
		Code  string  `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=4"`
	}
	ctx := context.Background()
	for _, count := range []int{0, 1} {
		var buf bytes.Buffer
		pw, err := writer.NewParquetWriterFromWriterWithContext(ctx, &buf, new(row))
		require.NoError(t, err)
		if count > 0 {
			require.NoError(t, pw.WriteWithContext(ctx, row{Items: []group{{Value: 1}, {Value: 2}}, Group: &group{Value: 1 << 33}, Code: "abcd"}))
		}
		require.NoError(t, pw.WriteStopWithContext(ctx))
		t.Run(fmt.Sprintf("%d-rows/compatible-projection", count), func(t *testing.T) {
			type projected struct {
				Renamed string `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=4"`
			}
			f := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
			t.Cleanup(func() { require.NoError(t, f.Close()) })
			pr, err := NewParquetReaderWithContext(ctx, f, new(projected))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, pr.ReadStopWithContext(ctx)) })
			pr.RenameSchema()
			require.NoError(t, pr.ResetWithContext(ctx))
			rows := make([]projected, count)
			require.NoError(t, pr.ReadWithContext(ctx, &rows))
			if count > 0 {
				require.Equal(t, "abcd", rows[0].Renamed)
			}
		})
		for _, tc := range []struct {
			name             string
			obj              any
			column, mismatch string
		}{
			{"type", new(struct {
				Code int32 `parquet:"name=code, type=INT32"`
			}), "code", "physical type"},
			{"missing", new(struct {
				Missing string `parquet:"name=missing, type=BYTE_ARRAY"`
			}), "missing", "column not found"},
			{"moved repeated", `{"Tag":"name=root","Fields":[{"Tag":"name=items","Fields":[{"Tag":"name=value, type=INT64, repetitiontype=REPEATED"}]}]}`, "items.value", "REQUIRED in reader schema, REPEATED in file"},
			{"moved optional", `{"Tag":"name=root","Fields":[{"Tag":"name=group","Fields":[{"Tag":"name=value, type=INT64, repetitiontype=OPTIONAL"}]}]}`, "group.value", "OPTIONAL"},
			{"width", `{"Tag":"name=root","Fields":[{"Tag":"name=code, type=FIXED_LEN_BYTE_ARRAY, length=8"}]}`, "code", "length"},
			{"definition", new(struct {
				Group group `parquet:"name=group"`
			}), "value", "REQUIRED in reader schema, OPTIONAL in file"},
			{"repetition", `{"Tag":"name=root","Fields":[{"Tag":"name=group, repetitiontype=REPEATED","Fields":[{"Tag":"name=value, type=INT64"}]}]}`, "value", "REPEATED in reader schema, OPTIONAL in file"},
		} {
			t.Run(fmt.Sprintf("%d-rows/%s", count, tc.name), func(t *testing.T) {
				f := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
				t.Cleanup(func() { require.NoError(t, f.Close()) })
				pr, err := NewParquetReaderWithContext(ctx, f, tc.obj)
				require.ErrorContains(t, err, tc.column)
				require.ErrorContains(t, err, tc.mismatch)
				require.NotContains(t, err.Error(), common.ParGoPathDelimiter)
				require.Nil(t, pr.SchemaHandler)
				var sh *schema.SchemaHandler
				if js, ok := tc.obj.(string); ok {
					sh, err = schema.NewSchemaHandlerFromJSON(js)
				} else {
					sh, err = schema.NewSchemaHandlerFromStruct(tc.obj)
				}
				require.NoError(t, err)
				cb, err := NewColumnBuffer(f, pr.Footer, sh, sh.ValueColumns[0], nil)
				if count == 0 {
					require.NoError(t, err)
					require.NoError(t, cb.PFile.Close())
					return
				}
				require.ErrorContains(t, err, tc.column)
				require.ErrorContains(t, err, tc.mismatch)
			})
		}
	}
}

func TestColumnSchemaMissingPaths(t *testing.T) {
	type requested struct {
		Value int64 `parquet:"name=value, type=INT64"`
	}
	type stored struct {
		Other int64 `parquet:"name=other, type=INT64"`
	}
	file, err := schema.NewSchemaHandlerFromStruct(new(stored))
	require.NoError(t, err)
	dest, err := schema.NewSchemaHandlerFromStruct(new(requested))
	require.NoError(t, err)
	var mapping columnSchemaMapping
	fileSchema := func() *schema.SchemaHandler { return file }
	require.EqualError(t, mapping.validate(dest, fileSchema, dest.ValueColumns[0], false), "column not found in file schema: value")

	// Direct column-buffer callers can supply a schema handler with a missing ancestor.
	type nested struct {
		Group requested `parquet:"name=group"`
	}
	file = footerSchemaHandler(t, writeFooterTestParquet(t, new(nested), nested{}))
	dest, err = schema.NewSchemaHandlerFromStruct(new(nested))
	require.NoError(t, err)
	path := dest.ValueColumns[0]
	delete(dest.MapIndex, common.PathToStr(common.StrToPath(path)[:2]))
	require.ErrorContains(t, mapping.validate(dest, fileSchema, path, false), "column group.value: get repetition type")
}

func TestColumnSchemaMappingConcurrentLookups(t *testing.T) {
	file := footerSchemaHandler(t, writeStoredPathRows(t))
	requested, err := schema.NewSchemaHandlerFromStruct(new(storedPathRow))
	require.NoError(t, err)
	// A column reader builds no buffers at open, so concurrent bloom filter lookups may each start the match.
	var mapping columnSchemaMapping
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			require.Equal(t, 1, mapping.leafOrdinal(requested, func() *schema.SchemaHandler { return file }, requested.ValueColumns[1], false))
		})
	}
	wg.Wait()
}

func TestStandaloneColumnListAliases(t *testing.T) {
	data := writeListWrapperParquet(t, []listWrapperRecord{{V: []int32{1}, N: []listWrapperItem{{X: []int32{2}}}}}, renameListWrappers)
	f := buffer.NewBufferReaderFromBytes(data)
	t.Cleanup(func() { require.NoError(t, f.Close()) })
	pr, err := NewParquetColumnReaderWithContext(context.Background(), f)
	require.NoError(t, err)
	requested, err := schema.NewSchemaHandlerFromStruct(new(listWrapperRecord))
	require.NoError(t, err)
	for _, path := range requested.ValueColumns {
		cb, err := NewColumnBuffer(f, pr.Footer, requested, path, nil)
		require.NoError(t, err)
		require.NoError(t, cb.PFile.Close())
	}
}

func TestStandaloneColumnAfterRenameProjection(t *testing.T) {
	type stored struct {
		Code  string `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=4"`
		Label string `parquet:"name=label, type=BYTE_ARRAY"`
	}
	type projected struct {
		Label string `parquet:"name=label, type=BYTE_ARRAY"`
	}
	for _, rows := range []int{0, 1} {
		t.Run(fmt.Sprintf("%d-rows", rows), func(t *testing.T) {
			ctx := context.Background()
			var data bytes.Buffer
			w, err := writer.NewParquetWriterFromWriterWithContext(ctx, &data, new(stored))
			require.NoError(t, err)
			if rows > 0 {
				require.NoError(t, w.WriteWithContext(ctx, stored{Code: "abcd", Label: "x"}))
			}
			require.NoError(t, w.WriteStopWithContext(ctx))
			f := buffer.NewBufferReaderFromBytesNoAlloc(data.Bytes())
			t.Cleanup(func() { require.NoError(t, f.Close()) })
			pr, err := NewParquetReaderWithContext(ctx, f, new(projected))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, pr.ReadStopWithContext(ctx)) })
			pr.RenameSchema()
			cb, err := NewColumnBuffer(pr.PFile, pr.Footer, pr.SchemaHandler, pr.SchemaHandler.ValueColumns[0], nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, cb.PFile.Close()) })
			table, count, err := cb.ReadRows(1)
			require.NoError(t, err)
			require.EqualValues(t, rows, count)
			if rows == 0 {
				return
			}
			require.Equal(t, []any{"x"}, table.Values)

			// A schema that matches the renamed first leaf must still fail on the second chunk.
			type wrong struct {
				Label string `parquet:"name=label, type=FIXED_LEN_BYTE_ARRAY, length=4"`
			}
			sh, err := schema.NewSchemaHandlerFromStruct(new(wrong))
			require.NoError(t, err)
			_, err = NewColumnBuffer(f, pr.Footer, sh, sh.ValueColumns[0], nil)
			require.EqualError(t, err, "column label: physical type FIXED_LEN_BYTE_ARRAY in reader schema, BYTE_ARRAY in file")
		})
	}
}
