package reader

import (
	"bytes"
	"context"
	"encoding/json"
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
				var sh *schema.SchemaHandler
				var err error
				if js, ok := tc.obj.(string); ok {
					sh, err = schema.NewSchemaHandlerFromJSON(js)
				} else {
					sh, err = schema.NewSchemaHandlerFromStruct(tc.obj)
				}
				require.NoError(t, err)
				pr, err := NewParquetReaderWithContext(ctx, f, tc.obj)
				if count == 0 {
					// A file without row groups has no data to misread, so it opens and reads no rows, as in v3.13.2.
					require.NoError(t, err)
					rows, err := pr.ReadByNumberWithContext(ctx, 1)
					require.NoError(t, err)
					require.Empty(t, rows)
					require.NoError(t, pr.ReadStopWithContext(ctx))
					cb, err := NewColumnBuffer(f, pr.Footer, sh, sh.ValueColumns[0], nil)
					require.NoError(t, err)
					require.NoError(t, cb.PFile.Close())
					return
				}
				require.ErrorContains(t, err, tc.column)
				require.ErrorContains(t, err, tc.mismatch)
				require.NotContains(t, err.Error(), common.ParGoPathDelimiter)
				require.Nil(t, pr.SchemaHandler)
				_, err = NewColumnBuffer(f, pr.Footer, sh, sh.ValueColumns[0], nil)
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

func TestReaderMatchesFileColumns(t *testing.T) {
	ctx := context.Background()
	testCases := map[string]struct {
		file            []string
		obj             any
		caseInsensitive bool
		want            string
		errMsg          string
	}{
		"name-is-internal-name-of-another-field": {
			file: []string{"B", "C"},
			obj: new(struct {
				A int32 `parquet:"name=B, type=INT32" json:"B"`
				B int32 `parquet:"name=C, type=INT32" json:"C"`
			}),
			want: `[{"B":1,"C":2}]`,
		},
		"crossed-names": {
			file: []string{"B", "C"},
			obj: new(struct {
				B int32 `parquet:"name=C, type=INT32" json:"C"`
				C int32 `parquet:"name=B, type=INT32" json:"B"`
			}),
			want: `[{"B":1,"C":2}]`,
		},
		"go-field-name-without-exact-match": {
			file: []string{"Name"},
			obj: new(struct {
				Name int32 `parquet:"name=name, type=INT32" json:"name"`
			}),
			want: `[{"name":1}]`,
		},
		"exact-before-case-folded": {
			file: []string{"foo", "FOO"},
			obj: new(struct {
				A int32 `parquet:"name=FOO, type=INT32" json:"FOO"`
			}),
			caseInsensitive: true,
			want:            `[{"FOO":2}]`,
		},
		"case-folded": {
			file: []string{"FOO"},
			obj: new(struct {
				A int32 `parquet:"name=foo, type=INT32" json:"foo"`
			}),
			caseInsensitive: true,
			want:            `[{"foo":1}]`,
		},
		"case-folded-onto-two-fields": {
			file: []string{"foo", "FoO"},
			obj: new(struct {
				A int32 `parquet:"name=foo, type=INT32"`
				B int32 `parquet:"name=FOO, type=INT32"`
			}),
			caseInsensitive: true,
			errMsg:          "column FOO matches several file columns: foo, FoO",
		},
		"two-columns-case-folded-onto-one-field": {
			file: []string{"foo", "FoO"},
			obj: new(struct {
				A int32 `parquet:"name=FOO, type=INT32"`
			}),
			caseInsensitive: true,
			errMsg:          "column FOO matches several file columns: foo, FoO",
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			md := make([]string, len(tc.file))
			row := make([]any, len(tc.file))
			for i, column := range tc.file {
				md[i] = "name=" + column + ", type=INT32"
				row[i] = int32(i + 1)
			}
			var buf bytes.Buffer
			pw, err := writer.NewCSVWriterFromWriterWithContext(ctx, md, &buf, writer.WithNP(1))
			require.NoError(t, err)
			require.NoError(t, pw.WriteWithContext(ctx, row))
			require.NoError(t, pw.WriteStopWithContext(ctx))

			opts := []ReaderOption{WithNP(1), WithCaseInsensitive(tc.caseInsensitive)}
			// Map order must not decide the match.
			for range 20 {
				pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes()), tc.obj, opts...)
				if tc.errMsg != "" {
					require.EqualError(t, err, tc.errMsg)
					continue
				}
				require.NoError(t, err)
				rows, err := pr.ReadByNumberWithContext(ctx, 1)
				require.NoError(t, err)
				got, err := json.Marshal(rows)
				require.NoError(t, err)
				require.JSONEq(t, tc.want, string(got))
				require.NoError(t, pr.ReadStopWithContext(ctx))
			}
		})
	}
}

func TestReaderReportsTiedListAliases(t *testing.T) {
	type stored struct {
		Lower []int32 `parquet:"name=tags, type=LIST, valuetype=INT32"`
		Upper []int32 `parquet:"name=Tags, type=LIST, valuetype=INT32"`
	}
	type projected struct {
		Tags []int32 `parquet:"name=tags, type=LIST, valuetype=INT32"`
	}
	ctx := context.Background()
	data := rewriteFooter(t, writeFooterTestParquet(t, new(stored), stored{Lower: []int32{1}, Upper: []int32{2}}), renameListWrappers)

	pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytesNoAlloc(data), new(projected), WithNP(1))
	require.NoError(t, err)
	rows := make([]projected, 1)
	require.NoError(t, pr.ReadWithContext(ctx, &rows))
	require.Equal(t, []int32{1}, rows[0].Tags)
	require.NoError(t, pr.ReadStopWithContext(ctx))

	// Both columns reach the LIST only through other wrapper names, so no case-folded path names them.
	_, err = NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytesNoAlloc(data), new(projected), WithNP(1), WithCaseInsensitive(true))
	require.EqualError(t, err, "column tags.list.element matches several file columns: tags.bag.array_element, Tags.bag.array_element")
}

func TestStandaloneColumnTriesGoNamesFirst(t *testing.T) {
	type row struct {
		A int32 `parquet:"name=x, type=INT32" json:"x"`
	}
	ctx := context.Background()
	var buf bytes.Buffer
	pw, err := writer.NewCSVWriterFromWriterWithContext(ctx, []string{"name=A, type=INT32", "name=x, type=INT32"}, &buf, writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.WriteWithContext(ctx, []any{int32(1), int32(2)}))
	require.NoError(t, pw.WriteStopWithContext(ctx))
	pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())

	pr, err := NewParquetReaderWithContext(ctx, pf, new(row), WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStopWithContext(ctx)) }()
	rows := make([]row, 1)
	require.NoError(t, pr.ReadWithContext(ctx, &rows))
	require.Equal(t, int32(2), rows[0].A)

	// A standalone buffer may get a footer that RenameSchema gave Go names, so the Go name wins there.
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	cb, err := NewColumnBuffer(pf, pr.Footer, sh, sh.ValueColumns[0], nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, cb.PFile.Close()) }()
	table, _, err := cb.ReadRows(1)
	require.NoError(t, err)
	require.Equal(t, []any{int32(1)}, table.Values)
}

func TestReaderMatchesFileLeavesOnly(t *testing.T) {
	type group struct {
		Child int32 `parquet:"name=Child, type=INT32" json:"Child"`
	}
	type stored struct {
		X int32 `parquet:"name=X, type=INT32"`
		G group `parquet:"name=G"`
	}
	// File column X names a group in each reader, which must not stop the scalar from reading it.
	testCases := map[string]struct {
		obj             any
		caseInsensitive bool
	}{
		"go-name": {obj: new(struct {
			X int32 `parquet:"name=other, type=INT32" json:"X"`
			G group `parquet:"name=X" json:"G"`
		})},
		"case-folded": {obj: new(struct {
			A int32 `parquet:"name=x, type=INT32" json:"X"`
			G group `parquet:"name=X" json:"G"`
		}), caseInsensitive: true},
	}
	ctx := context.Background()
	data := writeFooterTestParquet(t, new(stored), stored{X: 1, G: group{Child: 2}})
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytesNoAlloc(data), tc.obj, WithNP(1), WithCaseInsensitive(tc.caseInsensitive))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStopWithContext(ctx)) }()
			rows, err := pr.ReadByNumberWithContext(ctx, 1)
			require.NoError(t, err)
			got, err := json.Marshal(rows)
			require.NoError(t, err)
			require.JSONEq(t, `[{"X":1,"G":{"Child":2}}]`, string(got))
		})
	}
}
