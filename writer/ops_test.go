package writer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/reader"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/source"
	"github.com/hangxie/parquet-go/v3/source/buffer"
	"github.com/hangxie/parquet-go/v3/source/writerfile"
)

func TestWriteStopRetriesAfterSchemaRepair(t *testing.T) {
	type record struct {
		X int32 `parquet:"name=x, type=INT32"`
		Y int32 `parquet:"name=y, type=INT32"`
	}
	for _, tc := range []struct {
		name string
		edit func(*ParquetWriter)
		want string
	}{
		{"typed-root", func(pw *ParquetWriter) { pw.Footer.Schema[0].Type = common.ToPtr(parquet.Type_INT32) }, "has physical type"},
		{"missing-child", func(pw *ParquetWriter) { pw.Footer.Schema[0].NumChildren = common.ToPtr(int32(3)) }, "unfulfilled child"},
		{"nil-element", func(pw *ParquetWriter) { pw.Footer.Schema[1] = nil }, "element 1 is nil"},
		{"duplicate-external-name", func(pw *ParquetWriter) { pw.SchemaHandler.Infos[2].ExName = pw.SchemaHandler.Infos[1].ExName }, "duplicate column name"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pw, buf, err := createTestParquetWriter(new(record))
			require.NoError(t, err)
			row := record{X: 5, Y: 8}
			require.NoError(t, pw.WriteWithContext(ctx, row))
			require.NoError(t, pw.FlushWithContext(ctx, true))
			before := bytes.Clone(buf.Bytes())
			// Edit a copy so the original footer can be restored for the retry.
			original := pw.Footer.Schema
			pw.Footer.Schema = make([]*parquet.SchemaElement, len(original))
			for i, se := range original {
				clone := *se
				pw.Footer.Schema[i] = &clone
			}
			name := pw.SchemaHandler.Infos[2].ExName
			tc.edit(pw)
			require.ErrorContains(t, pw.WriteStopWithContext(ctx), tc.want)
			require.Equal(t, before, buf.Bytes())
			pw.Footer.Schema = original
			pw.SchemaHandler.Infos[2].ExName = name
			require.NoError(t, pw.WriteStopWithContext(ctx))
			pr, _, err := createTestParquetReader(buf.Bytes(), new(record))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStopWithContext(ctx)) }()
			got := make([]record, 1)
			require.NoError(t, pr.ReadWithContext(ctx, &got))
			require.Equal(t, row, got[0])
		})
	}
}

func TestWriteStopUsesExternalNames(t *testing.T) {
	type record struct {
		X int32 `parquet:"name=x, type=INT32"`
		Y int32 `parquet:"name=y, type=INT32"`
	}
	pw, buf, err := createTestParquetWriter(new(record))
	require.NoError(t, err)
	row := record{X: 3, Y: 7}
	ctx := t.Context()
	require.NoError(t, pw.WriteWithContext(ctx, row))
	require.NoError(t, pw.FlushWithContext(ctx, true))
	pw.Footer.Schema[2].Name = pw.Footer.Schema[1].Name
	require.NoError(t, pw.WriteStopWithContext(ctx))
	pr, _, err := createTestParquetReader(buf.Bytes(), new(record))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStopWithContext(ctx)) }()
	require.Equal(t, "x", pr.Footer.Schema[1].Name)
	require.Equal(t, "y", pr.Footer.Schema[2].Name)
	got := make([]record, 1)
	require.NoError(t, pr.ReadWithContext(ctx, &got))
	require.Equal(t, row, got[0])
}

func TestWriteStopAcceptsEmptyColumnName(t *testing.T) {
	type finalizer interface{ WriteStopWithContext(context.Context) error }
	ctx := t.Context()
	for _, tc := range []struct {
		name string
		open func(source.ParquetFileWriter) (finalizer, error)
	}{
		{"raw", func(f source.ParquetFileWriter) (finalizer, error) {
			elements := []*parquet.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}, {Name: "", Type: common.ToPtr(parquet.Type_INT32)}}
			return NewParquetWriterWithContext(ctx, f, elements)
		}},
		{"json", func(f source.ParquetFileWriter) (finalizer, error) {
			return NewJSONWriterWithContext(ctx, `{"Tag":"name=root","Fields":[{"Tag":"name=, type=INT32"}]}`, f)
		}},
		{"arrow", func(f source.ParquetFileWriter) (finalizer, error) {
			return NewArrowWriterWithContext(ctx, arrow.NewSchema([]arrow.Field{{Name: "", Type: arrow.PrimitiveTypes.Int32}}, nil), f)
		}},
		{"csv", func(f source.ParquetFileWriter) (finalizer, error) {
			return NewCSVWriterWithContext(ctx, []string{"name=, type=INT32"}, f)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := buffer.NewBufferWriter()
			pw, err := tc.open(buf)
			require.NoError(t, err)
			require.NoError(t, pw.WriteStopWithContext(ctx))
			pr := reader.ParquetReader{PFile: buffer.NewBufferReaderFromBytes(buf.Bytes())}
			require.NoError(t, pr.ReadFooterWithContext(ctx))
			require.Len(t, pr.Footer.Schema, 2)
			require.Empty(t, pr.Footer.Schema[1].Name)
		})
	}
}

func TestColumnOrders(t *testing.T) {
	t.Run("struct_writer", func(t *testing.T) {
		type Entry struct {
			Name  string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
			Age   int32  `parquet:"name=age, type=INT32"`
			Score int64  `parquet:"name=score, type=INT64"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
		require.NoError(t, err)

		require.NoError(t, pw.Write(Entry{Name: "alice", Age: 30, Score: 100}))
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)
		defer func() {
			require.NoError(t, pf.Close())
		}()

		require.NotNil(t, pr.Footer.ColumnOrders, "ColumnOrders should be set in footer")
		require.Equal(t, 3, len(pr.Footer.ColumnOrders), "one ColumnOrder per leaf column")
		for i, co := range pr.Footer.ColumnOrders {
			require.NotNil(t, co.TYPE_ORDER, "ColumnOrder[%d] should have TYPE_ORDER set", i)
		}
	})

	t.Run("zero_rows", func(t *testing.T) {
		type Entry struct {
			X int32  `parquet:"name=x, type=INT32"`
			Y string `parquet:"name=y, type=BYTE_ARRAY, convertedtype=UTF8"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
		require.NoError(t, err)

		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)
		defer func() {
			require.NoError(t, pf.Close())
		}()

		require.NotNil(t, pr.Footer.ColumnOrders)
		require.Equal(t, 2, len(pr.Footer.ColumnOrders))
	})

	t.Run("nested_schema", func(t *testing.T) {
		type Inner struct {
			A int32 `parquet:"name=a, type=INT32"`
			B int32 `parquet:"name=b, type=INT32"`
		}
		type Outer struct {
			Name  string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
			Inner Inner  `parquet:"name=inner"`
		}

		pw, buf, err := createTestParquetWriter(new(Outer), WithNP(1))
		require.NoError(t, err)

		require.NoError(t, pw.Write(Outer{Name: "test", Inner: Inner{A: 1, B: 2}}))
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(Outer), reader.WithNP(1))
		require.NoError(t, err)
		defer func() {
			require.NoError(t, pf.Close())
		}()

		// 3 leaf columns: name, inner.a, inner.b
		require.NotNil(t, pr.Footer.ColumnOrders)
		require.Equal(t, 3, len(pr.Footer.ColumnOrders))
	})

	t.Run("csv_writer", func(t *testing.T) {
		md := []string{
			"name=name, type=BYTE_ARRAY, convertedtype=UTF8",
			"name=age, type=INT32",
		}

		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		cw, err := NewCSVWriter(md, fw, WithNP(1))
		require.NoError(t, err)

		name := "alice"
		age := "30"
		require.NoError(t, cw.WriteString([]*string{&name, &age}))
		require.NoError(t, cw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		defer func() {
			require.NoError(t, pf.Close())
		}()
		//nolint:staticcheck
		pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
		require.NoError(t, err)

		require.NotNil(t, pr.Footer.ColumnOrders)
		require.Equal(t, 2, len(pr.Footer.ColumnOrders))
	})

	t.Run("json_writer", func(t *testing.T) {
		jsonSchema := `{
			"Tag": "name=parquet-go-root",
			"Fields": [
				{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"},
				{"Tag": "name=age, type=INT32"}
			]
		}`

		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		jw, err := NewJSONWriter(jsonSchema, fw, WithNP(1))
		require.NoError(t, err)

		require.NoError(t, jw.Write(`{"name":"alice","age":30}`))
		require.NoError(t, jw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		defer func() {
			require.NoError(t, pf.Close())
		}()
		//nolint:staticcheck
		pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
		require.NoError(t, err)

		require.NotNil(t, pr.Footer.ColumnOrders)
		require.Equal(t, 2, len(pr.Footer.ColumnOrders))
	})
}

func TestWrite_AfterStop(t *testing.T) {
	type SimpleStruct struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}

	pw, _, err := createTestParquetWriter(new(SimpleStruct), WithNP(1))
	require.NoError(t, err)

	require.NoError(t, pw.Write(SimpleStruct{Name: "test"}))
	require.NoError(t, pw.WriteStop())

	// Writing after stop should return error
	err = pw.Write(SimpleStruct{Name: "after_stop"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "stopped")
}

func TestWrite_NilSchemaHandler(t *testing.T) {
	var buf bytes.Buffer
	pw, err := NewParquetWriterFromWriter(&buf, nil, WithNP(1))
	require.NoError(t, err)
	require.NotNil(t, pw)

	// Write should return an error, not panic, when SchemaHandler is nil
	err = pw.Write("some data")
	require.Error(t, err)
	require.Contains(t, err.Error(), "schema handler not initialized")
}

// TestNewParquetWriter_SchemaHandlerInput covers the *schema.SchemaHandler branch.

func TestWrite_PointerInput(t *testing.T) {
	type S struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	pw, _, err := createTestParquetWriter(new(S), WithNP(1))
	require.NoError(t, err)

	val := S{ID: 99}
	// Pass a pointer — Write should dereference it.
	require.NoError(t, pw.Write(&val))
	require.NoError(t, pw.WriteStop())
}

func TestWrite_CopiesCallerValues(t *testing.T) {
	type inner struct {
		S []byte `parquet:"name=s, type=BYTE_ARRAY"`
	}
	type record struct {
		Bytes     []byte           `parquet:"name=bytes, type=BYTE_ARRAY"`
		Opt       *int32           `parquet:"name=opt, type=INT32, repetitiontype=OPTIONAL"`
		List      []int64          `parquet:"name=list, type=LIST, valuetype=INT64"`
		Map       map[string]int32 `parquet:"name=map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
		Nested    inner            `parquet:"name=nested"`
		NestedPtr *inner           `parquet:"name=nested_ptr, repetitiontype=OPTIONAL"`
		Variant   any              `parquet:"name=variant, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	const rows = 3
	// fill rewrites every part of r that is shared with the caller, in place.
	fill := func(r *record, i int) {
		b := byte('a' + i)
		r.Bytes[0], *r.Opt, r.List[0], r.Map["k"] = b, int32(i), int64(i), int32(i)
		r.Nested.S[0], r.NestedPtr.S[0] = b, b
		r.Variant.(map[string]any)["n"] = int64(i)
	}
	snapshot := func(i int) record {
		r := record{
			Bytes: []byte{0}, Opt: new(int32), List: []int64{0}, Map: map[string]int32{},
			Nested: inner{S: []byte{0}}, NestedPtr: &inner{S: []byte{0}}, Variant: map[string]any{},
		}
		fill(&r, i)
		return r
	}

	for name, byPointer := range map[string]bool{"value": false, "pointer": true} {
		t.Run(name, func(t *testing.T) {
			pw, buf, err := createTestParquetWriter(new(record), WithNP(1))
			require.NoError(t, err)
			reused := snapshot(0)
			for i := range rows {
				fill(&reused, i)
				if byPointer {
					require.NoError(t, pw.Write(&reused))
				} else {
					require.NoError(t, pw.Write(reused))
				}
			}
			// A caller that keeps changing its value after the last Write must not reach the file.
			fill(&reused, rows)
			require.NoError(t, pw.WriteStop())

			pr, pf, err := createTestParquetReader(buf.Bytes(), new(record), reader.WithNP(1))
			require.NoError(t, err)
			defer func() { _ = pf.Close() }()
			got := make([]record, rows)
			//nolint:staticcheck
			require.NoError(t, pr.Read(&got))
			for i := range rows {
				want := snapshot(i)
				require.Equal(t, want.Bytes, got[i].Bytes, "row %d", i)
				require.Equal(t, want.Opt, got[i].Opt, "row %d", i)
				require.Equal(t, want.List, got[i].List, "row %d", i)
				require.Equal(t, want.Map, got[i].Map, "row %d", i)
				require.Equal(t, want.Nested, got[i].Nested, "row %d", i)
				require.Equal(t, want.NestedPtr, got[i].NestedPtr, "row %d", i)
				require.Equal(t, want.Variant, got[i].Variant, "row %d", i)
			}
		})
	}
}

// Only the parts of a row the schema writes are copied, so a value it never reads may
// refer back to itself, as marshaling already allowed.
func TestWrite_CopiesOnlySchemaFields(t *testing.T) {
	type item struct {
		V    int32 `parquet:"name=v, type=INT32"`
		Meta any
	}
	type record struct {
		ID    int64           `parquet:"name=id, type=INT64"`
		Items []item          `parquet:"name=items, type=LIST"`
		ByKey map[string]item `parquet:"name=by_key, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8"`
		Meta  any
	}
	// untyped has the JSON schema's column without its tags, so rows match by field name.
	type untyped struct {
		ID   int64
		Meta any
	}
	type idOnly struct {
		ID int64 `parquet:"name=id, type=INT64"`
	}
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	jsonSchema := `{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=id, inname=ID, type=INT64"}]}`
	testCases := map[string]struct {
		schema any
		row    any
		want   any
	}{
		"struct": {
			new(record),
			record{ID: 1, Items: []item{{V: 2, Meta: cyclic}}, ByKey: map[string]item{"k": {V: 3, Meta: cyclic}}, Meta: cyclic},
			&record{ID: 1, Items: []item{{V: 2}}, ByKey: map[string]item{"k": {V: 3}}},
		},
		"json-schema": {jsonSchema, untyped{ID: 1, Meta: cyclic}, &idOnly{ID: 1}},
		"map-row":     {jsonSchema, map[string]any{"ID": int64(1), "Meta": cyclic}, &idOnly{ID: 1}},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pw, buf, err := createTestParquetWriter(tc.schema, WithNP(1))
			require.NoError(t, err)
			require.NoError(t, pw.Write(tc.row))
			require.NoError(t, pw.WriteStop())

			pr, pf, err := createTestParquetReader(buf.Bytes(), tc.want, reader.WithNP(1))
			require.NoError(t, err)
			defer func() { _ = pf.Close() }()
			got := reflect.New(reflect.SliceOf(reflect.TypeOf(tc.want).Elem()))
			got.Elem().Set(reflect.MakeSlice(got.Elem().Type(), 1, 1))
			//nolint:staticcheck
			require.NoError(t, pr.Read(got.Interface()))
			require.Equal(t, reflect.ValueOf(tc.want).Elem().Interface(), got.Elem().Index(0).Interface())
		})
	}
}

// cyclicTree refers to itself only through an untagged field, which is never written.
type cyclicTree struct {
	V      int32 `parquet:"name=v, type=INT32"`
	Parent *cyclicTree
}

func TestWrite_CyclicValues(t *testing.T) {
	type variantRow struct {
		V any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	selfMap := map[string]any{"k": int64(1)}
	selfMap["self"] = selfMap
	for _, copyRows := range []bool{true, false} {
		t.Run(fmt.Sprintf("copy=%t", copyRows), func(t *testing.T) {
			t.Run("untagged field", func(t *testing.T) {
				tree := &cyclicTree{V: 7}
				tree.Parent = tree
				pw, buf, err := createTestParquetWriter(new(cyclicTree), WithNP(1), WithRowCopy(copyRows))
				require.NoError(t, err)
				require.NoError(t, pw.WriteWithContext(t.Context(), tree))
				require.NoError(t, pw.WriteStopWithContext(t.Context()))

				type row struct {
					V int32 `parquet:"name=v, type=INT32"`
				}
				pr, pf, err := createTestParquetReader(buf.Bytes(), new(row), reader.WithNP(1))
				require.NoError(t, err)
				defer func() { _ = pf.Close() }()
				got := make([]row, 1)
				require.NoError(t, pr.ReadWithContext(t.Context(), &got))
				require.Equal(t, []row{{7}}, got)
			})
			t.Run("variant", func(t *testing.T) {
				pw, _, err := createTestParquetWriter(new(variantRow), WithNP(1), WithRowCopy(copyRows))
				require.NoError(t, err)
				err = pw.WriteWithContext(t.Context(), variantRow{V: selfMap})
				if !copyRows {
					// Without a copy nothing walks the value until it is marshaled.
					require.NoError(t, err)
					require.ErrorContains(t, pw.WriteStopWithContext(t.Context()), "encountered a cycle via map[string]interface {}")
					return
				}
				require.ErrorContains(t, err, "encountered a cycle via map[string]interface {}")
				require.Empty(t, pw.objs)
				require.NoError(t, pw.WriteWithContext(t.Context(), variantRow{V: map[string]any{"k": int64(1)}}))
				require.NoError(t, pw.WriteStopWithContext(t.Context()))
				require.Equal(t, int64(1), pw.Footer.NumRows)
			})
		})
	}
}

// A flush must drop the rows it wrote, which may be large copies, rather than keep them
// reachable through the reused buffer until the writer is collected.
func TestFlush_ReleasesBufferedRows(t *testing.T) {
	type record struct {
		Payload []byte `parquet:"name=payload, type=BYTE_ARRAY"`
	}
	pw, _, err := createTestParquetWriter(new(record), WithNP(1))
	require.NoError(t, err)
	for range 3 {
		require.NoError(t, pw.Write(record{Payload: []byte("payload")}))
	}
	require.NoError(t, pw.Flush(true))
	require.Empty(t, pw.objs)
	for i, obj := range pw.objs[:cap(pw.objs)] {
		require.Nil(t, obj, "slot %d", i)
	}
}

func TestWrite_RowCopyOption(t *testing.T) {
	type record struct {
		Bytes []byte `parquet:"name=bytes, type=BYTE_ARRAY"`
	}
	testCases := map[string]struct {
		opts []WriterOption
		want []string
	}{
		"default":  {want: []string{"a", "b", "c"}},
		"enabled":  {opts: []WriterOption{WithRowCopy(true)}, want: []string{"a", "b", "c"}},
		"disabled": {opts: []WriterOption{WithRowCopy(false)}, want: []string{"z", "z", "z"}},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pw, buf, err := createTestParquetWriter(new(record), append([]WriterOption{WithNP(1)}, tc.opts...)...)
			require.NoError(t, err)
			reused := record{Bytes: []byte{0}}
			for i := range len(tc.want) {
				reused.Bytes[0] = byte('a' + i)
				require.NoError(t, pw.Write(reused))
			}
			// Without a copy, the buffered rows still share the caller's bytes until the flush.
			reused.Bytes[0] = 'z'
			require.NoError(t, pw.WriteStop())

			pr, pf, err := createTestParquetReader(buf.Bytes(), new(record), reader.WithNP(1))
			require.NoError(t, err)
			defer func() { _ = pf.Close() }()
			got := make([]record, len(tc.want))
			//nolint:staticcheck
			require.NoError(t, pr.Read(&got))
			for i, want := range tc.want {
				require.Equal(t, want, string(got[i].Bytes), "row %d", i)
			}
		})
	}
}

// Copying a row must not change what nil and empty slices write.
func TestWrite_NilAndEmptySlices(t *testing.T) {
	type record struct {
		List    []int64  `parquet:"name=list, type=LIST, valuetype=INT64"`
		Strs    []string `parquet:"name=strs, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
		OptList *[]int64 `parquet:"name=opt_list, type=LIST, valuetype=INT64, repetitiontype=OPTIONAL"`
		Variant any      `parquet:"name=variant, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	empty := []int64{}
	rows := []record{
		{},
		{List: []int64{}, Strs: []string{}, OptList: &empty, Variant: []any{}},
		{Variant: map[string]any{"a": []any{}}},
	}
	pw, buf, err := createTestParquetWriter(new(record), WithNP(1))
	require.NoError(t, err)
	for _, r := range rows {
		require.NoError(t, pw.Write(r))
	}
	require.NoError(t, pw.WriteStop())

	pr, pf, err := createTestParquetReader(buf.Bytes(), new(record), reader.WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pf.Close() }()
	got := make([]record, len(rows))
	//nolint:staticcheck
	require.NoError(t, pr.Read(&got))
	// A required LIST reads back empty whether it was written nil or empty; only the
	// optional one keeps a null apart from an empty list.
	require.Equal(t, []record{
		{List: []int64{}, Strs: []string{}},
		{List: []int64{}, Strs: []string{}, OptList: &empty, Variant: []any{}},
		{List: []int64{}, Strs: []string{}, Variant: map[string]any{"a": []any{}}},
	}, got)
}

// TestWriteStop_FooterWriteError covers the "write footer" error path in WriteStop.
// Uses a writer that succeeds only the first write (PAR1 magic) and fails all subsequent writes.

func TestWriteStop_FooterWriteError(t *testing.T) {
	type S struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	fw := &firstSuccessThenFail{}
	pw, err := NewParquetWriter(fw, new(S), WithNP(1))
	require.NoError(t, err)

	err = pw.WriteStop()
	require.Error(t, err)
	require.Contains(t, err.Error(), "write footer")
}

// TestWriteStop_ColumnIndexWriteError covers the writeColumnIndexes write error path.
// Writes data to populate column indexes, then replaces PFile with a failing writer.

func TestWriteStop_ColumnIndexWriteError(t *testing.T) {
	type S struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	pw, _, err := createTestParquetWriter(new(S), WithNP(1))
	require.NoError(t, err)

	require.NoError(t, pw.Write(S{ID: 1}))
	// Flush to populate column indexes, then replace PFile so WriteStop IO fails.
	require.NoError(t, pw.Flush(true))
	pw.PFile = &invalidFileWriter{}

	err = pw.WriteStop()
	require.Error(t, err)
}

type failOnWriteN struct {
	failOn int
	count  int
}

func (w *failOnWriteN) Write(data []byte) (int, error) {
	w.count++
	if w.count == w.failOn {
		return 0, errWrite
	}
	return len(data), nil
}

func (w *failOnWriteN) Close() error { return nil }

func (w *failOnWriteN) Create(string) (source.ParquetFileWriter, error) {
	return w, nil
}

func TestBuildChunkMapMissingDictionaryRecorder(t *testing.T) {
	tag, err := common.StringToTag("name=dict_col, type=BYTE_ARRAY, encoding=PLAIN_DICTIONARY")
	require.NoError(t, err)

	pw := &ParquetWriter{
		SchemaHandler: &schema.SchemaHandler{
			MapIndex: map[string]int32{},
		},
		pagesMapBuf: map[string][]*layout.Page{
			"dict_col": {
				{
					Info: tag,
				},
			},
		},
	}

	chunkMap, err := pw.buildChunkMap()
	require.Error(t, err)
	require.Nil(t, chunkMap)
	require.Contains(t, err.Error(), "missing dictionary recorder")
}

func TestBuildChunkMapPagesToChunkError(t *testing.T) {
	pw := &ParquetWriter{
		SchemaHandler: &schema.SchemaHandler{
			MapIndex: map[string]int32{},
		},
		pagesMapBuf: map[string][]*layout.Page{
			"empty_col": {},
		},
	}

	chunkMap, err := pw.buildChunkMap()
	require.Error(t, err)
	require.Nil(t, chunkMap)
	require.Contains(t, err.Error(), "convert pages to chunk")
}

func TestFlushBuildChunkMapError(t *testing.T) {
	tag, err := common.StringToTag("name=dict_col, type=BYTE_ARRAY, encoding=PLAIN_DICTIONARY")
	require.NoError(t, err)
	tag.Encoding = parquet.Encoding_RLE_DICTIONARY

	pw := &ParquetWriter{
		SchemaHandler: &schema.SchemaHandler{
			MapIndex: map[string]int32{},
		},
		pagesMapBuf: map[string][]*layout.Page{
			"dict_col": {
				{
					Info: tag,
				},
			},
		},
	}

	err = pw.Flush(true)
	require.Error(t, err)
	require.Contains(t, err.Error(), "missing dictionary recorder")
}

func TestWriteStopIndexAndBloomFilterWriteErrors(t *testing.T) {
	type record struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	for _, tc := range []struct {
		name  string
		setup func(*ParquetWriter)
		want  string
	}{
		{"offset", func(pw *ParquetWriter) {}, "write offset index"},
		{"bloom", func(pw *ParquetWriter) {
			pw.offsetIndexes = nil
			pw.bloomFilterData = [][]byte{[]byte("bloom-data")}
		}, "write bloom filter"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pw, _, err := createTestParquetWriter(new(record))
			require.NoError(t, err)
			require.NoError(t, pw.WriteWithContext(t.Context(), record{ID: 1}))
			require.NoError(t, pw.FlushWithContext(t.Context(), true))
			pw.columnIndexes = nil
			tc.setup(pw)
			pw.PFile = &invalidFileWriter{}
			err = pw.WriteStopWithContext(t.Context())
			require.ErrorIs(t, err, errWrite)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestWriteStopTailWriteErrors(t *testing.T) {
	tests := []struct {
		name        string
		failOnWrite int
		want        string
	}{
		{
			name:        "footer_size",
			failOnWrite: 3, // PAR1 during init, footer, then footer size
			want:        "write footer size",
		},
		{
			name:        "magic_tail",
			failOnWrite: 4, // PAR1 during init, footer, footer size, then PAR1 tail
			want:        "write magic tail",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			type Entry struct {
				ID int32 `parquet:"name=id, type=INT32"`
			}

			fw := &failOnWriteN{failOn: tt.failOnWrite}
			pw, err := NewParquetWriter(fw, new(Entry), WithNP(1))
			require.NoError(t, err)

			err = pw.WriteStop()
			require.Error(t, err)
			require.True(t, errors.Is(err, errWrite), "expected %v to wrap %v", err, errWrite)
			require.Contains(t, err.Error(), tt.want)
		})
	}
}

func TestWriteStopAfterFailure(t *testing.T) {
	tests := []struct {
		name        string
		failOnWrite int
		want        string
	}{
		{
			name:        "footer",
			failOnWrite: 2,
			want:        "write footer",
		},
		{
			name:        "footer_size",
			failOnWrite: 3,
			want:        "write footer size",
		},
		{
			name:        "magic_tail",
			failOnWrite: 4,
			want:        "write magic tail",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			type Entry struct {
				ID int32 `parquet:"name=id, type=INT32"`
			}

			fw := &failOnWriteN{failOn: tt.failOnWrite}
			pw, err := NewParquetWriter(fw, new(Entry), WithNP(1))
			require.NoError(t, err)

			err = pw.WriteStop()
			require.ErrorIs(t, err, errWrite)
			require.Contains(t, err.Error(), tt.want)
			writeCount := fw.count

			err = pw.WriteStop()
			require.ErrorIs(t, err, errWrite)
			require.Contains(t, err.Error(), "previous WriteStop failed; file is incomplete")
			require.Equal(t, writeCount, fw.count)
		})
	}
}

func TestWriteRejectsNilRow(t *testing.T) {
	type row struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	pw, _, err := createTestParquetWriter(new(row))
	require.NoError(t, err)
	for name, value := range map[string]any{"nil": nil, "nil_pointer": (*row)(nil)} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, pw.Write(value), "nil row")
		})
	}
	require.NoError(t, pw.Write(&row{ID: 1}))
	require.NoError(t, pw.WriteStop())
	require.EqualValues(t, 1, pw.Footer.NumRows)
}

func TestWriteSnapshotsNestedByteFields(t *testing.T) {
	type nested struct {
		Value []byte `parquet:"name=value,type=BYTE_ARRAY"`
	}
	type row struct {
		Optional *[]byte           `parquet:"name=optional,type=BYTE_ARRAY,repetitiontype=OPTIONAL"`
		Repeated [][]byte          `parquet:"name=repeated,type=BYTE_ARRAY,repetitiontype=REPEATED"`
		List     [][]byte          `parquet:"name=list,type=LIST,valuetype=BYTE_ARRAY"`
		Map      map[string][]byte `parquet:"name=map,type=MAP,keytype=BYTE_ARRAY,valuetype=BYTE_ARRAY"`
		Nested   nested            `parquet:"name=nested"`
	}
	newRow := func(opt *[]byte) row {
		return row{
			Optional: opt,
			Repeated: [][]byte{[]byte("repeated"), {}},
			List:     [][]byte{{}, []byte("list")},
			Map:      map[string][]byte{"full": []byte("map"), "empty": {}},
			Nested:   nested{[]byte("nested")},
		}
	}
	ctx := t.Context()
	pw, buf, err := createTestParquetWriter(new(row), WithPageSize(1<<20))
	require.NoError(t, err)
	newRows := func() []row {
		full, empty := []byte("optional"), []byte{}
		return []row{newRow(&full), newRow(nil), newRow(&empty)}
	}
	want := newRows()
	for _, src := range newRows() {
		require.NoError(t, pw.WriteWithContext(ctx, src))
		if src.Optional != nil {
			clear(*src.Optional)
			*src.Optional = []byte("replacement")
		}
		clear(src.Repeated[0])
		src.Repeated[1] = []byte("replacement")
		clear(src.List[1])
		src.List[0] = []byte("replacement")
		clear(src.Map["full"])
		delete(src.Map, "empty")
		clear(src.Nested.Value)
	}
	require.Len(t, pw.objs, len(want), "rows must still be buffered when the caller mutates them")
	require.NoError(t, pw.WriteStopWithContext(ctx))
	pr, pf, err := createTestParquetReader(buf.Bytes(), new(row))
	require.NoError(t, err)
	defer func() { require.NoError(t, pf.Close()) }()
	defer func() { require.NoError(t, pr.ReadStopWithContext(ctx)) }()
	got := make([]row, len(want))
	require.NoError(t, pr.ReadWithContext(ctx, &got))
	require.Equal(t, want, got)
}
