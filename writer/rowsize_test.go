package writer

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/cycle"
	"github.com/hangxie/parquet-go/v3/schema"
)

func TestRowSize(t *testing.T) {
	type item struct {
		V    int64 `parquet:"name=v, type=INT64"`
		Note string
	}
	type record struct {
		ID      int32            `parquet:"name=id, type=INT32"`
		Name    *string          `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Items   []item           `parquet:"name=items, type=LIST"`
		Tags    []string         `parquet:"name=tags, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REPEATED"`
		Counts  map[string]int32 `parquet:"name=counts, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
		Blob    []byte           `parquet:"name=blob, type=BYTE_ARRAY"`
		Variant any              `parquet:"name=variant, type=VARIANT, repetitiontype=OPTIONAL"`
		Cache   []byte           // never written, so never counted
		Parent  *record          // never written, so never walked
	}
	name := "abc"
	row := &record{
		ID:      1,
		Name:    &name,
		Items:   []item{{V: 2, Note: "ignored"}, {V: 3}},
		Tags:    []string{"x", "yz"},
		Counts:  map[string]int32{"key": 4},
		Blob:    []byte{1, 2, 3, 4, 5},
		Variant: map[string]any{"k": "vv"},
		Cache:   make([]byte, 1<<20),
	}
	row.Parent = row

	pw, _, err := createTestParquetWriter(new(record), WithNP(1))
	require.NoError(t, err)
	// id 4, name 3, items 8+8, tags 1+2, counts 3+4, blob 5, variant "k" and "vv".
	require.Equal(t, int64(4+3+16+3+7+5+3), pw.rowSize(reflect.ValueOf(row)))

	selfMap := map[string]any{"k": "vv"}
	selfMap["self"] = selfMap
	row.Variant = selfMap
	require.Positive(t, pw.rowSize(reflect.ValueOf(row)), "a cyclic VARIANT is counted until the guard stops it")

	t.Run("map row counts only the schema's keys", func(t *testing.T) {
		pw, _, err := createTestParquetWriter(`{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=id, inname=ID, type=INT64"}]}`, WithNP(1))
		require.NoError(t, err)
		require.Equal(t, int64(8), pw.rowSize(reflect.ValueOf(map[string]any{"ID": int64(1), "Other": make([]byte, 100)})))
	})

	t.Run("other writers size the whole row", func(t *testing.T) {
		pw, err := NewCSVWriterFromWriterWithContext(t.Context(), []string{"name=a, type=INT64"}, new(nopWriter))
		require.NoError(t, err)
		r := reflect.ValueOf([]any{int64(1)})
		require.Equal(t, common.SizeOf(r), pw.rowSize(r))
	})
}

type nopWriter struct{}

func (nopWriter) Write(p []byte) (int, error) { return len(p), nil }

func TestValueSize(t *testing.T) {
	selfSlice := []any{"ab", nil}
	selfSlice[1] = selfSlice
	var g cycle.Guard
	for name, tc := range map[string]struct {
		value any
		want  int64
	}{
		"nil":         {nil, 0},
		"nil pointer": {(*int64)(nil), 0},
		"bytes":       {[]byte{1, 2}, 2},
		"array":       {[2]int64{1, 2}, 16},
		"bool":        {true, 1},
		"float32":     {float32(1), 4},
		"cycle":       {selfSlice, 2 * (cycle.Depth + 1)},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, valueSize(&g, reflect.ValueOf(tc.value)))
		})
	}
}

func TestSchemaSizeShapesOutsideTheSchema(t *testing.T) {
	type row struct {
		ID    int64            `parquet:"name=id, type=INT64"`
		Attrs map[string]int32 `parquet:"name=attrs, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	}
	pw, _, err := createTestParquetWriter(new(row), WithNP(1))
	require.NoError(t, err)
	sh := pw.SchemaHandler
	root := sh.PathMap
	noKeyValue := &schema.PathMapType{Path: root.Children["Attrs"].Path, Children: map[string]*schema.PathMapType{"X": root.Children["ID"]}}

	require.Equal(t, int64(3), schemaSize(sh, reflect.ValueOf([]byte{1, 2, 3}), root), "a []byte at a group is sized whole")
	require.Zero(t, schemaSize(sh, reflect.ValueOf([]int64{1}), root), "a slice without List.Element is not written")
	require.Equal(t, int64(4+4), schemaSize(sh, reflect.ValueOf(map[string]int32{"abcd": 1}), noKeyValue), "a MAP without Key_value is sized whole")
	require.Equal(t, int64(8), schemaSize(sh, reflect.ValueOf(int64(1)), root), "a scalar at a group is sized whole")
}
