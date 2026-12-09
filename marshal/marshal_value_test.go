package marshal

import (
	"math"
	"reflect"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/types"
)

func TestMarshalVariant(t *testing.T) {
	type MyStruct struct {
		Var any `parquet:"name=var, type=VARIANT, repetitiontype=OPTIONAL"`
	}

	sh, err := schema.NewSchemaHandlerFromStruct(new(MyStruct))
	require.NoError(t, err)

	data := []any{
		MyStruct{
			Var: &types.Variant{
				Metadata: types.EncodeVariantMetadata([]string{"a"}),
				Value:    types.EncodeVariantInt8(123),
			},
		},
		MyStruct{
			Var: &types.Variant{
				Metadata: types.EncodeVariantMetadata([]string{"b"}),
				Value:    types.EncodeVariantString("hello"),
			},
		},
		MyStruct{Var: nil}, // nil variant
	}

	res, err := Marshal(data, sh)
	require.NoError(t, err)
	require.NotNil(t, res)

	// Check if all tables are present
	require.Contains(t, *res, common.ParGoRootInName+common.ParGoPathDelimiter+"Var"+common.ParGoPathDelimiter+"Metadata")
	require.Contains(t, *res, common.ParGoRootInName+common.ParGoPathDelimiter+"Var"+common.ParGoPathDelimiter+"Value")

	metadataTable := (*res)[common.ParGoRootInName+common.ParGoPathDelimiter+"Var"+common.ParGoPathDelimiter+"Metadata"]
	valueTable := (*res)[common.ParGoRootInName+common.ParGoPathDelimiter+"Var"+common.ParGoPathDelimiter+"Value"]

	require.Equal(t, 3, len(metadataTable.Values))
	require.Equal(t, 3, len(valueTable.Values))

	// HandleVariant serves this path as well as the JSON one, and it appends the encoded
	// bytes to their tables directly, so the struct path states what those bytes are
	// rather than only how many rows arrived.
	for i, want := range []types.Variant{
		{Metadata: types.EncodeVariantMetadata([]string{"a"}), Value: types.EncodeVariantInt8(123)},
		{Metadata: types.EncodeVariantMetadata([]string{"b"}), Value: types.EncodeVariantString("hello")},
	} {
		require.Equal(t, string(want.Metadata), metadataTable.Values[i], "row %d metadata", i)
		require.Equal(t, string(want.Value), valueTable.Values[i], "row %d value", i)
	}

	// Third row should be nil
	require.Nil(t, metadataTable.Values[2])
	require.Nil(t, valueTable.Values[2])
}

func TestMarshalVariant_Error(t *testing.T) {
	t.Run("unsupported_type", func(t *testing.T) {
		type MyStruct struct {
			Var any `parquet:"name=var, type=VARIANT"`
		}

		sh, err := schema.NewSchemaHandlerFromStruct(new(MyStruct))
		require.NoError(t, err)

		// complex128 is not supported by AnyToVariant
		data := []any{MyStruct{Var: complex(1, 2)}}
		_, err = Marshal(data, sh)
		require.Error(t, err)
		require.Contains(t, err.Error(), "convert to variant")
	})

	t.Run("missing_pathmap_children", func(t *testing.T) {
		type MyStruct struct {
			Var any `parquet:"name=var, type=VARIANT"`
		}

		sh, err := schema.NewSchemaHandlerFromStruct(new(MyStruct))
		require.NoError(t, err)

		// Manually break PathMap for the variant field
		pathMap := sh.PathMap.Children["Var"]
		require.NotNil(t, pathMap)

		// Save original children and delete one
		origChildren := pathMap.Children
		pathMap.Children = make(map[string]*schema.PathMapType)
		for k, v := range origChildren {
			if k != "Value" { // missing "Value"
				pathMap.Children[k] = v
			}
		}

		data := []any{MyStruct{Var: types.Variant{
			Metadata: types.EncodeVariantMetadata([]string{"a"}),
			Value:    types.EncodeVariantInt8(123),
		}}}

		// Since we want to test HandleVariant directly or through Marshal
		// Marshal uses mapStruct.Marshal internally
		_, err = Marshal(data, sh)
		require.Error(t, err)
		require.Contains(t, err.Error(), "missing required children")
	})

	t.Run("missing_child_table", func(t *testing.T) {
		type MyStruct struct {
			Var any `parquet:"name=var, type=VARIANT"`
		}

		sh, err := schema.NewSchemaHandlerFromStruct(new(MyStruct))
		require.NoError(t, err)

		pathMap := sh.PathMap.Children["Var"]
		require.NotNil(t, pathMap)
		se := sh.SchemaElements[sh.MapIndex[pathMap.Path]]

		node := &Node{
			Val:     reflect.ValueOf(map[string]any{"a": int32(1)}),
			PathMap: pathMap,
		}
		// The variant children are appended straight to their tables, so a table map
		// that does not describe them is reported rather than dereferenced.
		for _, present := range []string{"", "Metadata"} {
			res := map[string]*layout.Table{}
			if present != "" {
				res[pathMap.Children[present].Path] = layout.NewEmptyTable()
			}
			_, handled, err := HandleVariant(node, se, res, sh, NewNodeBuf(1), nil)
			require.True(t, handled)
			require.ErrorContains(t, err, "has no table")
		}
	})
}

func TestMarshalUnknown(t *testing.T) {
	type Row struct {
		NullCol *int32 `parquet:"name=null_col, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL"`
	}

	sh, err := schema.NewSchemaHandlerFromStruct(new(Row))
	require.NoError(t, err)

	t.Run("nil_value_accepted", func(t *testing.T) {
		rows := []any{Row{NullCol: nil}}
		_, err := Marshal(rows, sh)
		require.NoError(t, err)
	})

	t.Run("non_nil_value_rejected", func(t *testing.T) {
		val := int32(42)
		rows := []any{Row{NullCol: &val}}
		_, err := Marshal(rows, sh)
		require.Error(t, err)
		require.Contains(t, err.Error(), "UNKNOWN column")
		require.Contains(t, err.Error(), "nil value")
	})
}

// TestMarshalIntegerRange pins that a struct writes only an integer its annotated column holds, rather than truncating it.
func TestMarshalIntegerRange(t *testing.T) {
	// int and uint maximums pass 32 bits only where those types are 64 bits wide.
	maxUint := uint64(math.MaxUint)
	maxIntStored, maxIntErr := any(int32(math.MaxInt32)), ""
	maxUintStored, maxUintErr := any(int64(maxUint)), ""
	if strconv.IntSize == 64 {
		maxIntStored, maxIntErr = nil, "INT32 value 9223372036854775807 is out of range"
		maxUintStored, maxUintErr = nil, "INT64 value 18446744073709551615 is out of range"
	}
	testCases := []struct {
		name   string
		value  any
		tag    string
		stored any
		errMsg string
	}{
		{name: "int16 at INT32", value: int16(-5), tag: "type=INT32", stored: int32(-5)},
		{name: "uint32 at INT64", value: uint32(5), tag: "type=INT64", stored: int64(5)},
		{name: "int64 at INT32", value: int64(5), tag: "type=INT32", stored: int32(5)},
		{name: "int64 beyond INT32", value: int64(1<<32 + 5), tag: "type=INT32", errMsg: "INT32 value 4294967301 is out of range"},
		{name: "uint64 beyond INT64", value: uint64(1<<63 + 1), tag: "type=INT64", errMsg: "INT64 value 9223372036854775809 is out of range"},
		{name: "uint64 at UINT_64", value: uint64(1<<63 + 1), tag: "type=INT64, convertedtype=UINT_64", stored: int64(-1<<63 + 1)},
		{name: "uint32 beyond INT32", value: uint32(1 << 31), tag: "type=INT32", errMsg: "INT32 value 2147483648 is out of range"},
		{name: "uint32 at UINT_32", value: uint32(1 << 31), tag: "type=INT32, convertedtype=UINT_32", stored: int32(-1 << 31)},
		{name: "int32 above UINT_8", value: int32(256), tag: "type=INT32, convertedtype=UINT_8", errMsg: "UINT_8 value 256 is out of range"},
		{name: "int16 above INTEGER(8,true)", value: int16(128), tag: "type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=8, logicaltype.issigned=true", errMsg: "INT_8 value 128 is out of range"},
		{name: "int held in any", value: any(int(5)), tag: "type=INT64", stored: int64(5)},
		{name: "int at INT32", value: int(-5), tag: "type=INT32", stored: int32(-5)},
		{name: "int max at INT32", value: int(math.MaxInt), tag: "type=INT32", stored: maxIntStored, errMsg: maxIntErr},
		{name: "int negative at UINT_64", value: int(-1), tag: "type=INT64, convertedtype=UINT_64", errMsg: "UINT_64 value -1 is out of range"},
		{name: "uint max at UINT_64", value: uint(math.MaxUint), tag: "type=INT64, convertedtype=UINT_64", stored: int64(maxUint)},
		{name: "uint max at INT64", value: uint(math.MaxUint), tag: "type=INT64", stored: maxUintStored, errMsg: maxUintErr},
		{name: "uintptr at UINT_32", value: uintptr(math.MaxUint32), tag: "type=INT32, convertedtype=UINT_32", stored: int32(-1)},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			fieldType := reflect.TypeOf(tc.value)
			if tc.name == "int held in any" {
				fieldType = reflect.TypeFor[any]()
			}
			rowType := reflect.StructOf([]reflect.StructField{{Name: "V", Type: fieldType, Tag: reflect.StructTag(`parquet:"name=v, ` + tc.tag + `"`)}})
			row := reflect.New(rowType).Elem()
			row.Field(0).Set(reflect.ValueOf(tc.value))
			sh, err := schema.NewSchemaHandlerFromStruct(reflect.New(rowType).Interface())
			require.NoError(t, err)

			tables, err := Marshal([]any{row.Interface()}, sh)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []any{tc.stored}, (*tables)[common.ParGoRootInName+common.ParGoPathDelimiter+"V"].Values)
		})
	}
}

func TestHandleUnknown(t *testing.T) {
	type customer struct {
		ID *int32 `parquet:"name=id, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL"`
	}
	type record struct {
		Client customer `parquet:"name=customer"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(record))
	require.NoError(t, err)
	tables, err := setupTableMap(sh, 1)
	require.NoError(t, err)
	node := &Node{Val: reflect.ValueOf(1), PathMap: sh.PathMap.Children["Client"].Children["ID"]}
	table := tables[node.PathMap.Path]
	_, _, err = HandleUnknown(node, table.Schema, tables, nil)
	require.EqualError(t, err, "UNKNOWN column must have nil value, got non-nil")

	_, _, err = HandleUnknown(node, table.Schema, nil, nil)
	require.EqualError(t, err, "UNKNOWN column must have nil value, got non-nil")

	_, err = Marshal([]any{record{Client: customer{ID: common.ToPtr(int32(1))}}}, sh)
	require.EqualError(t, err, "process node customer.id: UNKNOWN column must have nil value, got non-nil")

	node.Val = reflect.Value{}
	_, handled, err := HandleUnknown(node, table.Schema, tables, nil)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, []any{nil}, table.Values)
}

func TestMarshalRepeatedVariantMapRow(t *testing.T) {
	type row struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	values := []any{"a", []any{"b"}}
	tables, err := Marshal([]any{map[string]any{"V": values}}, sh)
	require.NoError(t, err)
	var got []row
	require.NoError(t, Unmarshal(tables, 0, 1, &got, sh, ""))
	require.Equal(t, []row{{values}}, got)
}

func TestMarshalOptionalVariantMapRow(t *testing.T) {
	type row struct {
		V *any `parquet:"name=v, type=VARIANT"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	tables, err := Marshal([]any{map[string]any{"V": nil}, map[string]any{"V": "x"}}, sh)
	require.NoError(t, err)
	var got []row
	require.NoError(t, Unmarshal(tables, 0, 2, &got, sh, ""))
	var x any = "x"
	require.Equal(t, []row{{}, {&x}}, got)
}
