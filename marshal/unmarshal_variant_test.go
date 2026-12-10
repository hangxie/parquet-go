package marshal

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/types"
)

// Tests for shredded variant reconstruction functions

func TestSetVariantValue(t *testing.T) {
	t.Run("simple_struct_with_variant", func(t *testing.T) {
		type SimpleStruct struct {
			Name string
			Var  types.Variant
		}

		sliceRecords := make(map[any]*SliceRecord)

		testStruct := SimpleStruct{Name: "test"}
		root := reflect.ValueOf(&testStruct).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		err := setVariantValue(root, []string{common.ParGoRootInName, "Var"}, 1, variant, 0, sliceRecords)
		require.NoError(t, err)
		require.Equal(t, variant, testStruct.Var)
	})

	t.Run("struct_with_pointer_variant", func(t *testing.T) {
		type StructWithPtrVariant struct {
			Name string
			Var  *types.Variant
		}

		sliceRecords := make(map[any]*SliceRecord)

		testStruct := StructWithPtrVariant{Name: "test"}
		root := reflect.ValueOf(&testStruct).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		err := setVariantValue(root, []string{common.ParGoRootInName, "Var"}, 1, variant, 0, sliceRecords)
		require.NoError(t, err)
		require.NotNil(t, testStruct.Var)
		require.Equal(t, variant, *testStruct.Var)
	})

	t.Run("nested_struct_with_variant", func(t *testing.T) {
		type Inner struct {
			Var types.Variant
		}
		type Outer struct {
			Inner Inner
		}

		sliceRecords := make(map[any]*SliceRecord)

		testStruct := Outer{}
		root := reflect.ValueOf(&testStruct).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		err := setVariantValue(root, []string{common.ParGoRootInName, "Inner", "Var"}, 1, variant, 0, sliceRecords)
		require.NoError(t, err)
		require.Equal(t, variant, testStruct.Inner.Var)
	})

	t.Run("slice_of_structs_with_variant", func(t *testing.T) {
		type ItemWithVariant struct {
			Var types.Variant
		}

		sliceRecords := make(map[any]*SliceRecord)

		testSlice := []ItemWithVariant{{}, {}}
		root := reflect.ValueOf(&testSlice).Elem()

		// Create slice record to track slice values
		sliceRecords[valueIdentity(root)] = &SliceRecord{
			Values: []reflect.Value{
				reflect.ValueOf(&testSlice[0]).Elem(),
				reflect.ValueOf(&testSlice[1]).Elem(),
			},
			Index: 0,
		}

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		err := setVariantValue(root, []string{common.ParGoRootInName, "Var"}, 1, variant, 1, sliceRecords)
		require.NoError(t, err)
		require.Equal(t, variant, testSlice[1].Var)
	})

	t.Run("field_not_found", func(t *testing.T) {
		type SimpleStruct struct {
			Name string
		}

		sliceRecords := make(map[any]*SliceRecord)

		testStruct := SimpleStruct{Name: "test"}
		root := reflect.ValueOf(&testStruct).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		err := setVariantValue(root, []string{common.ParGoRootInName, "NonExistent"}, 1, variant, 0, sliceRecords)
		require.Error(t, err)
		require.Contains(t, err.Error(), "not found")
	})

	t.Run("pointer_initialization", func(t *testing.T) {
		type StructWithPtrNested struct {
			Inner *struct {
				Var types.Variant
			}
		}

		sliceRecords := make(map[any]*SliceRecord)

		testStruct := StructWithPtrNested{}
		root := reflect.ValueOf(&testStruct).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		err := setVariantValue(root, []string{common.ParGoRootInName, "Inner", "Var"}, 1, variant, 0, sliceRecords)
		require.NoError(t, err)
		require.NotNil(t, testStruct.Inner)
		require.Equal(t, variant, testStruct.Inner.Var)
	})

	t.Run("slice_index_out_of_bounds", func(t *testing.T) {
		type ItemWithVariant struct {
			Var types.Variant
		}

		sliceRecords := make(map[any]*SliceRecord)

		testSlice := []ItemWithVariant{{}}
		root := reflect.ValueOf(&testSlice).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		// rowIdx 5 is out of bounds for a slice with 1 element
		err := setVariantValue(root, []string{common.ParGoRootInName, "Var"}, 1, variant, 5, sliceRecords)
		require.Error(t, err)
		require.Contains(t, err.Error(), "out of bounds")
	})

	t.Run("byte_slice_error", func(t *testing.T) {
		type StructWithBytes struct {
			Data []byte
		}

		sliceRecords := make(map[any]*SliceRecord)

		testStruct := StructWithBytes{Data: []byte{1, 2, 3}}
		root := reflect.ValueOf(&testStruct).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		err := setVariantValue(root, []string{common.ParGoRootInName, "Data", "Var"}, 1, variant, 0, sliceRecords)
		require.Error(t, err)
		require.Contains(t, err.Error(), "[]byte")
	})

	t.Run("unexpected_kind", func(t *testing.T) {
		type StructWithInt struct {
			Value int
		}

		sliceRecords := make(map[any]*SliceRecord)

		testStruct := StructWithInt{Value: 42}
		root := reflect.ValueOf(&testStruct).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		err := setVariantValue(root, []string{common.ParGoRootInName, "Value", "Var"}, 1, variant, 0, sliceRecords)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unexpected kind")
	})

	t.Run("path_end_not_variant_type", func(t *testing.T) {
		type StructWithString struct {
			Name string
		}

		sliceRecords := make(map[any]*SliceRecord)

		testStruct := StructWithString{Name: "test"}
		root := reflect.ValueOf(&testStruct).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		err := setVariantValue(root, []string{common.ParGoRootInName, "Name"}, 1, variant, 0, sliceRecords)
		require.Error(t, err)
		require.Contains(t, err.Error(), "could not set variant value at path end")
	})

	t.Run("slice_direct_access_without_sliceRecords", func(t *testing.T) {
		type ItemWithVariant struct {
			Var types.Variant
		}

		sliceRecords := make(map[any]*SliceRecord) // Empty - no SliceRecord for this slice

		testSlice := []ItemWithVariant{{}, {}, {}}
		root := reflect.ValueOf(&testSlice).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		// Access row 1 without SliceRecord - should use direct po.Index(rowIdx)
		err := setVariantValue(root, []string{common.ParGoRootInName, "Var"}, 1, variant, 1, sliceRecords)
		require.NoError(t, err)
		require.Equal(t, variant, testSlice[1].Var)
	})

	t.Run("path_ends_at_variant_type_directly", func(t *testing.T) {
		// Test case where the path ends right at a types.Variant field
		sliceRecords := make(map[any]*SliceRecord)

		// Create a Variant directly
		testVariant := types.Variant{}
		root := reflect.ValueOf(&testVariant).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		// Path is just the root (empty path after prefix)
		err := setVariantValue(root, []string{common.ParGoRootInName}, 1, variant, 0, sliceRecords)
		require.NoError(t, err)
		require.Equal(t, variant, testVariant)
	})

	t.Run("path_ends_at_pointer_to_variant_directly", func(t *testing.T) {
		// Test case where the path ends at a *types.Variant field
		sliceRecords := make(map[any]*SliceRecord)

		var testVariant *types.Variant
		root := reflect.ValueOf(&testVariant).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x00},
		}

		// Path is just the root (empty path after prefix)
		err := setVariantValue(root, []string{common.ParGoRootInName}, 1, variant, 0, sliceRecords)
		require.NoError(t, err)
		require.NotNil(t, testVariant)
		require.Equal(t, variant, *testVariant)
	})
}

func TestUnmarshal_ShreddedVariant_NoDuplicateRows(t *testing.T) {
	type VariantRow struct {
		ID      int32 `parquet:"name=id, type=INT32"`
		Variant any   `parquet:"name=variant, type=VARIANT"`
	}

	sh, err := schema.NewSchemaHandlerFromStruct(new(VariantRow))
	require.NoError(t, err)

	// Manually inject VariantSchemas info to simulate a shredded variant.
	// NewSchemaHandlerFromStruct creates "Parquet_go_root", "ID", "Variant", "Variant.Metadata", "Variant.Value"
	variantPath := common.ParGoRootInName + common.ParGoPathDelimiter + "Variant"

	// We verify indices
	var metadataIdx, valueIdx int32
	if idx, ok := sh.MapIndex[variantPath+common.ParGoPathDelimiter+"Metadata"]; ok {
		metadataIdx = idx
	} else {
		t.Fatal("Metadata index not found")
	}
	if idx, ok := sh.MapIndex[variantPath+common.ParGoPathDelimiter+"Value"]; ok {
		valueIdx = idx
	} else {
		t.Fatal("Value index not found")
	}

	sh.VariantSchemas = map[string]*schema.VariantSchemaInfo{
		variantPath: {
			MetadataIdx: metadataIdx,
			ValueIdx:    valueIdx,
			IsShredded:  true, // Mark as shredded to trigger the reconstruction path
		},
	}

	numRows := 10
	idValues := make([]any, numRows)
	// Metadata: version 1, empty dict -> 0x01 0x00 0x00
	metaBytes := []byte{0x01, 0x00, 0x00}
	metaValues := make([]any, numRows)
	// Value: null -> 0x00
	valBytes := []byte{0x00}
	valValues := make([]any, numRows)

	rLs := make([]int32, numRows) // all 0
	dLs := make([]int32, numRows) // all 0 (REQUIRED fields)

	for i := 0; i < numRows; i++ {
		idValues[i] = int32(i)
		metaValues[i] = metaBytes
		valValues[i] = valBytes
		rLs[i] = 0
		dLs[i] = 0
	}

	tableMap := map[string]*layout.Table{
		common.ParGoRootInName + common.ParGoPathDelimiter + "ID": {
			Path:             []string{common.ParGoRootInName, "ID"},
			Values:           idValues,
			RepetitionLevels: rLs,
			DefinitionLevels: dLs,
		},
		common.ParGoRootInName + common.ParGoPathDelimiter + "Variant" + common.ParGoPathDelimiter + "Metadata": {
			Path:             []string{common.ParGoRootInName, "Variant", "Metadata"},
			Values:           metaValues,
			RepetitionLevels: rLs,
			DefinitionLevels: dLs,
		},
		common.ParGoRootInName + common.ParGoPathDelimiter + "Variant" + common.ParGoPathDelimiter + "Value": {
			Path:             []string{common.ParGoRootInName, "Variant", "Value"},
			Values:           valValues,
			RepetitionLevels: rLs,
			DefinitionLevels: dLs,
		},
	}

	dst := make([]VariantRow, 0)
	err = Unmarshal(&tableMap, 0, numRows, &dst, sh, "")
	require.NoError(t, err)
	require.Len(t, dst, numRows, "Row count should match input rows without duplication")

	for i := 0; i < numRows; i++ {
		require.Equal(t, int32(i), dst[i].ID)
		// With Variant as any, it should be decoded.
		// A Variant with empty metadata and NULL value decodes to nil.
		require.Nil(t, dst[i].Variant)
	}
}

func TestExpandRootForVariants_Coverage(t *testing.T) {
	// Test slice expansion
	testSlice := []int32{1}
	root := reflect.ValueOf(&testSlice).Elem()
	sliceRecords := make(map[any]*SliceRecord)

	expandRootForVariants(root, 5, sliceRecords)
	require.Equal(t, 5, root.Len())
	require.Equal(t, int32(1), testSlice[0])

	// Test with sliceRecord already having enough values
	sliceRecords[valueIdentity(root)] = &SliceRecord{Values: make([]reflect.Value, 10)}
	expandRootForVariants(root, 5, sliceRecords)
	require.Equal(t, 5, root.Len()) // No further expansion
}

func TestAssignVariant_NullAndInterface(t *testing.T) {
	nullVariant := types.Variant{Value: []byte{0x00}} // null variant

	t.Run("assignVariantDirect_null_interface", func(t *testing.T) {
		var i any
		po := reflect.ValueOf(&i).Elem()
		err := assignVariantDirect(po, nullVariant)
		require.NoError(t, err)
		require.Nil(t, i)
	})

	t.Run("assignVariantPtr_null", func(t *testing.T) {
		var v *types.Variant
		po := reflect.ValueOf(&v).Elem()
		err := assignVariantPtr(po, nullVariant)
		require.NoError(t, err)
		require.Nil(t, v)
	})

	t.Run("assignVariantPtr_interface_fallback", func(t *testing.T) {
		var i any
		pi := &i
		po := reflect.ValueOf(&pi).Elem()

		variant := types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    []byte{0x02, 0x01, 0x01}, // decodes to something
		}

		err := assignVariantPtr(po, variant)
		require.NoError(t, err)
		require.NotNil(t, i)
	})
}

func TestSetDecodedOrFallback_Coverage(t *testing.T) {
	var i any
	po := reflect.ValueOf(&i).Elem()

	// Corrupt variant that fails to decode
	corruptVariant := types.Variant{
		Metadata: []byte{0xFF},
		Value:    []byte{0xFF},
	}

	require.NoError(t, setDecodedOrFallback(po, corruptVariant))
	// It seems it decodes to a map if it cannot find a better representation but doesn't error
	require.NotNil(t, i)
}

func TestNavigateToVariantTarget_Coverage(t *testing.T) {
	t.Run("nil_interface_at_end", func(t *testing.T) {
		var i any
		root := reflect.ValueOf(&i).Elem()
		variant := types.Variant{Value: []byte{0x01}}
		res, err := navigateToVariantTarget(root, []string{"Root"}, 0, variant, 0, nil)
		require.NoError(t, err)
		require.Equal(t, variant, i)
		require.Equal(t, variant, res.Interface())
	})

	t.Run("nil_interface_middle_error", func(t *testing.T) {
		var i any
		root := reflect.ValueOf(&i).Elem()
		variant := types.Variant{Value: []byte{0x01}}
		_, err := navigateToVariantTarget(root, []string{"Root", "Child"}, 0, variant, 0, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "cannot navigate through nil interface")
	})

	t.Run("interface_elem", func(t *testing.T) {
		type S struct{ Var types.Variant }
		var i any = S{}
		root := reflect.ValueOf(&i).Elem()
		variant := types.Variant{Value: []byte{0x01}}
		// Note: navigateToVariantTarget on interface elem will return a non-settable value if not careful
		// but we just want to hit the code path.
		_, err := navigateToVariantTarget(root, []string{"Root", "Var"}, 0, variant, 0, nil)
		require.Error(t, err) // Struct fields from interface elem are not settable
	})
}

func TestVariantDefinitionLevels(t *testing.T) {
	table := &layout.Table{
		Path:             []string{"Metadata"},
		DefinitionLevels: []int32{0, 2, 3, 1, 0},
	}
	for _, tc := range []struct {
		name       string
		table      *layout.Table
		begin, end int
		want       []int32
	}{
		{"missing metadata", nil, 0, 1, nil},
		{"empty range", table, 2, 2, nil},
		{"batch offset", table, 1, 4, []int32{2, 3, 1}},
		{"final batch", table, 3, 5, []int32{1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &variantReconstructor{MetadataTable: tc.table}
			got := variantDefinitionLevels(r, map[string]int{"Metadata": tc.begin}, map[string]int{"Metadata": tc.end})
			require.Equal(t, tc.want, got)
		})
	}
}

func TestUnmarshalNestedVariantGroupBatch(t *testing.T) {
	type inner struct {
		V any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	type outer struct {
		Inner *inner `parquet:"name=inner"`
	}
	type row struct {
		Outer *outer `parquet:"name=outer"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	values := []any{row{Outer: &outer{Inner: &inner{V: "skip"}}}, row{}, row{Outer: &outer{}}, row{Outer: &outer{Inner: &inner{}}}}
	tables, err := Marshal(values, sh)
	require.NoError(t, err)

	var got []row
	require.NoError(t, Unmarshal(tables, 1, 4, &got, sh, ""))
	require.Equal(t, []row{{}, {Outer: &outer{}}, {Outer: &outer{Inner: &inner{}}}}, got)
}

func TestUnmarshalAbsentParentOfRequiredVariant(t *testing.T) {
	type group struct {
		V any `parquet:"name=v, type=VARIANT, repetitiontype=REQUIRED"`
	}
	type row struct {
		G *group `parquet:"name=g"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	tables, err := Marshal([]any{row{}}, sh)
	require.NoError(t, err)
	var got []row
	require.NoError(t, Unmarshal(tables, 0, 1, &got, sh, ""))
	require.Equal(t, []row{{}}, got)
}

func TestUnmarshalRepeatedVariant(t *testing.T) {
	type item struct {
		I int32 `parquet:"name=i, type=INT32"`
		V any   `parquet:"name=v, type=VARIANT"`
	}
	type repeatedGroup struct {
		L []item `parquet:"name=l, repetitiontype=REPEATED"`
	}
	type listGroup struct {
		L []item `parquet:"name=l, type=LIST"`
	}
	type repeated struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	type list struct {
		L []any `parquet:"name=l, type=LIST, valuetype=VARIANT"`
	}
	type mapping struct {
		M map[string]any `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=VARIANT"`
	}
	items := []item{{1, "a"}, {2, "b"}}
	values := []any{"a", "b"}
	for _, tc := range []struct {
		name string
		row  any
		next any
	}{
		{"repeated group", repeatedGroup{items}, repeatedGroup{[]item{{3, "c"}}}},
		{"list of groups", listGroup{items}, listGroup{[]item{{3, "c"}}}},
		{"repeated variant", repeated{values}, repeated{[]any{[]any{"c"}}}},
		{"list of variants", list{values}, list{[]any{"c"}}},
		{"map of variants", mapping{map[string]any{"one": "a", "two": "b"}}, mapping{map[string]any{"three": "c"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rowType := reflect.TypeOf(tc.row)
			sh, err := schema.NewSchemaHandlerFromStruct(reflect.New(rowType).Interface())
			require.NoError(t, err)
			rows := []any{reflect.Zero(rowType).Interface(), tc.row, tc.next}
			tables, err := Marshal(rows, sh)
			require.NoError(t, err)
			for _, bounds := range [][2]int{{0, 3}, {0, 1}, {1, 2}, {2, 3}} {
				dst := reflect.New(reflect.SliceOf(rowType))
				require.NoError(t, Unmarshal(tables, bounds[0], bounds[1], dst.Interface(), sh, ""))
				result := dst.Elem()
				require.Equal(t, bounds[1]-bounds[0], result.Len())
				for i := range result.Len() {
					if i+bounds[0] == 0 {
						require.Empty(t, result.Index(i).Field(0).Interface())
					} else {
						require.Equal(t, rows[i+bounds[0]], result.Index(i).Interface())
					}
				}
			}
		})
	}
}

func TestUnmarshalAbsentVariantIntoExistingRow(t *testing.T) {
	type group struct {
		V *any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	type row struct {
		V *any   `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
		G *group `parquet:"name=g"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	tables, err := Marshal([]any{row{}, row{G: &group{}}}, sh)
	require.NoError(t, err)

	var previous any = "previous"
	got := []row{{V: &previous, G: &group{V: &previous}}, {G: &group{V: &previous}}}
	require.NoError(t, Unmarshal(tables, 0, 2, &got, sh, ""))
	require.Equal(t, []row{{}, {G: &group{}}}, got)

	type rawRow struct {
		V types.Variant
		G *group
	}
	raw, err := types.AnyToVariant("previous")
	require.NoError(t, err)
	rawRows := []rawRow{{V: raw}}
	require.NoError(t, Unmarshal(tables, 0, 1, &rawRows, sh, ""))
	require.Equal(t, types.Variant{Metadata: []byte{1, 0, 0}, Value: []byte{0}}, rawRows[0].V)
}

func TestUnmarshalAbsentVariantMissingField(t *testing.T) {
	type row struct {
		V *any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	tables, err := Marshal([]any{row{}}, sh)
	require.NoError(t, err)

	var missing []struct{}
	err = Unmarshal(tables, 0, 1, &missing, sh, "")
	require.ErrorContains(t, err, "set variant at v row 0")
	require.ErrorContains(t, err, `field "V" not found`)
}

func TestUnmarshalDirectVariantColumn(t *testing.T) {
	type row struct {
		V any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	null := types.Variant{Metadata: types.EncodeVariantMetadata(nil), Value: types.EncodeVariantNull()}
	value, err := types.AnyToVariant("last")
	require.NoError(t, err)
	input := []any{row{}, row{V: null}, row{V: value}}
	tables, err := Marshal(input, sh)
	require.NoError(t, err)

	var raw []types.Variant
	var decoded []any
	var pointers []*any
	var nilValue any
	var last any = "last"
	path := common.PathToStr([]string{common.ParGoRootInName, "V"})
	for _, tc := range []struct {
		name      string
		dst, want any
	}{
		{"raw", &raw, &[]types.Variant{null, null, value}},
		{"decoded", &decoded, &[]any{nil, nil, "last"}},
		{"decoded pointers", &pointers, &[]*any{nil, &nilValue, &last}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, Unmarshal(tables, 0, len(input), tc.dst, sh, path))
			require.Equal(t, tc.want, tc.dst)
		})
	}
}

func TestOptionalVariantPointerRoundTrip(t *testing.T) {
	type group struct {
		V *any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	type row struct {
		V *any   `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
		G *group `parquet:"name=g"`
	}
	var null any
	var value any = "x"
	rows := []row{{}, {G: &group{}}, {&null, &group{&value}}, {&value, &group{&null}}}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	tables, err := Marshal([]any{rows[0], rows[1], rows[2], rows[3]}, sh)
	require.NoError(t, err)
	var got []row
	require.NoError(t, Unmarshal(tables, 0, len(rows), &got, sh, ""))
	require.Equal(t, rows, got)
}

func TestUnmarshalVariantCollectionAlignment(t *testing.T) {
	type row struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	for _, tc := range []struct {
		name   string
		levels []int32
		want   string
	}{
		{"missing value", []int32{0}, "misaligned"},
		{"extra value", []int32{0, 1, 1}, "misaligned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tables, err := Marshal([]any{row{[]any{"a", "b"}}}, sh)
			require.NoError(t, err)
			table := (*tables)[sh.PathMap.Children["V"].Children["Value"].Path]
			table.Values = make([]any, len(tc.levels))
			table.DefinitionLevels = make([]int32, len(tc.levels))
			table.RepetitionLevels = tc.levels
			var dst []row
			require.ErrorContains(t, Unmarshal(tables, 0, 1, &dst, sh, ""), tc.want)
		})
	}
}

func TestUnmarshalVariantCollectionErrors(t *testing.T) {
	type row struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	tables, err := Marshal([]any{row{[]any{"a"}}}, sh)
	require.NoError(t, err)
	var missingField []struct{}
	require.ErrorContains(t, Unmarshal(tables, 0, 1, &missingField, sh, ""), "field \"V\" not found")
	var dst []row
	pm := sh.PathMap.Children["V"]
	(*tables)[pm.Children["Value"].Path].Values[0] = 42
	require.ErrorContains(t, Unmarshal(tables, 0, 1, &dst, sh, ""), "unexpected value type")
	delete(sh.MapIndex, pm.Path)
	require.ErrorContains(t, Unmarshal(tables, 0, 1, &dst, sh, ""), "name not in schema")
	delete(*tables, pm.Children["Metadata"].Path)
	require.NoError(t, Unmarshal(tables, 0, 1, &dst, sh, ""))
}

// TestUnmarshalVariantIntoInterfaceWithMethods pins that a decoded value an interface cannot hold is an error, not a panic.
func TestUnmarshalVariantIntoInterfaceWithMethods(t *testing.T) {
	type plain struct {
		V any `parquet:"name=v, type=VARIANT"`
	}
	type list struct {
		L []any `parquet:"name=l, type=LIST, valuetype=VARIANT"`
	}
	type nested struct {
		Group plain `parquet:"name=group"`
	}
	for name, tc := range map[string]struct {
		row    any
		target any
	}{
		"plain into an interface": {plain{"a"}, []struct{ V fmt.Stringer }{}},
		"plain into a pointer":    {plain{"a"}, []struct{ V *fmt.Stringer }{}},
		"list into interfaces":    {list{[]any{"a", "b"}}, []struct{ L []error }{}},
		// The group's interface is reached with its VARIANT field still to go.
		"group into an interface": {nested{plain{"a"}}, []struct{ Group error }{}},
	} {
		t.Run(name, func(t *testing.T) {
			sh, err := schema.NewSchemaHandlerFromStruct(reflect.New(reflect.TypeOf(tc.row)).Interface())
			require.NoError(t, err)
			tables, err := Marshal([]any{tc.row}, sh)
			require.NoError(t, err)
			dst := reflect.New(reflect.TypeOf(tc.target)).Interface()
			require.NotPanics(t, func() { err = Unmarshal(tables, 0, 1, dst, sh, "") })
			require.ErrorContains(t, err, "does not implement")
		})
	}
}
