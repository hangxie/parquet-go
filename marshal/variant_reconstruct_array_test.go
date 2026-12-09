package marshal

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/layout"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/types"
)

func TestRepeatedVariantShreddedArrays(t *testing.T) {
	type element struct {
		Value       *[]byte `parquet:"name=value, type=BYTE_ARRAY"`
		Typed_value *int32  `parquet:"name=typed_value, type=INT32"`
	}
	type physical struct {
		Metadata    []byte     `parquet:"name=metadata, type=BYTE_ARRAY"`
		Value       *[]byte    `parquet:"name=value, type=BYTE_ARRAY"`
		Typed_value *[]element `parquet:"name=typed_value, type=LIST"`
	}
	type stored struct {
		V []physical `parquet:"name=v, repetitiontype=REPEATED"`
	}

	meta := types.EncodeVariantMetadata(nil)
	array := func(numbers ...int32) physical {
		list := make([]element, len(numbers))
		for i := range numbers {
			list[i].Typed_value = &numbers[i]
		}
		return physical{Metadata: meta, Typed_value: &list}
	}
	residual := types.EncodeVariantString("scalar")
	encodedNull := types.EncodeVariantNull()
	nullElement := []element{{Value: &encodedNull}}
	rows := []any{
		stored{},
		stored{[]physical{array(), array(1), array(2, 3, 4)}},
		stored{[]physical{array(5, 6), array(), {Metadata: meta, Value: &residual}, {Metadata: meta, Typed_value: &nullElement}}},
	}
	want := []shreddedArrayRow{
		{},
		{[]any{[]any{}, []any{int32(1)}, []any{int32(2), int32(3), int32(4)}}},
		{[]any{[]any{int32(5), int32(6)}, []any{}, "scalar", []any{nil}}},
	}
	checkShreddedArrays(t, new(stored), rows, want)
}

func TestRepeatedVariantNestedShreddedArrays(t *testing.T) {
	type leaf struct {
		Typed_value *int32 `parquet:"name=typed_value, type=INT32"`
	}
	type element struct {
		Typed_value *[]leaf `parquet:"name=typed_value, type=LIST"`
	}
	type physical struct {
		Metadata    []byte     `parquet:"name=metadata, type=BYTE_ARRAY"`
		Typed_value *[]element `parquet:"name=typed_value, type=LIST"`
	}
	type stored struct {
		V []physical `parquet:"name=v, repetitiontype=REPEATED"`
	}
	meta := types.EncodeVariantMetadata(nil)
	empty := []leaf{}
	pair := []leaf{{common.ToPtr(int32(7))}, {common.ToPtr(int32(8))}}
	first := []element{{&empty}, {&pair}}
	second := []element{{&pair}}
	rows := []any{stored{[]physical{{meta, &first}, {meta, &second}}}}
	want := []shreddedArrayRow{{[]any{
		[]any{[]any{}, []any{int32(7), int32(8)}},
		[]any{[]any{int32(7), int32(8)}},
	}}}
	checkShreddedArrays(t, new(stored), rows, want)
}

type shreddedArrayRow struct{ V []any }

func checkShreddedArrays(t *testing.T, physical any, rows []any, want []shreddedArrayRow) {
	t.Helper()
	sh, tables := shreddedArrayTables(t, physical, rows)
	boundsList := [][2]int{{0, len(rows)}}
	if len(rows) > 1 {
		for i := range rows {
			boundsList = append(boundsList, [2]int{i, i + 1})
		}
	}
	for _, bounds := range boundsList {
		t.Run(fmt.Sprint(bounds), func(t *testing.T) {
			var got []shreddedArrayRow
			require.NoError(t, Unmarshal(tables, bounds[0], bounds[1], &got, sh, ""))
			require.Equal(t, want[bounds[0]:bounds[1]], got)
		})
	}
}

func shreddedArrayTables(t *testing.T, physical any, rows []any) (*schema.SchemaHandler, *map[string]*layout.Table) {
	t.Helper()
	sh, err := schema.NewSchemaHandlerFromStruct(physical)
	require.NoError(t, err)
	tables, err := Marshal(rows, sh)
	require.NoError(t, err)
	// Write the physical columns first, then read them with the file's VARIANT annotation.
	sh.SchemaElements[sh.MapIndex[sh.PathMap.Children["V"].Path]].LogicalType = &parquet.LogicalType{VARIANT: parquet.NewVariantType()}
	sh, err = schema.NewSchemaHandlerFromSchemaHandlerWithError(sh)
	require.NoError(t, err)
	return sh, tables
}

func TestRepeatedVariantMalformedArrayElement(t *testing.T) {
	type element struct {
		Value       *[]byte `parquet:"name=value, type=BYTE_ARRAY"`
		Typed_value *int32  `parquet:"name=typed_value, type=INT32"`
	}
	type variant struct {
		Metadata    []byte     `parquet:"name=metadata, type=BYTE_ARRAY"`
		Typed_value *[]element `parquet:"name=typed_value, type=LIST"`
	}
	type stored struct {
		V []variant `parquet:"name=v, repetitiontype=REPEATED"`
	}
	scalar := types.EncodeVariantString("x")
	elements := []element{{Value: &scalar}, {Typed_value: common.ToPtr(int32(1))}}
	row := stored{[]variant{{types.EncodeVariantMetadata(nil), &elements}}}
	for _, tc := range []struct {
		name   string
		damage func(*layout.Table)
		want   string
	}{
		{"short column", func(leaf *layout.Table) {
			leaf.Values = leaf.Values[:1]
			leaf.DefinitionLevels = leaf.DefinitionLevels[:1]
			leaf.RepetitionLevels = leaf.RepetitionLevels[:1]
		}, "misaligned VARIANT child"},
		{"invalid residual", func(leaf *layout.Table) { leaf.Values[0] = true }, "unexpected value type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sh, tables := shreddedArrayTables(t, new(stored), []any{row})
			key := common.PathToStr([]string{common.ParGoRootInName, "V", "Typed_value", "List", "Element", "Value"})
			tc.damage((*tables)[key])
			var dst []shreddedArrayRow
			require.ErrorContains(t, Unmarshal(tables, 0, 1, &dst, sh, ""), tc.want)
		})
	}
}
