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

func TestNewVariantReconstructor(t *testing.T) {
	// Create schema with variant
	variantInfo := &schema.VariantSchemaInfo{
		MetadataIdx:    2,
		ValueIdx:       3,
		TypedValueIdxs: []int32{4},
		IsShredded:     true,
	}

	sh := &schema.SchemaHandler{
		IndexMap: map[int32]string{
			2: "Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata",
			3: "Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value",
			4: "Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Typed_value",
		},
	}

	metadataTable := &layout.Table{
		Path:             []string{"Root", "Var", "Metadata"},
		Values:           []any{[]byte{0x01, 0x00, 0x00}},
		RepetitionLevels: []int32{0},
		DefinitionLevels: []int32{1},
	}
	valueTable := &layout.Table{
		Path:             []string{"Root", "Var", "Value"},
		Values:           []any{[]byte{0x00}},
		RepetitionLevels: []int32{0},
		DefinitionLevels: []int32{2},
	}
	typedValueTable := &layout.Table{
		Path:             []string{"Root", "Var", "Typed_value"},
		Values:           []any{int32(42)},
		RepetitionLevels: []int32{0},
		DefinitionLevels: []int32{2},
	}

	tableMap := &map[string]*layout.Table{
		"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata":    metadataTable,
		"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value":       valueTable,
		"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Typed_value": typedValueTable,
	}

	t.Run("all_tables_present", func(t *testing.T) {
		r := newVariantReconstructor(
			"Root"+common.ParGoPathDelimiter+"Var",
			variantInfo,
			tableMap,
			sh,
		)

		require.NotNil(t, r)
		require.Equal(t, "Root"+common.ParGoPathDelimiter+"Var", r.Path)
		require.NotNil(t, r.MetadataTable)
		require.NotNil(t, r.ValueTable)
		require.Len(t, r.TypedValueTables, 1)
	})

	t.Run("no_value_table", func(t *testing.T) {
		infoNoValue := &schema.VariantSchemaInfo{
			MetadataIdx:    2,
			ValueIdx:       -1, // No value column
			TypedValueIdxs: []int32{4},
			IsShredded:     true,
		}

		r := newVariantReconstructor(
			"Root"+common.ParGoPathDelimiter+"Var",
			infoNoValue,
			tableMap,
			sh,
		)

		require.NotNil(t, r)
		require.NotNil(t, r.MetadataTable)
		require.Nil(t, r.ValueTable)
		require.Len(t, r.TypedValueTables, 1)
	})

	t.Run("missing_tables_in_map", func(t *testing.T) {
		emptyTableMap := &map[string]*layout.Table{}

		r := newVariantReconstructor(
			"Root"+common.ParGoPathDelimiter+"Var",
			variantInfo,
			emptyTableMap,
			sh,
		)

		require.NotNil(t, r)
		require.Nil(t, r.MetadataTable)
		require.Nil(t, r.ValueTable)
		require.Empty(t, r.TypedValueTables)
	})
}

func TestVariantReconstructor_GetValueAtRow(t *testing.T) {
	sh := &schema.SchemaHandler{
		MapIndex: map[string]int32{
			"Root": 0,
			"Root" + common.ParGoPathDelimiter + "Var":                                          1,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": 2,
		},
		SchemaElements: []*parquet.SchemaElement{
			{Name: "Root"},
			{Name: "Var", RepetitionType: common.ToPtr(parquet.FieldRepetitionType_OPTIONAL)},
			{Name: "Metadata", RepetitionType: common.ToPtr(parquet.FieldRepetitionType_REQUIRED)},
		},
	}

	r := &variantReconstructor{
		SchemaHandler: sh,
	}

	t.Run("nil_table", func(t *testing.T) {
		result, err := r.getValueAtRow(nil, 0, nil, nil)
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("missing_table_in_maps", func(t *testing.T) {
		table := &layout.Table{
			Path:             []string{"Root", "Var", "Metadata"},
			Values:           []any{[]byte{0x01}},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}
		tableBgn := map[string]int{}
		tableEnd := map[string]int{}

		result, err := r.getValueAtRow(table, 0, tableBgn, tableEnd)
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("negative_bgn", func(t *testing.T) {
		table := &layout.Table{
			Path:             []string{"Root", "Var", "Metadata"},
			Values:           []any{[]byte{0x01}},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}
		tablePath := common.PathToStr(table.Path)
		tableBgn := map[string]int{tablePath: -1}
		tableEnd := map[string]int{tablePath: 1}

		result, err := r.getValueAtRow(table, 0, tableBgn, tableEnd)
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("valid_row_retrieval", func(t *testing.T) {
		table := &layout.Table{
			Path:             []string{"Root", "Var", "Metadata"},
			Values:           []any{[]byte{0x01, 0x00, 0x00}, []byte{0x02, 0x00, 0x00}},
			RepetitionLevels: []int32{0, 0},
			DefinitionLevels: []int32{1, 1},
		}
		tablePath := common.PathToStr(table.Path)
		tableBgn := map[string]int{tablePath: 0}
		tableEnd := map[string]int{tablePath: 2}

		result, err := r.getValueAtRow(table, 0, tableBgn, tableEnd)
		require.NoError(t, err)
		require.Equal(t, []byte{0x01, 0x00, 0x00}, result)

		result, err = r.getValueAtRow(table, 1, tableBgn, tableEnd)
		require.NoError(t, err)
		require.Equal(t, []byte{0x02, 0x00, 0x00}, result)
	})

	t.Run("row_not_found", func(t *testing.T) {
		table := &layout.Table{
			Path:             []string{"Root", "Var", "Metadata"},
			Values:           []any{[]byte{0x01, 0x00, 0x00}},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}
		tablePath := common.PathToStr(table.Path)
		tableBgn := map[string]int{tablePath: 0}
		tableEnd := map[string]int{tablePath: 1}

		result, err := r.getValueAtRow(table, 5, tableBgn, tableEnd)
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("null_value_low_definition_level", func(t *testing.T) {
		// When definition level is less than max, value is null
		table := &layout.Table{
			Path:             []string{"Root", "Var", "Metadata"},
			Values:           []any{nil},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{0}, // Lower than max
		}
		tablePath := common.PathToStr(table.Path)
		tableBgn := map[string]int{tablePath: 0}
		tableEnd := map[string]int{tablePath: 1}

		result, err := r.getValueAtRow(table, 0, tableBgn, tableEnd)
		require.NoError(t, err)
		require.Nil(t, result)
	})
}

func TestVariantReconstructor_Reconstruct(t *testing.T) {
	sh := &schema.SchemaHandler{
		MapIndex: map[string]int32{
			"Root": 0,
			"Root" + common.ParGoPathDelimiter + "Var":                                             1,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata":    2,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value":       3,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Typed_value": 4,
		},
		IndexMap: map[int32]string{
			0: "Root",
			1: "Root" + common.ParGoPathDelimiter + "Var",
			2: "Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata",
			3: "Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value",
			4: "Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Typed_value",
		},
		SchemaElements: []*parquet.SchemaElement{
			{Name: "Root"},
			{Name: "Var", RepetitionType: common.ToPtr(parquet.FieldRepetitionType_OPTIONAL)},
			{Name: "Metadata", RepetitionType: common.ToPtr(parquet.FieldRepetitionType_REQUIRED)},
			{Name: "Value", RepetitionType: common.ToPtr(parquet.FieldRepetitionType_OPTIONAL)},
			{Name: "Typed_value", RepetitionType: common.ToPtr(parquet.FieldRepetitionType_OPTIONAL)},
		},
	}

	t.Run("metadata_as_bytes", func(t *testing.T) {
		metadataTable := &layout.Table{
			Path:             []string{"Root", "Var", "Metadata"},
			Values:           []any{[]byte{0x01, 0x00, 0x00}},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}
		valueTable := &layout.Table{
			Path:             []string{"Root", "Var", "Value"},
			Values:           []any{[]byte{0x00}}, // null variant value
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{2},
		}

		tableMap := &map[string]*layout.Table{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": metadataTable,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value":    valueTable,
		}

		r := newVariantReconstructor(
			"Root"+common.ParGoPathDelimiter+"Var",
			&schema.VariantSchemaInfo{
				MetadataIdx:    2,
				ValueIdx:       3,
				TypedValueIdxs: nil,
				IsShredded:     false,
			},
			tableMap,
			sh,
		)

		tableBgn := map[string]int{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": 0,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value":    0,
		}
		tableEnd := map[string]int{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": 1,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value":    1,
		}

		variant, err := r.Reconstruct(0, tableBgn, tableEnd)
		require.NoError(t, err)
		require.NotNil(t, variant.Metadata)
		require.Equal(t, []byte{0x01, 0x00, 0x00}, variant.Metadata)
	})

	t.Run("metadata_as_string", func(t *testing.T) {
		metadataTable := &layout.Table{
			Path:             []string{"Root", "Var", "Metadata"},
			Values:           []any{string([]byte{0x01, 0x00, 0x00})},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}

		tableMap := &map[string]*layout.Table{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": metadataTable,
		}

		r := newVariantReconstructor(
			"Root"+common.ParGoPathDelimiter+"Var",
			&schema.VariantSchemaInfo{
				MetadataIdx:    2,
				ValueIdx:       -1,
				TypedValueIdxs: nil,
				IsShredded:     false,
			},
			tableMap,
			sh,
		)

		tableBgn := map[string]int{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": 0,
		}
		tableEnd := map[string]int{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": 1,
		}

		variant, err := r.Reconstruct(0, tableBgn, tableEnd)
		require.NoError(t, err)
		require.NotNil(t, variant.Metadata)
	})

	t.Run("metadata_unexpected_type", func(t *testing.T) {
		metadataTable := &layout.Table{
			Path:             []string{"Root", "Var", "Metadata"},
			Values:           []any{int32(123)}, // Unexpected type
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}

		tableMap := &map[string]*layout.Table{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": metadataTable,
		}

		r := newVariantReconstructor(
			"Root"+common.ParGoPathDelimiter+"Var",
			&schema.VariantSchemaInfo{
				MetadataIdx:    2,
				ValueIdx:       -1,
				TypedValueIdxs: nil,
				IsShredded:     false,
			},
			tableMap,
			sh,
		)

		tableBgn := map[string]int{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": 0,
		}
		tableEnd := map[string]int{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": 1,
		}

		_, err := r.Reconstruct(0, tableBgn, tableEnd)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unexpected metadata type")
	})

	t.Run("value_as_string", func(t *testing.T) {
		metadataTable := &layout.Table{
			Path:             []string{"Root", "Var", "Metadata"},
			Values:           []any{[]byte{0x01, 0x00, 0x00}},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}
		valueTable := &layout.Table{
			Path:             []string{"Root", "Var", "Value"},
			Values:           []any{string([]byte{0x00})},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{2},
		}

		tableMap := &map[string]*layout.Table{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": metadataTable,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value":    valueTable,
		}

		r := newVariantReconstructor(
			"Root"+common.ParGoPathDelimiter+"Var",
			&schema.VariantSchemaInfo{
				MetadataIdx:    2,
				ValueIdx:       3,
				TypedValueIdxs: nil,
				IsShredded:     false,
			},
			tableMap,
			sh,
		)

		tableBgn := map[string]int{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": 0,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value":    0,
		}
		tableEnd := map[string]int{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": 1,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value":    1,
		}

		variant, err := r.Reconstruct(0, tableBgn, tableEnd)
		require.NoError(t, err)
		require.NotNil(t, variant.Value)
	})

	t.Run("with_typed_value", func(t *testing.T) {
		metadataTable := &layout.Table{
			Path:             []string{"Root", "Var", "Metadata"},
			Values:           []any{[]byte{0x01, 0x00, 0x00}},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}
		typedValueTable := &layout.Table{
			Path:             []string{"Root", "Var", "Typed_value"},
			Values:           []any{int32(12345)},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{2},
		}

		tableMap := &map[string]*layout.Table{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata":    metadataTable,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Typed_value": typedValueTable,
		}

		r := newVariantReconstructor(
			"Root"+common.ParGoPathDelimiter+"Var",
			&schema.VariantSchemaInfo{
				MetadataIdx:    2,
				ValueIdx:       -1,
				TypedValueIdxs: []int32{4},
				IsShredded:     true,
			},
			tableMap,
			sh,
		)

		tableBgn := map[string]int{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata":    0,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Typed_value": 0,
		}
		tableEnd := map[string]int{
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata":    1,
			"Root" + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Typed_value": 1,
		}

		variant, err := r.Reconstruct(0, tableBgn, tableEnd)
		require.NoError(t, err)
		require.NotNil(t, variant.Value)
	})
}

func TestVariantReconstructor_Recursive(t *testing.T) {
	// Root.Var (VARIANT) shredded into:
	// Root.Var.Metadata
	// Root.Var.Typed_value.a.Metadata
	// Root.Var.Typed_value.a.Value

	// metadata: dict={0=>a}
	metadata := types.EncodeVariantMetadata([]string{"A"})

	// Inner variant for "a": value=123 (INT8)
	innerVariant := types.Variant{
		Metadata: metadata,
		Value:    types.EncodeVariantInt8(123),
	}

	mKey := common.PathToStr([]string{common.ParGoRootInName, "Var", "Metadata"})
	vKey := common.PathToStr([]string{common.ParGoRootInName, "Var", "Value"})
	imKey := common.PathToStr([]string{common.ParGoRootInName, "Var", "TypedValue", "A", "Metadata"})
	ivKey := common.PathToStr([]string{common.ParGoRootInName, "Var", "TypedValue", "A", "Value"})

	tableMap := map[string]*layout.Table{
		mKey: {
			Path:             []string{common.ParGoRootInName, "Var", "Metadata"},
			Values:           []any{metadata},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		},
		vKey: {
			Path:             []string{common.ParGoRootInName, "Var", "Value"},
			Values:           []any{nil},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{0},
		},
		imKey: {
			Path:             []string{common.ParGoRootInName, "Var", "TypedValue", "A", "Metadata"},
			Values:           []any{metadata},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		},
		ivKey: {
			Path:             []string{common.ParGoRootInName, "Var", "TypedValue", "A", "Value"},
			Values:           []any{innerVariant.Value},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		},
	}

	type Inner struct {
		Metadata []byte `parquet:"name=Metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
		Value    []byte `parquet:"name=Value, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
	}
	type TypedValue struct {
		A Inner `parquet:"name=A, repetitiontype=REQUIRED"`
	}
	type VarGroup struct {
		Metadata   []byte     `parquet:"name=Metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
		Value      []byte     `parquet:"name=Value, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
		TypedValue TypedValue `parquet:"name=TypedValue, repetitiontype=REQUIRED"`
	}

	sh, _ := schema.NewSchemaHandlerFromStruct(new(struct {
		Var VarGroup `parquet:"name=Var, type=VARIANT, repetitiontype=REQUIRED"`
	}))

	var info *schema.VariantSchemaInfo
	var path string
	for p, i := range sh.VariantSchemas {
		path = p
		info = i
		break
	}

	r := newVariantReconstructor(path, info, &tableMap, sh)

	tableBgn := map[string]int{mKey: 0, vKey: 0, imKey: 0, ivKey: 0}
	tableEnd := map[string]int{mKey: 1, vKey: 1, imKey: 1, ivKey: 1}

	v, err := r.Reconstruct(0, tableBgn, tableEnd)
	require.NoError(t, err)

	decoded, err := types.ConvertVariantValue(v)
	require.NoError(t, err)

	expected := map[string]any{"A": int8(123)}
	require.Equal(t, expected, decoded)
}

func TestVariantReconstructor_Reconstruct_Coverage(t *testing.T) {
	t.Run("reconstruct_value_error_propagation", func(t *testing.T) {
		metadata := types.EncodeVariantMetadata([]string{"a"})
		metadataTable := &layout.Table{
			Path:             []string{common.ParGoRootInName, "Var", "Metadata"},
			Values:           []any{metadata},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}

		// Incompatible value to trigger error in reconstructValue or getValueAtRow
		valueTable := &layout.Table{
			Path:             []string{common.ParGoRootInName, "Var", "Value"},
			Values:           []any{struct{ Bad bool }{Bad: true}},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}

		tableMap := map[string]*layout.Table{
			common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": metadataTable,
			common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value":    valueTable,
		}

		sh, _ := schema.NewSchemaHandlerFromStruct(new(struct {
			Var any `parquet:"name=Var, type=VARIANT"`
		}))

		var info *schema.VariantSchemaInfo
		var path string
		for p, i := range sh.VariantSchemas {
			path = p
			info = i
			break
		}

		r := newVariantReconstructor(path, info, &tableMap, sh)

		mKey := common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata"
		vKey := common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value"

		tableBgn := map[string]int{mKey: 0, vKey: 0}
		tableEnd := map[string]int{mKey: 1, vKey: 1}

		_, err := r.Reconstruct(0, tableBgn, tableEnd)
		// Should error because we passed a struct as BYTE_ARRAY value
		require.Error(t, err)
		require.Contains(t, err.Error(), "unexpected value type")
	})

	t.Run("reconstruct_returns_existing_variant", func(t *testing.T) {
		metadata := types.EncodeVariantMetadata([]string{"a"})
		expectedVariant := types.Variant{
			Metadata: metadata,
			Value:    types.EncodeVariantInt8(123),
		}

		// tableMap containing a Variant struct directly (if that's possible in some paths)
		// Actually reconstructValue returns Variant if it finds Metadata/Value children
		metadataTable := &layout.Table{
			Path:             []string{common.ParGoRootInName, "Var", "Metadata"},
			Values:           []any{metadata},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}
		valueTable := &layout.Table{
			Path:             []string{common.ParGoRootInName, "Var", "Value"},
			Values:           []any{expectedVariant.Value},
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}

		tableMap := map[string]*layout.Table{
			common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata": metadataTable,
			common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value":    valueTable,
		}

		sh, _ := schema.NewSchemaHandlerFromStruct(new(struct {
			Var any `parquet:"name=Var, type=VARIANT"`
		}))

		var info *schema.VariantSchemaInfo
		var path string
		for p, i := range sh.VariantSchemas {
			path = p
			info = i
			break
		}

		r := newVariantReconstructor(path, info, &tableMap, sh)

		mKey := common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata"
		vKey := common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value"

		tableBgn := map[string]int{mKey: 0, vKey: 0}
		tableEnd := map[string]int{mKey: 1, vKey: 1}

		v, err := r.Reconstruct(0, tableBgn, tableEnd)
		require.NoError(t, err)
		require.Equal(t, expectedVariant, v)
	})
}

func TestVariantReconstructor_reconstructValue_Coverage(t *testing.T) {
	t.Run("nested_list_reconstruction", func(t *testing.T) {
		// Root.Var (LIST) / List / Element (VARIANT) / {Metadata, Value}
		metadata := types.EncodeVariantMetadata([]string{})
		mKeyInt := common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "List" + common.ParGoPathDelimiter + "Element" + common.ParGoPathDelimiter + "Metadata"
		vKeyInt := common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "List" + common.ParGoPathDelimiter + "Element" + common.ParGoPathDelimiter + "Value"

		testCases := map[string]struct {
			logicalTypeOnly bool
		}{
			"converted-type":    {},
			"logical-type-only": {logicalTypeOnly: true},
		}
		for name, tc := range testCases {
			t.Run(name, func(t *testing.T) {
				tableMap := map[string]*layout.Table{
					mKeyInt: {
						Path:             []string{common.ParGoRootInName, "Var", "List", "Element", "Metadata"},
						Values:           []any{metadata, metadata},
						RepetitionLevels: []int32{0, 1},
						DefinitionLevels: []int32{1, 1},
					},
					vKeyInt: {
						Path:             []string{common.ParGoRootInName, "Var", "List", "Element", "Value"},
						Values:           []any{types.EncodeVariantInt8(1), types.EncodeVariantInt8(2)},
						RepetitionLevels: []int32{0, 1},
						DefinitionLevels: []int32{1, 1},
					},
				}

				sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
					Var []any `parquet:"name=Var, type=LIST, valuetype=VARIANT"`
				}))
				require.NoError(t, err)
				listElem := sh.SchemaElements[sh.MapIndex[common.ParGoRootInName+common.ParGoPathDelimiter+"Var"]]
				require.Equal(t, parquet.ConvertedType_LIST, listElem.GetConvertedType())
				if tc.logicalTypeOnly {
					listElem.ConvertedType = nil
					listElem.LogicalType = &parquet.LogicalType{LIST: &parquet.ListType{}}
				}

				r := &variantReconstructor{
					Path:          common.ParGoRootInName + common.ParGoPathDelimiter + "Var",
					tableMap:      &tableMap,
					SchemaHandler: sh,
				}
				tableBgn := map[string]int{mKeyInt: 0, vKeyInt: 0}
				tableEnd := map[string]int{mKeyInt: 2, vKeyInt: 2}

				res, err := r.reconstructValue(r.Path, 0, tableBgn, tableEnd, nil)
				require.NoError(t, err)
				v, err := types.AnyToVariant(res)
				require.NoError(t, err)
				got, err := types.ConvertVariantValue(v)
				require.NoError(t, err)
				require.Equal(t, []any{int8(1), int8(2)}, got)
			})
		}
	})

	t.Run("map_reconstruction_zip_slices", func(t *testing.T) {
		sh, _ := schema.NewSchemaHandlerFromStruct(new(struct {
			Obj []struct {
				A int32  `parquet:"name=a, type=INT32"`
				B string `parquet:"name=b, type=BYTE_ARRAY, convertedtype=UTF8"`
			} `parquet:"name=Obj, repetitiontype=REPEATED"`
		}))

		// Internal paths for repeated struct fields
		aPath := []string{common.ParGoRootInName, "Obj", "A"}
		bPath := []string{common.ParGoRootInName, "Obj", "B"}
		aKey := common.PathToStr(aPath)
		bKey := common.PathToStr(bPath)

		tableMap := map[string]*layout.Table{
			aKey: {
				Path:             aPath,
				Values:           []any{int32(1), int32(2)},
				RepetitionLevels: []int32{0, 1},
				DefinitionLevels: []int32{1, 1},
			},
			bKey: {
				Path:             bPath,
				Values:           []any{"x", "y"},
				RepetitionLevels: []int32{0, 1},
				DefinitionLevels: []int32{1, 1},
			},
		}

		r := &variantReconstructor{
			Path:          common.ParGoRootInName + common.ParGoPathDelimiter + "Obj",
			tableMap:      &tableMap,
			SchemaHandler: sh,
		}

		tableBgn := map[string]int{aKey: 0, bKey: 0}
		tableEnd := map[string]int{aKey: 2, bKey: 2}

		res, err := r.reconstructValue(r.Path, 0, tableBgn, tableEnd, nil)
		require.NoError(t, err)

		slice, ok := res.([]any)
		require.True(t, ok, "Expected slice, got %T", res)
		require.Len(t, slice, 2)

		m1 := slice[0].(map[string]any)
		require.Equal(t, int32(1), m1["a"])
		require.Equal(t, "x", m1["b"])

		m2 := slice[1].(map[string]any)
		require.Equal(t, int32(2), m2["a"])
		require.Equal(t, "y", m2["b"])
	})

	t.Run("metadata_as_string_and_variant_reconstruction", func(t *testing.T) {
		// 1. Test regular object reconstruction (non-variant, non-list)
		sh1, _ := schema.NewSchemaHandlerFromStruct(new(struct {
			Var struct {
				A int32 `parquet:"name=A, type=INT32"`
			} `parquet:"name=Var"`
		}))

		aKey1 := common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "A"
		tableMap1 := map[string]*layout.Table{
			aKey1: {
				Path:             []string{common.ParGoRootInName, "Var", "A"},
				Values:           []any{int32(42)},
				RepetitionLevels: []int32{0},
				DefinitionLevels: []int32{1},
			},
		}

		r1 := &variantReconstructor{
			Path:          common.ParGoRootInName + common.ParGoPathDelimiter + "Var",
			tableMap:      &tableMap1,
			SchemaHandler: sh1,
		}

		tableBgn1 := map[string]int{aKey1: 0}
		tableEnd1 := map[string]int{aKey1: 1}

		res1, err := r1.reconstructValue(r1.Path, 0, tableBgn1, tableEnd1, nil)
		require.NoError(t, err)
		m1 := res1.(map[string]any)
		require.Equal(t, int32(42), m1["A"])

		// 2. Test metadata as string in a VARIANT group
		type VarGroup struct {
			Metadata []byte `parquet:"name=Metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
			Value    []byte `parquet:"name=Value, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
		}
		sh2, _ := schema.NewSchemaHandlerFromStruct(new(struct {
			Var VarGroup `parquet:"name=Var, type=VARIANT, repetitiontype=REQUIRED"`
		}))
		mKey2 := common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata"
		vKey2 := common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value"
		tableMap2 := map[string]*layout.Table{
			mKey2: {
				Path:             []string{common.ParGoRootInName, "Var", "Metadata"},
				Values:           []any{string([]byte{0x01, 0x00, 0x00})},
				RepetitionLevels: []int32{0},
				DefinitionLevels: []int32{1},
			},
			vKey2: {
				Path:             []string{common.ParGoRootInName, "Var", "Value"},
				Values:           []any{types.EncodeVariantInt32(123)},
				RepetitionLevels: []int32{0},
				DefinitionLevels: []int32{1},
			},
		}
		r2 := &variantReconstructor{
			Path:          common.ParGoRootInName + common.ParGoPathDelimiter + "Var",
			tableMap:      &tableMap2,
			SchemaHandler: sh2,
		}
		tableBgn2 := map[string]int{mKey2: 0, vKey2: 0}
		tableEnd2 := map[string]int{mKey2: 1, vKey2: 1}

		res2, err := r2.reconstructValue(r2.Path, 0, tableBgn2, tableEnd2, nil)
		require.NoError(t, err)
		v2, ok := res2.(types.Variant)
		require.True(t, ok, "Expected types.Variant, got %T", res2)
		require.Equal(t, []byte{0x01, 0x00, 0x00}, v2.Metadata)

		// 3. Trigger ReconstructVariant error fallback
		type VarGroupTyped struct {
			Metadata   []byte `parquet:"name=Metadata, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
			Value      []byte `parquet:"name=Value, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
			TypedValue []byte `parquet:"name=TypedValue, type=BYTE_ARRAY, repetitiontype=REQUIRED"`
		}
		sh3, _ := schema.NewSchemaHandlerFromStruct(new(struct {
			Var VarGroupTyped `parquet:"name=Var, type=VARIANT, repetitiontype=REQUIRED"`
		}))
		tKey3 := common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "TypedValue"
		tableMap2[tKey3] = &layout.Table{
			Path:             []string{common.ParGoRootInName, "Var", "TypedValue"},
			Values:           []any{func() {}}, // Incompatible type for variant encoding
			RepetitionLevels: []int32{0},
			DefinitionLevels: []int32{1},
		}
		tableBgn2[tKey3], tableEnd2[tKey3] = 0, 1

		r3 := &variantReconstructor{
			Path:          common.ParGoRootInName + common.ParGoPathDelimiter + "Var",
			tableMap:      &tableMap2,
			SchemaHandler: sh3,
		}

		res3, err := r3.reconstructValue(r3.Path, 0, tableBgn2, tableEnd2, nil)
		require.NoError(t, err)
		require.Nil(t, res3)
	})

	t.Run("reconstruct_null_and_variant_direct", func(t *testing.T) {
		sh, _ := schema.NewSchemaHandlerFromStruct(new(struct {
			Var int32 `parquet:"name=Var, type=VARIANT"`
		}))
		r := &variantReconstructor{
			Path:          common.ParGoRootInName + common.ParGoPathDelimiter + "Var",
			tableMap:      &map[string]*layout.Table{},
			SchemaHandler: sh,
		}
		// Null case
		v, err := r.Reconstruct(0, map[string]int{}, map[string]int{})
		require.NoError(t, err)
		valNull, _ := types.ConvertVariantValue(v)
		require.Nil(t, valNull)

		// Variant direct case
		mKey := common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Metadata"
		vKey := common.ParGoRootInName + common.ParGoPathDelimiter + "Var" + common.ParGoPathDelimiter + "Value"
		tableMap := map[string]*layout.Table{
			mKey: {
				Path:             []string{common.ParGoRootInName, "Var", "Metadata"},
				Values:           []any{[]byte{0x01, 0x00, 0x00}},
				RepetitionLevels: []int32{0},
				DefinitionLevels: []int32{1},
			},
			vKey: {
				Path:             []string{common.ParGoRootInName, "Var", "Value"},
				Values:           []any{types.EncodeVariantInt32(123)},
				RepetitionLevels: []int32{0},
				DefinitionLevels: []int32{1},
			},
		}
		r = &variantReconstructor{Path: r.Path, SchemaHandler: sh, tableMap: &tableMap}
		v, err = r.Reconstruct(0, map[string]int{mKey: 0, vKey: 0}, map[string]int{mKey: 1, vKey: 1})
		require.NoError(t, err)
		valDirect, _ := types.ConvertVariantValue(v)
		require.Equal(t, int32(123), valDirect)
	})

	t.Run("reconstruct_any_to_variant", func(t *testing.T) {
		sh, _ := schema.NewSchemaHandlerFromStruct(new(struct {
			Var int32 `parquet:"name=Var, type=INT32"`
		}))
		tKey := common.ParGoRootInName + common.ParGoPathDelimiter + "Var"
		tableMap := map[string]*layout.Table{
			tKey: {
				Path:             []string{common.ParGoRootInName, "Var"},
				Values:           []any{int32(123)},
				RepetitionLevels: []int32{0},
				DefinitionLevels: []int32{1},
			},
		}
		r := &variantReconstructor{
			Path:          common.ParGoRootInName + common.ParGoPathDelimiter + "Var",
			tableMap:      &tableMap,
			SchemaHandler: sh,
		}
		v, err := r.Reconstruct(0, map[string]int{tKey: 0}, map[string]int{tKey: 1})
		require.NoError(t, err)
		valAny, _ := types.ConvertVariantValue(v)
		require.Equal(t, int32(123), valAny)
	})
}

func TestReconstructRepeatedShreddedVariantDictionaries(t *testing.T) {
	type residual struct {
		Value []byte `parquet:"name=value, type=BYTE_ARRAY"`
	}
	type fields struct {
		F residual `parquet:"name=f"`
	}
	type element struct {
		Metadata    []byte `parquet:"name=metadata, type=BYTE_ARRAY"`
		Typed_value fields `parquet:"name=typed_value"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(struct {
		Items []element `parquet:"name=items, type=LIST"`
	}))
	require.NoError(t, err)
	path := []string{common.ParGoRootInName, "Items", "List", "Element"}
	tables := map[string]*layout.Table{}
	bgn, end := map[string]int{}, map[string]int{}
	add := func(suffix []string, values []any) {
		p := append(append([]string{}, path...), suffix...)
		dl, err := sh.MaxDefinitionLevel(p)
		require.NoError(t, err)
		key := common.PathToStr(p)
		tables[key] = &layout.Table{Path: p, Values: values, RepetitionLevels: []int32{0, 1}, DefinitionLevels: []int32{dl, dl}}
		bgn[key], end[key] = 0, 2
	}
	add([]string{"Metadata"}, []any{types.EncodeVariantMetadata([]string{"f", "p"}), types.EncodeVariantMetadata([]string{"f", "q", "r"})})
	one := [][]byte{types.EncodeVariantInt8(1)}
	add([]string{"Typed_value", "F", "Value"}, []any{types.EncodeVariantObject([]int{1}, one), types.EncodeVariantObject([]int{2}, one)})
	r := variantReconstructor{Path: common.PathToStr(path[:2]), tableMap: &tables, SchemaHandler: sh}
	got, err := r.Reconstruct(0, bgn, end)
	require.NoError(t, err)
	value, err := types.ConvertVariantValue(got)
	require.NoError(t, err)
	require.Equal(t, []any{map[string]any{"f": map[string]any{"p": int8(1)}}, map[string]any{"f": map[string]any{"r": int8(1)}}}, value)

	add([]string{"Metadata"}, []any{nil, int32(42)})
	_, err = r.Reconstruct(0, bgn, end)
	require.ErrorContains(t, err, "variant element 1 metadata")
}

func BenchmarkVariantCollectionWidth(b *testing.B) {
	type row struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	for _, width := range []int{0, 512} {
		b.Run(fmt.Sprintf("unrelated-%d", width), func(b *testing.B) {
			sh, err := schema.NewSchemaHandlerFromStruct(new(row))
			require.NoError(b, err)
			values := make([]any, 128)
			for i := range values {
				values[i] = int32(i)
			}
			tables, err := Marshal([]any{row{values}}, sh)
			require.NoError(b, err)
			for i := range width {
				path := []string{common.ParGoRootInName, fmt.Sprintf("Other%d", i)}
				(*tables)[common.PathToStr(path)] = &layout.Table{Path: path}
			}
			path := sh.PathMap.Children["V"].Path
			begins, ends := map[string]int{}, map[string]int{}
			for p, t := range *tables {
				ends[p] = len(t.Values)
			}
			b.ReportAllocs()
			for b.Loop() {
				r := newVariantReconstructor(path, sh.VariantSchemas[path], tables, sh)
				r.elementLevel = 1
				_, err := r.collectionTable(begins, ends)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
