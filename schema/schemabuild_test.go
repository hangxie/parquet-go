package schema

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/parquet"
)

// TestNewSchemaHandlerFromSchemaList_MalformedChildren guards the index-out-of-range
// panic fuzzing found: a schema whose declared NumChildren exceeds the number of
// elements must not over-index the element slice during DFS traversal.
func TestNewSchemaHandlerFromSchemaList_MalformedChildren(t *testing.T) {
	// Root claims 5 children but only one more element follows.
	schemas := []*parquet.SchemaElement{
		{Name: "parquet_go_root", NumChildren: common.ToPtr(int32(5)), RepetitionType: common.ToPtr(parquet.FieldRepetitionType_REQUIRED)},
		{Name: "col", Type: common.ToPtr(parquet.Type_INT32), RepetitionType: common.ToPtr(parquet.FieldRepetitionType_REQUIRED)},
	}

	require.NotPanics(t, func() {
		sh := NewSchemaHandlerFromSchemaList(schemas)
		require.NotNil(t, sh)
		// GetTypes/GetType walk the same tree and must also stay in bounds.
		require.NotPanics(t, func() { _ = sh.GetTypes() })
		_, _ = sh.GetType(sh.GetRootInName())
	})
}

func TestNewSchemaHandlerFromSchemaList(t *testing.T) {
	// Create a simple schema element list directly
	requiredRep := parquet.FieldRepetitionType_REQUIRED
	optionalRep := parquet.FieldRepetitionType_OPTIONAL
	int32Type := parquet.Type_INT32
	byteArrayType := parquet.Type_BYTE_ARRAY
	utf8Conv := parquet.ConvertedType_UTF8
	numChildren := int32(2)

	schemaElements := []*parquet.SchemaElement{
		{Name: common.ParGoRootInName, RepetitionType: &requiredRep, NumChildren: &numChildren},
		{Name: "Field1", Type: &int32Type, RepetitionType: &requiredRep},
		{Name: "Field2", Type: &byteArrayType, ConvertedType: &utf8Conv, RepetitionType: &optionalRep},
	}

	schema2 := NewSchemaHandlerFromSchemaList(schemaElements)

	// Verify that the schema was created correctly from the list
	require.Equal(t, len(schemaElements), len(schema2.SchemaElements))
	require.Equal(t, common.ParGoRootInName, schema2.SchemaElements[0].Name)
	require.Equal(t, "Field1", schema2.SchemaElements[1].Name)
	require.Equal(t, "Field2", schema2.SchemaElements[2].Name)

	// Verify the schema elements properties
	require.Equal(t, "REQUIRED", schema2.SchemaElements[1].RepetitionType.String())
	require.Equal(t, "INT32", schema2.SchemaElements[1].Type.String())

	require.Equal(t, "OPTIONAL", schema2.SchemaElements[2].RepetitionType.String())
	require.Equal(t, "BYTE_ARRAY", schema2.SchemaElements[2].Type.String())
	require.Equal(t, "UTF8", schema2.SchemaElements[2].ConvertedType.String())

	// Verify that maps were created properly
	require.NotNil(t, schema2.MapIndex)
	require.NotNil(t, schema2.PathMap)
}

func TestNewSchemaHandlerFromStruct(t *testing.T) {
	tests := []struct {
		name              string
		structDef         any
		expectedErrorText string
		validateSchema    func(t *testing.T, schema *SchemaHandler)
	}{
		{name: "nil-object", expectedErrorText: "pointer to a struct"},
		{name: "non-pointer", structDef: struct{}{}, expectedErrorText: "pointer to a struct"},
		{name: "non-struct-pointer", structDef: new(int), expectedErrorText: "pointer to a struct"},
		{name: "typed-nil-pointer", structDef: (*struct{})(nil)},
		{
			name: "invalid_tag",
			structDef: new(struct {
				Id int32 `parquet:"foo=bar, type=INT32"`
			}),
			expectedErrorText: "unrecognized tag 'foo'",
		},
		{
			name: "invalid_type",
			structDef: new(struct {
				Name string `parquet:"name=name, type=UTF8"`
			}),
			expectedErrorText: "field [Name] with type [UTF8]: not a valid Type strin",
		},
		{
			name: "ignore_field_without_tag",
			structDef: new(struct {
				Id   int32 `parquet:"name=id, type=INT32, ConvertedType=INT_32"`
				Name string
			}),
			validateSchema: func(t *testing.T, schema *SchemaHandler) {
				require.Equal(t, 2, len(schema.SchemaElements))
				require.Equal(t, common.ParGoRootInName, schema.SchemaElements[0].Name)
				require.Equal(t, "Id", schema.SchemaElements[1].Name)
				require.Equal(t, "INT32", schema.SchemaElements[1].Type.String())
				require.Equal(t, "REQUIRED", schema.SchemaElements[1].RepetitionType.String())
				require.True(t, schema.SchemaElements[1].LogicalType.IsSetINTEGER())
				require.Equal(t, "INT_32", schema.SchemaElements[1].ConvertedType.String())
			},
		},
		{
			name: "pointer_field",
			structDef: new(struct {
				Name *string `parquet:"name=name, type=BYTE_ARRAY, ConvertedType=UTF8"`
			}),
			validateSchema: func(t *testing.T, schema *SchemaHandler) {
				require.Equal(t, 2, len(schema.SchemaElements))
				require.Equal(t, common.ParGoRootInName, schema.SchemaElements[0].Name)
				require.Equal(t, "Name", schema.SchemaElements[1].Name)
				require.Equal(t, "BYTE_ARRAY", schema.SchemaElements[1].Type.String())
				require.Equal(t, "OPTIONAL", schema.SchemaElements[1].RepetitionType.String())
				require.True(t, schema.SchemaElements[1].LogicalType.IsSetSTRING())
				require.Equal(t, "UTF8", schema.SchemaElements[1].ConvertedType.String())
			},
		},
		{
			name: "map_missing_value_type",
			structDef: new(struct {
				MapField map[string]*int32 `parquet:"name=map, type=MAP, convertedtype=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8"`
			}),
			expectedErrorText: "field [Value] with type []: not a valid Type string",
		},
		{
			name: "map_missing_key_type",
			structDef: new(struct {
				MapField map[string]*int32 `parquet:"name=map, type=MAP, convertedtype=MAP, valuetype=INT32"`
			}),
			expectedErrorText: "field [Key] with type []: not a valid Type string",
		},
		{
			name: "nested_struct_invalid_convertedtype",
			structDef: new(struct {
				Nested struct {
					Value int32 `parquet:"name=value, type=INT32"`
				} `parquet:"name=nested, convertedtype=INVALID_CONVERTED_TYPE"`
			}),
			expectedErrorText: "with convertedtype [INVALID_CONVERTED_TYPE]",
		},
		{
			name: "list_invalid_logicaltype",
			structDef: new(struct {
				Items []int32 `parquet:"name=items, type=LIST, logicaltype=DECIMAL, logicaltype.precision=bad, valuetype=INT32"`
			}),
			expectedErrorText: "parse logicaltype.precision",
		},
		{
			name: "variant_invalid_convertedtype",
			structDef: new(struct {
				Data any `parquet:"name=data, type=VARIANT, logicaltype=VARIANT, convertedtype=INVALID_CONVERTED_TYPE"`
			}),
			expectedErrorText: "with convertedtype [INVALID_CONVERTED_TYPE]",
		},
		{
			name: "map_good",
			structDef: new(struct {
				MapField1 map[string]*int32  `parquet:"name=map1, type=MAP, convertedtype=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
				MapField2 *map[*string]int32 `parquet:"name=map2, type=MAP, convertedtype=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
			}),
			validateSchema: func(t *testing.T, schema *SchemaHandler) {
				require.Equal(t, 9, len(schema.SchemaElements))
				require.Equal(t, common.ParGoRootInName, schema.SchemaElements[0].Name)
				require.Equal(t, "MapField1", schema.SchemaElements[1].Name)
				require.Equal(t, "Key_value", schema.SchemaElements[2].Name)
				require.Equal(t, "Key", schema.SchemaElements[3].Name)
				require.Equal(t, "Value", schema.SchemaElements[4].Name)
				require.Equal(t, "MapField2", schema.SchemaElements[5].Name)
				require.Equal(t, "Key_value", schema.SchemaElements[6].Name)
				require.Equal(t, "Key", schema.SchemaElements[7].Name)
				require.Equal(t, "Value", schema.SchemaElements[8].Name)

				require.Equal(t, "REQUIRED", schema.SchemaElements[1].RepetitionType.String())
				require.Equal(t, int32(1), schema.SchemaElements[1].GetNumChildren())
				require.Nil(t, schema.SchemaElements[1].Type)
				require.Equal(t, "MAP", schema.SchemaElements[1].ConvertedType.String())

				require.Equal(t, "REPEATED", schema.SchemaElements[2].RepetitionType.String())
				require.Equal(t, int32(2), schema.SchemaElements[2].GetNumChildren())
				require.Nil(t, schema.SchemaElements[2].Type)
				require.Equal(t, "MAP_KEY_VALUE", schema.SchemaElements[2].ConvertedType.String())

				require.Equal(t, "REQUIRED", schema.SchemaElements[3].RepetitionType.String())
				require.Equal(t, "BYTE_ARRAY", schema.SchemaElements[3].Type.String())
				require.Equal(t, "UTF8", schema.SchemaElements[3].ConvertedType.String())

				require.Equal(t, "OPTIONAL", schema.SchemaElements[4].RepetitionType.String())
				require.Equal(t, "INT32", schema.SchemaElements[4].Type.String())
				require.Nil(t, schema.SchemaElements[4].ConvertedType)

				require.Equal(t, "OPTIONAL", schema.SchemaElements[5].RepetitionType.String())
				require.Equal(t, int32(1), schema.SchemaElements[5].GetNumChildren())
				require.Nil(t, schema.SchemaElements[5].Type)
				require.Equal(t, "MAP", schema.SchemaElements[5].ConvertedType.String())

				require.Equal(t, "REPEATED", schema.SchemaElements[6].RepetitionType.String())
				require.Equal(t, int32(2), schema.SchemaElements[6].GetNumChildren())
				require.Nil(t, schema.SchemaElements[6].Type)
				require.Equal(t, "MAP_KEY_VALUE", schema.SchemaElements[6].ConvertedType.String())

				require.Equal(t, "REQUIRED", schema.SchemaElements[7].RepetitionType.String())
				require.Equal(t, "BYTE_ARRAY", schema.SchemaElements[7].Type.String())
				require.Equal(t, "UTF8", schema.SchemaElements[7].ConvertedType.String())

				require.Equal(t, "REQUIRED", schema.SchemaElements[8].RepetitionType.String())
				require.Equal(t, "INT32", schema.SchemaElements[8].Type.String())
				require.Nil(t, schema.SchemaElements[8].ConvertedType)
			},
		},
		{
			name: "list_missing_element_type",
			structDef: new(struct {
				ListField *[]string `parquet:"name=list, type=LIST, convertedtype=LIST"`
			}),
			expectedErrorText: "field [Element] with type []: not a valid Type string",
		},
		{
			name: "list_good",
			structDef: new(struct {
				ListField1 *[]string `parquet:"name=list1, type=LIST, convertedtype=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
				ListField2 []*string `parquet:"name=list2, type=LIST, convertedtype=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
			}),
			validateSchema: func(t *testing.T, schema *SchemaHandler) {
				require.Equal(t, 7, len(schema.SchemaElements))
				require.Equal(t, common.ParGoRootInName, schema.SchemaElements[0].Name)
				require.Equal(t, "ListField1", schema.SchemaElements[1].Name)
				require.Equal(t, "List", schema.SchemaElements[2].Name)
				require.Equal(t, "Element", schema.SchemaElements[3].Name)
				require.Equal(t, "ListField2", schema.SchemaElements[4].Name)
				require.Equal(t, "List", schema.SchemaElements[5].Name)
				require.Equal(t, "Element", schema.SchemaElements[6].Name)

				require.Equal(t, "OPTIONAL", schema.SchemaElements[1].RepetitionType.String())
				require.Equal(t, int32(1), schema.SchemaElements[1].GetNumChildren())
				require.Nil(t, schema.SchemaElements[1].Type)
				require.Equal(t, "LIST", schema.SchemaElements[1].ConvertedType.String())

				require.Equal(t, "REPEATED", schema.SchemaElements[2].RepetitionType.String())
				require.Equal(t, int32(1), schema.SchemaElements[2].GetNumChildren())
				require.Nil(t, schema.SchemaElements[2].Type)
				require.Nil(t, schema.SchemaElements[2].ConvertedType)

				require.Equal(t, "REQUIRED", schema.SchemaElements[3].RepetitionType.String())
				require.Equal(t, "BYTE_ARRAY", schema.SchemaElements[3].Type.String())
				require.Equal(t, "UTF8", schema.SchemaElements[3].ConvertedType.String())

				require.Equal(t, "REQUIRED", schema.SchemaElements[4].RepetitionType.String())
				require.Equal(t, int32(1), schema.SchemaElements[4].GetNumChildren())
				require.Nil(t, schema.SchemaElements[4].Type)
				require.Equal(t, "LIST", schema.SchemaElements[4].ConvertedType.String())

				require.Equal(t, "REPEATED", schema.SchemaElements[5].RepetitionType.String())
				require.Equal(t, int32(1), schema.SchemaElements[5].GetNumChildren())
				require.Nil(t, schema.SchemaElements[5].Type)
				require.Nil(t, schema.SchemaElements[5].ConvertedType)

				require.Equal(t, "OPTIONAL", schema.SchemaElements[6].RepetitionType.String())
				require.Equal(t, "BYTE_ARRAY", schema.SchemaElements[6].Type.String())
				require.Equal(t, "UTF8", schema.SchemaElements[6].ConvertedType.String())
			},
		},
		{
			name: "list_repeated",
			structDef: new(struct {
				ListField []int32 `parquet:"name=repeated, type=INT32, repetitiontype=REPEATED"`
			}),
			validateSchema: func(t *testing.T, schema *SchemaHandler) {
				require.Equal(t, 2, len(schema.SchemaElements))
				require.Equal(t, common.ParGoRootInName, schema.SchemaElements[0].Name)
				require.Equal(t, "ListField", schema.SchemaElements[1].Name)

				require.Equal(t, "REPEATED", schema.SchemaElements[1].RepetitionType.String())
				require.Equal(t, "INT32", schema.SchemaElements[1].Type.String())
				require.Nil(t, schema.SchemaElements[1].ConvertedType)
			},
		},
		{
			name: "variant_type",
			structDef: new(struct {
				VariantField any `parquet:"name=variant, type=VARIANT, logicaltype=VARIANT"`
			}),
			validateSchema: func(t *testing.T, schema *SchemaHandler) {
				// VARIANT should create a GROUP with 2 children: Metadata and Value
				require.Equal(t, 4, len(schema.SchemaElements))
				require.Equal(t, common.ParGoRootInName, schema.SchemaElements[0].Name)
				require.Equal(t, "VariantField", schema.SchemaElements[1].Name)
				require.Equal(t, "Metadata", schema.SchemaElements[2].Name)
				require.Equal(t, "Value", schema.SchemaElements[3].Name)

				// Verify VARIANT group structure
				require.Equal(t, "REQUIRED", schema.SchemaElements[1].RepetitionType.String())
				require.Equal(t, int32(2), schema.SchemaElements[1].GetNumChildren())
				require.Nil(t, schema.SchemaElements[1].Type) // GROUP has no type
				require.True(t, schema.SchemaElements[1].LogicalType.IsSetVARIANT())

				// Verify Metadata child
				require.Equal(t, "REQUIRED", schema.SchemaElements[2].RepetitionType.String())
				require.Equal(t, "BYTE_ARRAY", schema.SchemaElements[2].Type.String())

				// Verify Value child
				require.Equal(t, "REQUIRED", schema.SchemaElements[3].RepetitionType.String())
				require.Equal(t, "BYTE_ARRAY", schema.SchemaElements[3].Type.String())
			},
		},
		{
			name: "map_fields_comprehensive",
			structDef: new(struct {
				MapField1 map[string]*int32  `parquet:"name=map1, type=MAP, convertedtype=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
				MapField2 *map[*string]int32 `parquet:"name=map2, type=MAP, convertedtype=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
			}),
			validateSchema: func(t *testing.T, schema *SchemaHandler) {
				require.Equal(t, 9, len(schema.SchemaElements))
				require.Equal(t, common.ParGoRootInName, schema.SchemaElements[0].Name)
				require.Equal(t, "MapField1", schema.SchemaElements[1].Name)
				require.Equal(t, "Key_value", schema.SchemaElements[2].Name)
				require.Equal(t, "Key", schema.SchemaElements[3].Name)
				require.Equal(t, "Value", schema.SchemaElements[4].Name)
				require.Equal(t, "MapField2", schema.SchemaElements[5].Name)
				require.Equal(t, "Key_value", schema.SchemaElements[6].Name)
				require.Equal(t, "Key", schema.SchemaElements[7].Name)
				require.Equal(t, "Value", schema.SchemaElements[8].Name)

				// Verify MapField1 structure
				require.Equal(t, "REQUIRED", schema.SchemaElements[1].RepetitionType.String())
				require.Equal(t, int32(1), schema.SchemaElements[1].GetNumChildren())
				require.Nil(t, schema.SchemaElements[1].Type)
				require.Equal(t, "MAP", schema.SchemaElements[1].ConvertedType.String())

				// Verify MapField2 structure (pointer to map)
				require.Equal(t, "OPTIONAL", schema.SchemaElements[5].RepetitionType.String())
				require.Equal(t, int32(1), schema.SchemaElements[5].GetNumChildren())
				require.Nil(t, schema.SchemaElements[5].Type)
				require.Equal(t, "MAP", schema.SchemaElements[5].ConvertedType.String())
			},
		},
		{
			name: "variant_with_encoding_and_compression",
			structDef: new(struct {
				VariantField any `parquet:"name=variant, type=VARIANT, encoding=PLAIN, compression=GZIP"`
			}),
			validateSchema: func(t *testing.T, schema *SchemaHandler) {
				require.Equal(t, 4, len(schema.SchemaElements))

				// Verify Metadata child has encoding and compression
				require.Equal(t, "Metadata", schema.SchemaElements[2].Name)
				require.Equal(t, parquet.Encoding_PLAIN, schema.Infos[2].Encoding)
				require.NotNil(t, schema.Infos[2].CompressionCodec)
				require.Equal(t, parquet.CompressionCodec_GZIP, *schema.Infos[2].CompressionCodec)

				// Verify Value child has encoding and compression
				require.Equal(t, "Value", schema.SchemaElements[3].Name)
				require.Equal(t, parquet.Encoding_PLAIN, schema.Infos[3].Encoding)
				require.NotNil(t, schema.Infos[3].CompressionCodec)
				require.Equal(t, parquet.CompressionCodec_GZIP, *schema.Infos[3].CompressionCodec)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema, err := NewSchemaHandlerFromStruct(tt.structDef)

			if tt.expectedErrorText != "" {
				require.NotNil(t, err)
				require.Contains(t, err.Error(), tt.expectedErrorText)
				require.Nil(t, schema)
			} else {
				require.Nil(t, err)
				require.NotNil(t, schema)
				if tt.validateSchema != nil {
					tt.validateSchema(t, schema)
				}
			}
		})
	}
}

func TestNewSchemaHandlerFromStruct_VariantInfo(t *testing.T) {
	type VariantType struct {
		Metadata []byte `parquet:"name=metadata, type=BYTE_ARRAY, encoding=DELTA_LENGTH_BYTE_ARRAY, compression=ZSTD"`
		Value    []byte `parquet:"name=value, type=BYTE_ARRAY, encoding=DELTA_LENGTH_BYTE_ARRAY, compression=SNAPPY"`
	}

	type AllTypes struct {
		Variant VariantType `parquet:"name=Variant, type=VARIANT, logicaltype=VARIANT, logicaltype.specification_version=1"`
	}

	sh, err := NewSchemaHandlerFromStruct(new(AllTypes))
	require.NoError(t, err)

	// Parquet_go_root (0)
	//   Variant (1)
	//     metadata (2)
	//     value (3)

	require.Equal(t, int32(2), sh.SchemaElements[1].GetNumChildren())
	require.NotNil(t, sh.SchemaElements[1].LogicalType)
	require.NotNil(t, sh.SchemaElements[1].LogicalType.VARIANT)

	// Check metadata field (index 2)
	require.Equal(t, "Metadata", sh.SchemaElements[2].GetName())
	require.Equal(t, "metadata", sh.Infos[2].ExName)
	require.Equal(t, parquet.Encoding_DELTA_LENGTH_BYTE_ARRAY, sh.Infos[2].Encoding)
	require.NotNil(t, sh.Infos[2].CompressionCodec)
	require.Equal(t, parquet.CompressionCodec_ZSTD, *sh.Infos[2].CompressionCodec)

	// Check value field (index 3)
	require.Equal(t, "Value", sh.SchemaElements[3].GetName())
	require.Equal(t, "value", sh.Infos[3].ExName)
	require.Equal(t, parquet.Encoding_DELTA_LENGTH_BYTE_ARRAY, sh.Infos[3].Encoding)
	require.NotNil(t, sh.Infos[3].CompressionCodec)
	require.Equal(t, parquet.CompressionCodec_SNAPPY, *sh.Infos[3].CompressionCodec)
}

func TestNewSchemaHandlerFromStruct_VariantCompressionLevel(t *testing.T) {
	type AllTypes struct {
		Variant any `parquet:"name=variant, type=VARIANT, logicaltype=VARIANT, compression=ZSTD:3"`
	}

	sh, err := NewSchemaHandlerFromStruct(new(AllTypes))
	require.NoError(t, err)

	// Root (0), Variant group (1), Metadata (2), Value (3)
	require.Equal(t, 4, len(sh.SchemaElements))

	// Both children should inherit codec and level from the VARIANT field tag
	require.NotNil(t, sh.Infos[2].CompressionCodec)
	require.Equal(t, parquet.CompressionCodec_ZSTD, *sh.Infos[2].CompressionCodec)
	require.NotNil(t, sh.Infos[2].CompressionLevel)
	require.Equal(t, 3, *sh.Infos[2].CompressionLevel)

	require.NotNil(t, sh.Infos[3].CompressionCodec)
	require.Equal(t, parquet.CompressionCodec_ZSTD, *sh.Infos[3].CompressionCodec)
	require.NotNil(t, sh.Infos[3].CompressionLevel)
	require.Equal(t, 3, *sh.Infos[3].CompressionLevel)
}

// selfPointer is a pointer whose element is itself, which unwrapping never gets past.
type selfPointer *selfPointer

// TestNewSchemaHandlerFromStruct_SelfPointer pins that a self-referential pointer field is reported rather than unwrapped forever.
func TestNewSchemaHandlerFromStruct_SelfPointer(t *testing.T) {
	type row struct {
		V selfPointer `parquet:"name=v, type=INT32"`
	}
	done := make(chan error, 1)
	go func() {
		_, err := NewSchemaHandlerFromStruct(new(row))
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "field [V]: schema.selfPointer points to itself")
	case <-time.After(5 * time.Second):
		t.Fatal("schema construction did not return")
	}
}

type (
	recursivePointer struct {
		Value int32             `parquet:"name=value, type=INT32"`
		Next  *recursivePointer `parquet:"name=next"`
	}
	recursiveList struct {
		Children []recursiveList `parquet:"name=children, type=LIST"`
	}
	recursiveRepeated struct {
		Children []recursiveRepeated `parquet:"name=children, repetitiontype=REPEATED"`
	}
	recursiveMap struct {
		Children map[string]recursiveMap `parquet:"name=children, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8"`
	}
	recursiveOuter struct {
		Inner recursiveInner `parquet:"name=inner"`
	}
	recursiveInner struct {
		Outer *recursiveOuter `parquet:"name=outer"`
	}
	// untaggedRecursion refers back to itself only through a field the schema leaves out.
	untaggedRecursion struct {
		Value  int32 `parquet:"name=value, type=INT32"`
		Parent *untaggedRecursion
	}
	repeatedSibling struct {
		Value int32 `parquet:"name=value, type=INT32"`
	}
	// recursiveVariant reaches itself through a VARIANT field, whose struct fields are expanded too.
	recursiveVariant struct {
		Value int32             `parquet:"name=value, type=INT32"`
		Next  *recursiveVariant `parquet:"name=next, type=VARIANT"`
	}
	recursiveSlice       []recursiveSlice
	recursiveRepeatedSet []recursiveRepeatedSet
	recursiveNamedMap    map[string]recursiveNamedMap
	// untaggedNode has no tagged fields, so as a VARIANT it is written whole.
	untaggedNode struct {
		Next *untaggedNode
	}
	// The indirect types below reach themselves only through other types.
	indirectListA struct {
		Bs []indirectListB `parquet:"name=bs, type=LIST"`
	}
	indirectListB struct {
		M map[string]indirectListA `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8"`
	}
	indirectSliceA []indirectSliceB
	indirectSliceB []indirectSliceA
	indirectThreeA struct {
		B indirectThreeB `parquet:"name=b"`
	}
	indirectThreeB struct {
		C []indirectThreeC `parquet:"name=c, repetitiontype=REPEATED"`
	}
	indirectThreeC struct {
		A *indirectThreeA `parquet:"name=a"`
	}
	indirectVariantA struct {
		V *indirectVariantB `parquet:"name=v, type=VARIANT"`
	}
	indirectVariantB struct {
		Value int32             `parquet:"name=value, type=INT32"`
		Back  *indirectVariantA `parquet:"name=back"`
	}
	indirectWholeA struct {
		V indirectWholeB `parquet:"name=v, type=VARIANT"`
	}
	// indirectWholeB has no tagged fields, so as a VARIANT it is written whole.
	indirectWholeB struct {
		Back *indirectWholeA
	}
)

// TestNewSchemaHandlerFromStruct_RecursiveType pins that a struct type containing itself is reported instead of expanded forever.
func TestNewSchemaHandlerFromStruct_RecursiveType(t *testing.T) {
	for name, tc := range map[string]struct {
		obj     any
		wantErr string
	}{
		"pointer":         {new(recursivePointer), "recursive type schema.recursivePointer"},
		"list element":    {new(recursiveList), "recursive type schema.recursiveList"},
		"repeated":        {new(recursiveRepeated), "recursive type schema.recursiveRepeated"},
		"map value":       {new(recursiveMap), "recursive type schema.recursiveMap"},
		"through another": {new(recursiveOuter), "recursive type schema.recursiveOuter"},
		"variant struct":  {new(recursiveVariant), "recursive type schema.recursiveVariant"},
		"named slice": {new(struct {
			T recursiveSlice `parquet:"name=t, type=LIST"`
		}), "recursive type schema.recursiveSlice"},
		"named repeated slice": {new(struct {
			R recursiveRepeatedSet `parquet:"name=r, type=INT32, repetitiontype=REPEATED"`
		}), "recursive type schema.recursiveRepeatedSet"},
		"indirect through LIST and MAP": {new(indirectListA), "field [Value]: recursive type schema.indirectListA"},
		"indirect named slices": {new(struct {
			T indirectSliceA `parquet:"name=t, type=LIST"`
		}), "field [Element]: recursive type schema.indirectSliceA"},
		"indirect through three types":      {new(indirectThreeA), "field [A]: recursive type schema.indirectThreeA"},
		"indirect through a variant struct": {new(indirectVariantA), "field [Back]: recursive type schema.indirectVariantA"},
		"indirect through a whole variant":  {new(indirectWholeA), ""},
		"list of variants": {new(struct {
			T recursiveSlice `parquet:"name=t, type=LIST, valuetype=VARIANT"`
		}), ""},
		"map of variants": {new(struct {
			M recursiveNamedMap `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=VARIANT"`
		}), ""},
		"variant of an untagged struct": {new(struct {
			V untaggedNode `parquet:"name=v, type=VARIANT"`
		}), ""},
		"variant of a string": {new(struct {
			V string `parquet:"name=v, type=VARIANT"`
		}), ""},
		"untagged field": {new(untaggedRecursion), ""},
		"same type twice": {new(struct {
			A repeatedSibling  `parquet:"name=a"`
			B *repeatedSibling `parquet:"name=b"`
		}), ""},
	} {
		t.Run(name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				_, err := NewSchemaHandlerFromStruct(tc.obj)
				done <- err
			}()
			select {
			case err := <-done:
				if tc.wantErr == "" {
					require.NoError(t, err)
					return
				}
				require.ErrorContains(t, err, tc.wantErr)
			case <-time.After(5 * time.Second):
				t.Fatal("schema construction did not return")
			}
		})
	}
}

// itemsByValue compiles only while schema.Item stays comparable, as callers may use it as a map key.
var itemsByValue = map[Item]int{{GoType: reflect.TypeOf(0), Info: nil}: 1}

// TestItemShape pins the two-field shape of schema.Item that unkeyed literals rely on.
func TestItemShape(t *testing.T) {
	require.Equal(t, 2, reflect.TypeOf(Item{}).NumField())
	require.Len(t, itemsByValue, 1)
}

// TestNewSchemaHandlerFromStruct_PlatformSizedIntegers pins that int, uint and uintptr build a column wherever another integer kind would.
func TestNewSchemaHandlerFromStruct_PlatformSizedIntegers(t *testing.T) {
	type count int
	type inner struct {
		N int `parquet:"name=n, type=INT64"`
	}
	testCases := map[string]any{
		"int": new(struct {
			V int `parquet:"name=v, type=INT64"`
		}),
		"named int": new(struct {
			V count `parquet:"name=v, type=INT32"`
		}),
		"uint": new(struct {
			V uint `parquet:"name=v, type=INT64"`
		}),
		"uintptr": new(struct {
			V uintptr `parquet:"name=v, type=INT64"`
		}),
		"optional": new(struct {
			V *int `parquet:"name=v, type=INT64, repetitiontype=OPTIONAL"`
		}),
		"repeated": new(struct {
			V []int `parquet:"name=v, type=INT64, repetitiontype=REPEATED"`
		}),
		"repeated pointer": new(struct {
			V []*int `parquet:"name=v, type=INT32, repetitiontype=REPEATED"`
		}),
		"list element": new(struct {
			V []uint `parquet:"name=v, type=LIST, valuetype=INT64"`
		}),
		"map key": new(struct {
			V map[int]string `parquet:"name=v, type=MAP, keytype=INT64, valuetype=BYTE_ARRAY"`
		}),
		"map value": new(struct {
			V map[string]int `parquet:"name=v, type=MAP, keytype=BYTE_ARRAY, valuetype=INT64"`
		}),
		"nested": new(struct {
			V inner `parquet:"name=v"`
		}),
	}
	for name, obj := range testCases {
		t.Run(name, func(t *testing.T) {
			sh, err := NewSchemaHandlerFromStruct(obj)
			require.NoError(t, err)
			require.NotEmpty(t, sh.ValueColumns)
		})
	}
}

func TestNewSchemaHandlerFromStruct_ByteArraySlice(t *testing.T) {
	type MyStruct struct {
		Data []byte `parquet:"name=data, type=BYTE_ARRAY"`
	}

	sh, err := NewSchemaHandlerFromStruct(new(MyStruct))
	require.NoError(t, err)

	// Root (0)
	//   Data (1)
	require.Equal(t, 2, len(sh.SchemaElements))
	require.Equal(t, int32(0), sh.SchemaElements[1].GetNumChildren())
	require.Equal(t, parquet.Type_BYTE_ARRAY, *sh.SchemaElements[1].Type)
}

func TestNewSchemaHandlerFromStruct_Int96ByteSlice(t *testing.T) {
	tests := []struct {
		name string
		obj  any
		path []string
		rt   parquet.FieldRepetitionType
	}{
		{"required", new(struct {
			V []byte `parquet:"name=v, type=INT96"`
		}), []string{"V"}, parquet.FieldRepetitionType_REQUIRED},
		{"optional", new(struct {
			V *[]byte `parquet:"name=v, type=INT96, repetitiontype=OPTIONAL"`
		}), []string{"V"}, parquet.FieldRepetitionType_OPTIONAL},
		{"repeated", new(struct {
			V [][]byte `parquet:"name=v, type=INT96, repetitiontype=REPEATED"`
		}), []string{"V"}, parquet.FieldRepetitionType_REPEATED},
		{"list element", new(struct {
			V [][]byte `parquet:"name=v, type=LIST, valuetype=INT96"`
		}), []string{"V", "List", "Element"}, parquet.FieldRepetitionType_REQUIRED},
		{"map value", new(struct {
			V map[string][]byte `parquet:"name=v, type=MAP, keytype=BYTE_ARRAY, valuetype=INT96"`
		}), []string{"V", "Key_value", "Value"}, parquet.FieldRepetitionType_REQUIRED},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sh, err := NewSchemaHandlerFromStruct(tt.obj)
			require.NoError(t, err)

			path := common.PathToStr(append([]string{"Parquet_go_root"}, tt.path...))
			idx, ok := sh.MapIndex[path]
			require.True(t, ok, "missing %s", path)
			elem := sh.SchemaElements[idx]
			require.Equal(t, parquet.Type_INT96, elem.GetType())
			require.Equal(t, int32(0), elem.GetNumChildren())
			require.Equal(t, tt.rt, elem.GetRepetitionType())
		})
	}
}

func TestNewSchemaHandlerFromSchemaListListWrapperNames(t *testing.T) {
	required := parquet.FieldRepetitionType_REQUIRED
	repeated := parquet.FieldRepetitionType_REPEATED
	int32Type := parquet.Type_INT32
	listType := parquet.ConvertedType_LIST
	one, two := int32(1), int32(2)
	listSchema := func(wrapper string, wrapperChildren int32, leaves ...string) []*parquet.SchemaElement {
		elements := []*parquet.SchemaElement{
			{Name: "root", NumChildren: &one},
			{Name: "v", RepetitionType: &required, ConvertedType: &listType, NumChildren: &one},
			{Name: wrapper, RepetitionType: &repeated, NumChildren: &wrapperChildren},
		}
		if wrapperChildren == 0 {
			elements[2] = &parquet.SchemaElement{Name: wrapper, RepetitionType: &repeated, Type: &int32Type}
		}
		for _, leaf := range leaves {
			elements = append(elements, &parquet.SchemaElement{Name: leaf, RepetitionType: &required, Type: &int32Type})
		}
		return elements
	}

	tests := []struct {
		name        string
		schema      []*parquet.SchemaElement
		wantType    reflect.Type
		wantWrapper bool
		inPath      []string
		exPath      []string
	}{
		{
			name:        "alternate_names",
			schema:      listSchema("bag", 1, "array_element"),
			wantWrapper: true,
			wantType:    reflect.TypeFor[[]int32](),
			inPath:      []string{"Root", "V", "List", "Element"},
			exPath:      []string{"root", "v", "bag", "array_element"},
		},
		{
			name:        "canonical_names",
			schema:      listSchema("list", 1, "element"),
			wantWrapper: true,
			wantType:    reflect.TypeFor[[]int32](),
			inPath:      []string{"Root", "V", "List", "Element"},
			exPath:      []string{"root", "v", "list", "element"},
		},
		{
			name: "logical_type_only",
			schema: func() []*parquet.SchemaElement {
				elements := listSchema("bag", 1, "array_element")
				elements[1].ConvertedType = nil
				elements[1].LogicalType = &parquet.LogicalType{LIST: parquet.NewListType()}
				return elements
			}(),
			wantWrapper: true,
			wantType:    reflect.TypeFor[[]int32](),
			inPath:      []string{"Root", "V", "List", "Element"},
			exPath:      []string{"root", "v", "bag", "array_element"},
		},
		{
			// The spec treats a one-field repeated group named "array" as the element itself.
			name:   "legacy_array",
			schema: listSchema("array", 1, "x"),
			inPath: []string{"Root", "V", "Array", "X"},
			exPath: []string{"root", "v", "array", "x"},
		},
		{
			name:   "legacy_tuple",
			schema: listSchema("v_tuple", 1, "x"),
			inPath: []string{"Root", "V", "V_tuple", "X"},
			exPath: []string{"root", "v", "v_tuple", "x"},
		},
		{
			name:   "two_level",
			schema: listSchema("bag", 0),
			inPath: []string{"Root", "V", "Bag"},
			exPath: []string{"root", "v", "bag"},
		},
		{
			// A repeated group whose only child is repeated is the element itself.
			name: "repeated_child",
			schema: func() []*parquet.SchemaElement {
				elements := listSchema("bag", 1, "x")
				elements[3].RepetitionType = &repeated
				return elements
			}(),
			inPath: []string{"Root", "V", "Bag", "X"},
			exPath: []string{"root", "v", "bag", "x"},
		},
		{
			name:   "multi_field_element",
			schema: listSchema("bag", two, "a", "b"),
			inPath: []string{"Root", "V", "Bag", "A"},
			exPath: []string{"root", "v", "bag", "a"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sh := NewSchemaHandlerFromSchemaList(tt.schema)
			inPath := common.PathToStr(tt.inPath)
			require.Contains(t, sh.MapIndex, inPath)
			require.Equal(t, inPath, sh.ExPathToInPath[common.PathToStr(tt.exPath)])
			require.Equal(t, tt.wantWrapper, sh.IsListWrapper(2))
			if tt.wantType != nil {
				got, err := sh.GetType(common.PathToStr([]string{"Root", "V"}))
				require.NoError(t, err)
				require.Equal(t, tt.wantType, got)
			}
		})
	}
}

func TestIsListWrapper(t *testing.T) {
	sh := NewSchemaHandlerFromSchemaList([]*parquet.SchemaElement{{Name: "root"}})
	for _, idx := range []int32{-1, 0, 1} {
		require.False(t, sh.IsListWrapper(idx))
	}

	// An element missing from IndexMap has no parent to check.
	unindexed := &SchemaHandler{SchemaElements: []*parquet.SchemaElement{{}, {}}}
	require.False(t, unindexed.IsListWrapper(1))

	// A hand-built handler has no cached children map to read.
	one := int32(1)
	listType := parquet.ConvertedType_LIST
	repeated := parquet.FieldRepetitionType_REPEATED
	paths := []string{"R", common.PathToStr([]string{"R", "V"}), common.PathToStr([]string{"R", "V", "L"}), common.PathToStr([]string{"R", "V", "L", "E"})}
	manual := &SchemaHandler{
		SchemaElements: []*parquet.SchemaElement{
			{NumChildren: &one},
			{ConvertedType: &listType, NumChildren: &one},
			{RepetitionType: &repeated, NumChildren: &one},
			{},
		},
		MapIndex: map[string]int32{paths[0]: 0, paths[1]: 1, paths[2]: 2, paths[3]: 3},
		IndexMap: map[int32]string{0: paths[0], 1: paths[1], 2: paths[2], 3: paths[3]},
	}
	require.True(t, manual.IsListWrapper(2))
	require.False(t, manual.IsListWrapper(3))
}

func TestNewSchemaHandlerFromSchemaListWithError(t *testing.T) {
	root := func(n int32) *parquet.SchemaElement {
		return &parquet.SchemaElement{Name: "root", NumChildren: common.ToPtr(n)}
	}
	leaf := func(name string) *parquet.SchemaElement {
		return &parquet.SchemaElement{Name: name, Type: common.ToPtr(parquet.Type_INT32)}
	}
	tests := []struct {
		name     string
		elements []*parquet.SchemaElement
		errMsg   string
	}{
		{name: "nil", errMsg: "empty schema"},
		{name: "empty", elements: []*parquet.SchemaElement{}, errMsg: "empty schema"},
		{name: "nil-root", elements: []*parquet.SchemaElement{nil}, errMsg: "element 0 is nil"},
		{name: "nil-child", elements: []*parquet.SchemaElement{root(1), nil}, errMsg: "element 1 is nil"},
		{name: "negative-root", elements: []*parquet.SchemaElement{root(-1)}, errMsg: "negative num_children"},
		{name: "negative-child", elements: []*parquet.SchemaElement{root(1), {Name: "group", NumChildren: common.ToPtr(int32(-1))}}, errMsg: "negative num_children"},
		{name: "typed-root", elements: []*parquet.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1)), Type: common.ToPtr(parquet.Type_INT32)}, leaf("a")}},
		{name: "typed-group", elements: []*parquet.SchemaElement{root(1), {Name: "group", NumChildren: common.ToPtr(int32(1)), Type: common.ToPtr(parquet.Type_BOOLEAN)}, leaf("a")}},
		{name: "explicit-zero-leaf", elements: []*parquet.SchemaElement{root(1), {Name: "a", NumChildren: common.ToPtr(int32(0)), Type: common.ToPtr(parquet.Type_INT32)}}},
		{name: "missing-root-children", elements: []*parquet.SchemaElement{root(2), leaf("a")}, errMsg: "1 unfulfilled child"},
		{name: "missing-nested-children", elements: []*parquet.SchemaElement{root(1), {Name: "group", NumChildren: common.ToPtr(int32(2))}, leaf("a")}, errMsg: "1 unfulfilled child"},
		{name: "trailing-leaf", elements: []*parquet.SchemaElement{root(1), leaf("a"), leaf("extra")}, errMsg: `element 2 ("extra") is outside the root subtree`},
		{name: "trailing-group", elements: []*parquet.SchemaElement{root(0), {Name: "extra", NumChildren: common.ToPtr(int32(0))}}, errMsg: "outside the root subtree"},
		{name: "large-count", elements: []*parquet.SchemaElement{root(2147483647), {Name: "group", NumChildren: common.ToPtr(int32(2147483647))}}, errMsg: "4294967293 unfulfilled child"},
		{name: "empty-root", elements: []*parquet.SchemaElement{root(0)}},
		{name: "implicit-empty-root", elements: []*parquet.SchemaElement{{Name: "root"}}},
		{name: "flat", elements: []*parquet.SchemaElement{root(2), leaf("a"), leaf("b")}},
		{name: "nested", elements: []*parquet.SchemaElement{root(2), {Name: "group", NumChildren: common.ToPtr(int32(1))}, leaf("a"), leaf("b")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sh, err := NewSchemaHandlerFromSchemaListWithError(tt.elements)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, "malformed schema")
				require.ErrorContains(t, err, tt.errMsg)
				require.Nil(t, sh)
				return
			}
			require.NoError(t, err)
			require.Equal(t, NewSchemaHandlerFromSchemaList(tt.elements), sh)
		})
	}
}

func TestNewSchemaHandlerFromSchemaListTrailingElementsCompatibility(t *testing.T) {
	elements := []*parquet.SchemaElement{
		{Name: "root", NumChildren: common.ToPtr(int32(0))},
		{Name: "extra", Type: common.ToPtr(parquet.Type_INT32)},
	}
	sh := NewSchemaHandlerFromSchemaList(elements)
	require.Equal(t, []string{"Extra"}, sh.ValueColumns)
	require.Equal(t, int32(1), sh.MapIndex["Extra"])
}

func TestInferredSiblingNames(t *testing.T) {
	for _, tc := range []struct {
		name    string
		columns []string
		want    []string
	}{
		{"case", []string{"foo", "Foo"}, []string{"Foo_1", "Foo"}},
		{"reversed", []string{"Foo", "foo"}, []string{"Foo", "Foo_1"}},
		{"reserved suffix", []string{"foo", "Foo", "foo_1"}, []string{"Foo_2", "Foo", "Foo_1"}},
		{"encoded punctuation", []string{"a-b", "a45b"}, []string{"A45b", "A45b_1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			elements := []*parquet.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(len(tc.columns)))}}
			for _, name := range tc.columns {
				elements = append(elements, &parquet.SchemaElement{Name: name, Type: common.ToPtr(parquet.Type_INT32)})
			}
			sh, err := NewSchemaHandlerFromSchemaListWithError(elements)
			require.NoError(t, err)
			for i, want := range tc.want {
				require.Equal(t, want, sh.GetInName(i+1))
				require.Equal(t, tc.columns[i], sh.GetExName(i+1))
			}
		})
	}
}

func TestInferredNestedSiblingPaths(t *testing.T) {
	two := common.ToPtr(int32(2))
	leaf := common.ToPtr(parquet.Type_INT32)
	sh, err := NewSchemaHandlerFromSchemaListWithError([]*parquet.SchemaElement{
		{Name: "root", NumChildren: two},
		{Name: "g", NumChildren: two},
		{Name: "foo", Type: leaf},
		{Name: "Foo", Type: leaf},
		{Name: "G", NumChildren: two},
		{Name: "foo", Type: leaf},
		{Name: "Foo", Type: leaf},
	})
	require.NoError(t, err)
	for _, tc := range []struct{ group, field, inGroup, inField string }{
		{"g", "foo", "G_1", "Foo_1"},
		{"g", "Foo", "G_1", "Foo"},
		{"G", "foo", "G", "Foo_1"},
		{"G", "Foo", "G", "Foo"},
	} {
		ex := common.PathToStr([]string{"root", tc.group, tc.field})
		in := common.PathToStr([]string{"Root", tc.inGroup, tc.inField})
		require.Equal(t, in, sh.ExPathToInPath[ex])
		require.Equal(t, ex, sh.InPathToExPath[in])
		require.Contains(t, sh.ValueColumns, in)
	}
}
