package marshal

import (
	"errors"
	"fmt"
	"reflect"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/types"
)

// Convert the objects to table map. srcInterface is a slice of objects
func marshalPrimitiveValue(node *Node, res map[string]*layout.Table, schemaHandler *schema.SchemaHandler) error {
	table := res[node.PathMap.Path]
	schemaIndex := schemaHandler.MapIndex[node.PathMap.Path]
	se := schemaHandler.SchemaElements[schemaIndex]
	var v any
	if node.Val.IsValid() {
		v = node.Val.Interface()
	}
	val, err := types.InterfaceToParquetTypeWithLogical(v, se.Type, se.ConvertedType, se.LogicalType)
	if err != nil {
		return fmt.Errorf("convert value for %s: %w", columnpath.FromInternal(schemaHandler.InPathToExPath, node.PathMap.Path), err)
	}
	table.Values = append(table.Values, val)
	table.DefinitionLevels = append(table.DefinitionLevels, node.DL)
	table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
	return nil
}

func appendNilToChildren(node *Node, res map[string]*layout.Table, schemaHandler *schema.SchemaHandler) {
	path := node.PathMap.Path
	if isGroup(schemaHandler, schemaHandler.MapIndex[path]) {
		for key, table := range res {
			if common.IsChildPath(path, key) {
				table.Values = append(table.Values, nil)
				table.DefinitionLevels = append(table.DefinitionLevels, node.DL)
				table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
			}
		}
	} else {
		table := res[path]
		table.Values = append(table.Values, nil)
		table.DefinitionLevels = append(table.DefinitionLevels, node.DL)
		table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
	}
}

func selectMarshaler(node *Node, schemaHandler *schema.SchemaHandler) Marshaler {
	tk := reflect.Interface
	if node.Val.IsValid() {
		tk = node.Val.Type().Kind()
	}

	switch tk {
	case reflect.Pointer:
		return &ParquetPtr{}
	case reflect.Struct:
		return &ParquetStruct{}
	case reflect.Slice:
		return &ParquetSlice{schemaHandler: schemaHandler}
	case reflect.Map:
		schemaIndex := schemaHandler.MapIndex[node.PathMap.Path]
		sele := schemaHandler.SchemaElements[schemaIndex]
		if !sele.IsSetConvertedType() {
			return &ParquetMapStruct{schemaHandler: schemaHandler}
		}
		return &ParquetMap{schemaHandler: schemaHandler}
	default:
		return nil
	}
}

func isByteSlice(node *Node) bool {
	return node.Val.IsValid() && node.Val.Type().Kind() == reflect.Slice && node.Val.Type().Elem().Kind() == reflect.Uint8
}

func unknownColumnError(sh *schema.SchemaHandler, path string) error {
	return fmt.Errorf("UNKNOWN column %s must have nil value, got non-nil", columnpath.FromInternal(sh.InPathToExPath, path))
}

// HandleUnknown enforces that UNKNOWN logical type columns always receive nil values.
func HandleUnknown(node *Node, se *parquet.SchemaElement, res map[string]*layout.Table, stack []*Node) ([]*Node, bool, error) {
	if se.LogicalType == nil || se.LogicalType.UNKNOWN == nil {
		return stack, false, nil
	}
	isNil := !node.Val.IsValid()
	if !isNil {
		switch node.Val.Kind() {
		case reflect.Pointer, reflect.Interface:
			isNil = node.Val.IsNil()
		}
	}
	if !isNil {
		return nil, false, errors.New("UNKNOWN column must have nil value, got non-nil")
	}
	table := res[node.PathMap.Path]
	table.Values = append(table.Values, nil)
	table.DefinitionLevels = append(table.DefinitionLevels, node.DL)
	table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
	return stack, true, nil
}

func HandleVariant(
	node *Node,
	schema *parquet.SchemaElement,
	res map[string]*layout.Table,
	schemaHandler *schema.SchemaHandler,
	nodeBuf *NodeBufType,
	stack []*Node,
) ([]*Node, bool, error) {
	if schema.LogicalType == nil || schema.LogicalType.VARIANT == nil {
		return stack, false, nil
	}

	childDL, err := schemaHandler.MaxDefinitionLevel(common.StrToPath(node.PathMap.Path))
	if err != nil {
		return nil, true, fmt.Errorf("max definition level for variant %s: %w", columnpath.FromInternal(schemaHandler.InPathToExPath, node.PathMap.Path), err)
	}
	if schema.GetRepetitionType() == parquet.FieldRepetitionType_REPEATED && node.DL < childDL && node.Val.Kind() == reflect.Slice {
		if node.Val.Len() == 0 {
			appendNilToChildTables(node.PathMap.Path, node, res)
			return stack, true, nil
		}
		children, err := (&ParquetSlice{schemaHandler: schemaHandler}).Marshal(node, nodeBuf, stack)
		return children, true, err
	}
	value := node.Val
	if node.DL < childDL && nilVariantField(value) {
		appendNilToChildTables(node.PathMap.Path, node, res)
		return stack, true, nil
	}
	var input any
	if value.IsValid() {
		input = value.Interface()
		if ptr, ok := input.(*any); ok && ptr != nil {
			input = *ptr
		}
	}
	v, err := types.AnyToVariant(input)
	if err != nil {
		return nil, true, fmt.Errorf("convert to variant: %w", err)
	}

	// Validate that PathMap has the expected VARIANT children
	valuePathMap := node.PathMap.Children["Value"]
	metadataPathMap := node.PathMap.Children["Metadata"]
	if valuePathMap == nil || metadataPathMap == nil {
		return nil, true, fmt.Errorf("VARIANT schema missing required children (Value and/or Metadata) in PathMap")
	}

	// Both children already hold the encoded bytes. Routing them back through the value
	// conversion would read them as a BYTE_ARRAY column's text, which is base64.
	appendChild := func(path string, value []byte) error {
		table := res[path]
		if table == nil {
			return fmt.Errorf("VARIANT child %s has no table", columnpath.FromInternal(schemaHandler.InPathToExPath, path))
		}
		table.Values = append(table.Values, string(value))
		table.DefinitionLevels = append(table.DefinitionLevels, childDL)
		table.RepetitionLevels = append(table.RepetitionLevels, node.RL)
		return nil
	}
	if err := appendChild(metadataPathMap.Path, v.Metadata); err != nil {
		return nil, true, err
	}
	if err := appendChild(valuePathMap.Path, v.Value); err != nil {
		return nil, true, err
	}

	return stack, true, nil
}

// nilVariantField reports whether the Go field omits an optional VARIANT.
func nilVariantField(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Interface, reflect.Pointer, reflect.Map, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}
