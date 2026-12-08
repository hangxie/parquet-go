package writer

import (
	"reflect"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/cycle"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
)

// rowSize estimates the bytes a row adds to the buffer, counting only what marshal.Marshal writes.
func (pw *ParquetWriter) rowSize(val reflect.Value) int64 {
	if !pw.copyBySchema || pw.SchemaHandler == nil || pw.SchemaHandler.PathMap == nil {
		return common.SizeOf(val)
	}
	return schemaSize(pw.SchemaHandler, val, pw.SchemaHandler.PathMap)
}

// schemaSize follows the schema as marshal.Marshal does, so a field it never writes is never walked.
func schemaSize(sh *schema.SchemaHandler, v reflect.Value, pm *schema.PathMapType) int64 {
	var se *parquet.SchemaElement
	if idx, ok := sh.MapIndex[pm.Path]; ok && int(idx) < len(sh.SchemaElements) {
		se = sh.SchemaElements[idx]
	}
	// Leaves and VARIANT columns are written whole; the root is a group even without columns.
	leaf := len(pm.Children) == 0 && pm != sh.PathMap
	if se == nil || leaf || (se.LogicalType != nil && se.LogicalType.VARIANT != nil) {
		return valueSize(new(cycle.Guard), v)
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return 0
		}
		return schemaSize(sh, v.Elem(), pm)
	case reflect.Struct:
		var size int64
		for i := range v.NumField() {
			if f := v.Type().Field(i); f.IsExported() {
				if child, ok := pm.Children[f.Name]; ok {
					size += schemaSize(sh, v.Field(i), child)
				}
			}
		}
		return size
	case reflect.Slice:
		return schemaSliceSize(sh, v, pm, se)
	case reflect.Map:
		return schemaMapSize(sh, v, pm, se)
	}
	return valueSize(new(cycle.Guard), v)
}

func schemaSliceSize(sh *schema.SchemaHandler, v reflect.Value, pm *schema.PathMapType, se *parquet.SchemaElement) int64 {
	if v.Type().Elem().Kind() == reflect.Uint8 {
		return int64(v.Len())
	}
	// As in marshal.ParquetSlice: a LIST holds its values under List.Element, a REPEATED field at its own path.
	elemPM := pm
	if se.GetRepetitionType() != parquet.FieldRepetitionType_REPEATED {
		list, ok := pm.Children["List"]
		if !ok || list.Children["Element"] == nil {
			return 0
		}
		elemPM = list.Children["Element"]
	}
	var size int64
	for i := range v.Len() {
		size += schemaSize(sh, v.Index(i), elemPM)
	}
	return size
}

func schemaMapSize(sh *schema.SchemaHandler, v reflect.Value, pm *schema.PathMapType, se *parquet.SchemaElement) int64 {
	var size int64
	iter := v.MapRange()
	if !se.IsSetConvertedType() {
		// A map standing in for a struct writes the values of the keys the schema has, as marshal.ParquetMapStruct does.
		for iter.Next() {
			if child, ok := pm.Children[iter.Key().String()]; ok {
				size += schemaSize(sh, iter.Value(), child)
			}
		}
		return size
	}
	kv, ok := pm.Children["Key_value"]
	if !ok || kv.Children["Key"] == nil || kv.Children["Value"] == nil {
		return valueSize(new(cycle.Guard), v)
	}
	for iter.Next() {
		size += schemaSize(sh, iter.Key(), kv.Children["Key"]) + schemaSize(sh, iter.Value(), kv.Children["Value"])
	}
	return size
}

// valueSize sizes a value written whole as common.SizeOf does, also looking inside interfaces, and stops at a cycle.
func valueSize(g *cycle.Guard, v reflect.Value) int64 {
	switch v.Kind() {
	case reflect.Invalid:
		return 0
	case reflect.Interface:
		if v.IsNil() {
			return 0
		}
		return valueSize(g, v.Elem())
	case reflect.Pointer, reflect.Map, reflect.Slice:
		if v.IsNil() {
			return 0
		}
		if v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8 {
			return int64(v.Len())
		}
		// A cycle is reported when the value is copied or marshaled; an estimate only stops counting.
		if g.Enter(v) != nil {
			return 0
		}
		defer g.Leave(v)
		return referenceSize(g, v)
	case reflect.Array:
		var size int64
		for i := range v.Len() {
			size += valueSize(g, v.Index(i))
		}
		return size
	case reflect.Struct:
		var size int64
		for i := range v.NumField() {
			size += valueSize(g, v.Field(i))
		}
		return size
	case reflect.Bool:
		return 1
	case reflect.Int64, reflect.Float64:
		return 8
	case reflect.String:
		return int64(v.Len())
	}
	return 4
}

func referenceSize(g *cycle.Guard, v reflect.Value) int64 {
	var size int64
	switch v.Kind() {
	case reflect.Pointer:
		return valueSize(g, v.Elem())
	case reflect.Slice:
		for i := range v.Len() {
			size += valueSize(g, v.Index(i))
		}
	case reflect.Map:
		iter := v.MapRange()
		for iter.Next() {
			size += valueSize(g, iter.Key()) + valueSize(g, iter.Value())
		}
	}
	return size
}
