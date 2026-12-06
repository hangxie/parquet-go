package types

import (
	"fmt"
	"reflect"

	"github.com/hangxie/parquet-go/v3/parquet"
)

func convertToBool(src any) (any, error) {
	rv := reflect.ValueOf(src)
	if !rv.IsValid() || rv.Kind() != reflect.Bool {
		return nil, fmt.Errorf("convert %T to bool", src)
	}
	return rv.Bool(), nil
}

func convertToFloat32(src any) (any, error) {
	rv := reflect.ValueOf(src)
	if !rv.IsValid() || (rv.Kind() != reflect.Float32 && rv.Kind() != reflect.Float64) {
		return nil, fmt.Errorf("convert %T to float32", src)
	}
	return float32(rv.Float()), nil
}

func convertToFloat64(src any) (any, error) {
	rv := reflect.ValueOf(src)
	if !rv.IsValid() || (rv.Kind() != reflect.Float32 && rv.Kind() != reflect.Float64) {
		return nil, fmt.Errorf("convert %T to float64", src)
	}
	return rv.Float(), nil
}

func convertToString(src any) (any, error) {
	if b, ok := src.([]byte); ok {
		return string(b), nil
	}
	// A type defined from string or []byte holds the same bytes as the one it is defined from.
	rv := reflect.ValueOf(src)
	switch {
	case !rv.IsValid():
	case rv.Kind() == reflect.String:
		return rv.String(), nil
	case rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8:
		return string(rv.Bytes()), nil
	}
	return nil, fmt.Errorf("convert %T to string", src)
}

// InterfaceToParquetType converts a Go value to its column's physical type, taking an unsigned integer as the bit pattern it fits.
func InterfaceToParquetType(src any, pT *parquet.Type) (any, error) {
	return interfaceToParquetType(src, pT, nil, nil, false)
}

// InterfaceToParquetTypeWithLogical is InterfaceToParquetType checking an integer against the range its annotated column holds.
func InterfaceToParquetTypeWithLogical(src any, pT *parquet.Type, cT *parquet.ConvertedType, lT *parquet.LogicalType) (any, error) {
	return interfaceToParquetType(src, pT, cT, lT, true)
}

// interfaceToParquetType converts a Go value, checking an integer against the annotation when annotated says there is one to check.
func interfaceToParquetType(src any, pT *parquet.Type, cT *parquet.ConvertedType, lT *parquet.LogicalType, annotated bool) (any, error) {
	if src == nil || pT == nil {
		return src, nil
	}

	switch *pT {
	case parquet.Type_BOOLEAN:
		return convertToBool(src)
	case parquet.Type_INT32, parquet.Type_INT64:
		return physicalInteger(src, *pT, cT, lT, annotated)
	case parquet.Type_FLOAT:
		return convertToFloat32(src)
	case parquet.Type_DOUBLE:
		return convertToFloat64(src)
	case parquet.Type_INT96, parquet.Type_BYTE_ARRAY, parquet.Type_FIXED_LEN_BYTE_ARRAY:
		return convertToString(src)
	default:
		return src, nil
	}
}
