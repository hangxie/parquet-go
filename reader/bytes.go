package reader

import (
	"reflect"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
)

func (pr *ParquetReader) inferredType(path string) (reflect.Type, error) {
	t, err := pr.SchemaHandler.GetType(path)
	if err == nil && pr.byteSlices {
		t = byteSliceType(t)
	}
	return t, err
}

// In inferred Go types every string represents a byte-backed physical value.
func byteSliceType(t reflect.Type) reflect.Type {
	switch t.Kind() {
	case reflect.String:
		return reflect.TypeFor[[]byte]()
	case reflect.Pointer:
		return reflect.PointerTo(byteSliceType(t.Elem()))
	case reflect.Slice:
		return reflect.SliceOf(byteSliceType(t.Elem()))
	case reflect.Map:
		return reflect.MapOf(t.Key(), byteSliceType(t.Elem()))
	case reflect.Struct:
		fields := make([]reflect.StructField, t.NumField())
		for i := range fields {
			fields[i] = t.Field(i)
			fields[i].Type = byteSliceType(fields[i].Type)
		}
		return reflect.StructOf(fields)
	default:
		return t
	}
}

func (pr *ParquetReader) inspectionValue(v any) any {
	if s, ok := v.(string); ok && pr.byteSlices {
		return []byte(s)
	}
	return v
}

func (pr *ParquetReader) inspectionValues(values []any) []any {
	if pr.byteSlices {
		for i, v := range values {
			values[i] = pr.inspectionValue(v)
		}
	}
	return values
}

// DecodeStatisticsMinMax decodes bounds using the reader's byte-slice option.
func (pr *ParquetReader) DecodeStatisticsMinMax(se *parquet.SchemaElement, stats *parquet.Statistics) (min, max any, err error) {
	min, max, err = schema.DecodeStatisticsMinMax(se, stats)
	return pr.inspectionValue(min), pr.inspectionValue(max), err
}
