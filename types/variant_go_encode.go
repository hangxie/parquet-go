package types

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"

	"github.com/hangxie/parquet-go/v3/internal/cycle"
)

// EncodeGoValueAsVariant encodes a Go value as variant value bytes.
// This is used for converting typed_value columns back to variant format
// during shredded variant reconstruction.
//
// Supported types:
//   - nil: variant null
//   - bool: variant true/false
//   - int, int8, int16, int32, int64: variant integers
//   - float32: variant float
//   - float64: variant double
//   - string: variant string (short or long based on length)
//   - []byte: variant binary
//   - []any: variant array (recursively encodes elements)
//   - json.Number: variant integer or double
func EncodeGoValueAsVariant(v any) ([]byte, error) {
	return encodeGoValue(new(cycle.Guard), v)
}

func encodeGoValue(g *cycle.Guard, v any) ([]byte, error) {
	if v == nil {
		return EncodeVariantNull(), nil
	}

	switch val := v.(type) {
	case bool:
		return EncodeVariantBool(val), nil
	case int8:
		return EncodeVariantInt8(val), nil
	case int16:
		return EncodeVariantInt16(val), nil
	case int32:
		return EncodeVariantInt32(val), nil
	case int64:
		return EncodeVariantInt64(val), nil
	case int:
		// Convert to int64 for encoding
		return EncodeVariantInt64(int64(val)), nil
	case float32:
		return EncodeVariantFloat(val), nil
	case float64:
		return EncodeVariantDouble(val), nil
	case string:
		return EncodeVariantString(val), nil
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return EncodeVariantInt64(i), nil
		}
		if f, err := val.Float64(); err == nil {
			return EncodeVariantDouble(f), nil
		}
		return nil, fmt.Errorf("invalid json.Number: %s", val)
	case []byte:
		// Encode as binary
		buf := make([]byte, 5+len(val))
		buf[0] = 0x3C // basic_type=0, primitive_type=15 (binary)
		binary.LittleEndian.PutUint32(buf[1:], uint32(len(val)))
		copy(buf[5:], val)
		return buf, nil
	case []any:
		if err := g.Enter(reflect.ValueOf(val)); err != nil {
			return nil, err
		}
		defer g.Leave(reflect.ValueOf(val))
		encodedElements := make([][]byte, len(val))
		for i, elem := range val {
			encoded, err := encodeGoValue(g, elem)
			if err != nil {
				return nil, wrapUnlessCycle(err, "encode array element %d", i)
			}
			encodedElements[i] = encoded
		}
		return EncodeVariantArray(encodedElements), nil
	default:
		return nil, fmt.Errorf("unsupported type for variant encoding: %T", v)
	}
}

func buildFieldNameToID(metadata []byte, context string) (map[string]int, error) {
	meta, err := decodeVariantMetadata(metadata)
	if err != nil {
		return nil, fmt.Errorf("decode metadata for %s encoding: %w", context, err)
	}
	fieldNameToID := make(map[string]int)
	for i, name := range meta.dictionary {
		fieldNameToID[name] = i
	}
	return fieldNameToID, nil
}

func encodeStructAsVariant(g *cycle.Guard, val reflect.Value, metadata []byte) ([]byte, error) {
	fieldNameToID, err := buildFieldNameToID(metadata, "struct")
	if err != nil {
		return nil, fmt.Errorf("build struct field map: %w", err)
	}

	fieldIDs := make([]int, 0, val.NumField())
	values := make([][]byte, 0, val.NumField())

	type namedIndex struct {
		name  string
		index int
	}
	fields := make([]namedIndex, 0, val.NumField())
	t := val.Type()
	for i := 0; i < val.NumField(); i++ {
		field := t.Field(i)
		if field.IsExported() {
			fields = append(fields, namedIndex{field.Name, i})
		}
	}
	slices.SortFunc(fields, func(a, b namedIndex) int {
		return cmp.Compare(a.name, b.name)
	})

	for _, field := range fields {
		name := field.name
		id, exists := fieldNameToID[name]
		if !exists {
			return nil, fmt.Errorf("struct field %q not in metadata dictionary", name)
		}

		encoded, err := encodeWithMetadata(g, val.Field(field.index).Interface(), metadata)
		if err != nil {
			return nil, wrapUnlessCycle(err, "encode struct field %q", name)
		}
		fieldIDs = append(fieldIDs, id)
		values = append(values, encoded)
	}
	return EncodeVariantObject(fieldIDs, values), nil
}

func encodeMapAsVariant(g *cycle.Guard, obj map[string]any, metadata []byte) ([]byte, error) {
	if err := g.Enter(reflect.ValueOf(obj)); err != nil {
		return nil, err
	}
	defer g.Leave(reflect.ValueOf(obj))
	fieldNameToID, err := buildFieldNameToID(metadata, "object")
	if err != nil {
		return nil, fmt.Errorf("build object field map: %w", err)
	}

	fieldIDs := make([]int, 0, len(obj))
	values := make([][]byte, 0, len(obj))

	names := make([]string, 0, len(obj))
	for name := range obj {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		id, exists := fieldNameToID[name]
		if !exists {
			return nil, fmt.Errorf("field %q not in metadata dictionary", name)
		}
		encoded, err := encodeWithMetadata(g, obj[name], metadata)
		if err != nil {
			return nil, wrapUnlessCycle(err, "encode object field %q", name)
		}
		fieldIDs = append(fieldIDs, id)
		values = append(values, encoded)
	}

	return EncodeVariantObject(fieldIDs, values), nil
}

func encodeSliceAsVariant(g *cycle.Guard, arr []any, metadata []byte) ([]byte, error) {
	if err := g.Enter(reflect.ValueOf(arr)); err != nil {
		return nil, err
	}
	defer g.Leave(reflect.ValueOf(arr))
	encodedElements := make([][]byte, len(arr))
	for i, elem := range arr {
		encoded, err := encodeWithMetadata(g, elem, metadata)
		if err != nil {
			return nil, wrapUnlessCycle(err, "encode array element %d", i)
		}
		encodedElements[i] = encoded
	}
	return EncodeVariantArray(encodedElements), nil
}

// encodeEmbeddedVariant rewrites container field IDs against the enclosing dictionary.
func encodeEmbeddedVariant(g *cycle.Guard, v Variant, metadata []byte) ([]byte, error) {
	if len(v.Value) == 0 {
		return EncodeVariantNull(), nil
	}
	if !v.isContainer() || len(v.Metadata) == 0 || bytes.Equal(v.Metadata, metadata) {
		return v.Value, nil
	}
	meta, err := decodeVariantMetadata(v.Metadata)
	if err != nil {
		return nil, fmt.Errorf("decode embedded variant metadata: %w", err)
	}
	value, err := (variantDecoder{variantMetadata: meta, keepEncodedScalars: true}).decode(v.Value)
	if err != nil {
		return nil, fmt.Errorf("decode embedded variant value: %w", err)
	}
	return encodeWithMetadata(g, value, metadata)
}

// EncodeGoValueAsVariantWithMetadata encodes a Go value as variant value bytes,
// using the provided metadata for field ID lookup in objects.
// This handles map[string]any by looking up field names in the metadata dictionary.
func EncodeGoValueAsVariantWithMetadata(v any, metadata []byte) ([]byte, error) {
	return encodeWithMetadata(new(cycle.Guard), v, metadata)
}

func encodeWithMetadata(g *cycle.Guard, v any, metadata []byte) ([]byte, error) {
	if v == nil {
		return EncodeVariantNull(), nil
	}

	if variant, ok := v.(Variant); ok {
		return encodeEmbeddedVariant(g, variant, metadata)
	}
	if ptr, ok := v.(*Variant); ok {
		if ptr == nil {
			return EncodeVariantNull(), nil
		}
		return encodeEmbeddedVariant(g, *ptr, metadata)
	}

	if obj, ok := v.(map[string]any); ok {
		return encodeMapAsVariant(g, obj, metadata)
	}
	if arr, ok := v.([]any); ok {
		return encodeSliceAsVariant(g, arr, metadata)
	}

	val := reflect.ValueOf(v)
	if val.Kind() == reflect.Struct {
		return encodeStructAsVariant(g, val, metadata)
	}

	return encodeGoValue(g, v)
}

// wrapUnlessCycle adds context to err, except to a cycle error, which would otherwise gain a prefix per level.
func wrapUnlessCycle(err error, format string, args ...any) error {
	if cycle.IsCycle(err) {
		return err
	}
	return fmt.Errorf(format+": %w", append(args, err)...)
}

// AnyToVariant encodes a Go value, building a dictionary from object keys and exported struct field names.
// It accepts the inputs supported by [EncodeGoValueAsVariant] plus map[string]any, structs, Variant, and *Variant.
// Embedded variants containing object field IDs must supply their own metadata.
func AnyToVariant(v any) (Variant, error) {
	if v == nil {
		return Variant{Metadata: []byte{0x01, 0x00, 0x00}, Value: EncodeVariantNull()}, nil
	}

	// If already a Variant, return as-is
	if variant, ok := v.(Variant); ok {
		return variant, nil
	}

	// Handle pointer to Variant
	if ptr, ok := v.(*Variant); ok {
		if ptr == nil {
			return Variant{Metadata: []byte{0x01, 0x00, 0x00}, Value: EncodeVariantNull()}, nil
		}
		return *ptr, nil
	}

	// 1. Collect all keys for metadata
	keys := make(map[string]struct{})
	if err := collectKeys(new(cycle.Guard), v, keys); err != nil {
		return Variant{}, fmt.Errorf("build variant dictionary: %w", err)
	}

	// 2. Encode metadata (sorted for performance/canonicalization)
	fieldNames := make([]string, 0, len(keys))
	for k := range keys {
		fieldNames = append(fieldNames, k)
	}
	metadata, _ := EncodeVariantMetadataSorted(fieldNames)

	// 3. Encode value with metadata
	val, err := EncodeGoValueAsVariantWithMetadata(v, metadata)
	if err != nil {
		return Variant{}, fmt.Errorf("encode value as variant: %w", err)
	}

	return Variant{
		Metadata: metadata,
		Value:    val,
	}, nil
}
