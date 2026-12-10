package marshal

import (
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/annotation"
	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/types"
)

func setByteSliceValue(po reflect.Value, val any) (bool, error) {
	if val == nil {
		return true, nil
	}
	value := reflect.ValueOf(val)
	if !value.IsValid() {
		return true, nil
	}
	switch {
	case value.Kind() == reflect.String:
		po.Set(reflect.ValueOf([]byte(value.String())))
	case value.Kind() == reflect.Slice && value.Type().Elem().Kind() == reflect.Uint8:
		po.Set(value)
	default:
		return false, fmt.Errorf("cannot assign %v to []byte field", value.Type())
	}
	return true, nil
}

// isOldListFormat reports a parquet-mr two-level list: a LIST-annotated "array" group holding a repeated "array" leaf.
func isOldListFormat(path []string, index int, schemaIndexs []int, sh *schema.SchemaHandler) bool {
	if index <= 0 || index >= len(path) || index >= len(schemaIndexs) {
		return false
	}
	if !strings.EqualFold(path[index], "array") || !strings.EqualFold(path[index-1], "array") {
		return false
	}
	// Without the LIST annotation this is just a nested repeated field that happens to be named array.
	parent, leaf := sh.SchemaElements[schemaIndexs[index-1]], sh.SchemaElements[schemaIndexs[index]]
	return isListColumn(parent) && leaf.Type != nil
}

func shouldIncrementSlice(isOldList bool, sliceRec *SliceRecord, rl, repetitionLevel int32) bool {
	if isOldList {
		return sliceRec.Index < 0 || rl <= 1
	}
	return rl == repetitionLevel || sliceRec.Index < 0
}

// handleOldListLeaf appends a two-level list's element, converted as a scalar field's value is.
func handleOldListLeaf(po reflect.Value, val any, unsignedBits bool) error {
	if !po.IsValid() || po.Kind() != reflect.Struct || po.NumField() != 1 {
		return nil
	}
	if !strings.EqualFold(po.Type().Field(0).Name, "array") || po.Type().Field(0).Type.Kind() != reflect.Slice {
		return nil
	}
	arrayField := po.Field(0)
	elem := reflect.New(arrayField.Type().Elem()).Elem()
	if unsignedBits {
		val = unsignedValue(val, elem.Kind())
	}
	if err := setPrimitiveValue(elem, val); err != nil {
		return err
	}
	arrayField.Set(reflect.Append(arrayField, elem))
	return nil
}

func (s *unmarshalState) getSliceRecord(po reflect.Value) *SliceRecord {
	key := valueIdentity(po)
	if s.prevSlicePo != nil && s.prevSlicePo == key {
		return s.prevSliceRecord
	}
	s.prevSlicePo = key
	sliceRec, ok := s.sliceRecords[key]
	if !ok {
		sliceRec = &SliceRecord{Values: []reflect.Value{}, Index: -1}
		s.sliceRecords[key] = sliceRec
		s.sliceRecordsStack = append(s.sliceRecordsStack, po)
	}
	s.prevSliceRecord = sliceRec
	return sliceRec
}

func (s *unmarshalState) handleSlice(po reflect.Value, tc *tableContext, index int, rl, dl int32, val any) (reflect.Value, int, bool, error) {
	poType := po.Type()
	if poType.Elem().Kind() == reflect.Uint8 {
		done, err := setByteSliceValue(po, val)
		return po, index, done, err
	}

	isList := isListColumn(s.schemaHandler.SchemaElements[tc.schemaIndexs[index]])

	if po.IsNil() {
		po.Set(reflect.MakeSlice(poType, 0, 0))
	}

	sliceRec := s.getSliceRecord(po)

	if isList {
		index++
		if tc.definitionLevels[index] > dl {
			return po, index, true, nil
		}
	}

	isOldList := isOldListFormat(tc.path, index, tc.schemaIndexs, s.schemaHandler)
	if shouldIncrementSlice(isOldList, sliceRec, rl, tc.repetitionLevels[index]) {
		sliceRec.Index++
	}

	if sliceRec.Index >= len(sliceRec.Values) {
		sliceRec.Values = append(sliceRec.Values, reflect.New(poType.Elem()).Elem())
	}
	po = sliceRec.Values[sliceRec.Index]

	if isOldList {
		if err := handleOldListLeaf(po, val, tc.unsignedBits); err != nil {
			return po, index, false, err
		}
	}

	if isList {
		index++
		if index < len(tc.definitionLevels) && tc.definitionLevels[index] > dl {
			return po, index, true, nil
		}
	}
	return po, index, false, nil
}

func (s *unmarshalState) handleMap(po reflect.Value, tc *tableContext, index int, rl, dl int32) (reflect.Value, int, bool, error) {
	poType := po.Type()
	if po.IsNil() {
		po.Set(reflect.MakeMap(poType))
	}

	key := valueIdentity(po)
	mapRec, ok := s.mapRecords[key]
	if !ok {
		mapRec = &MapRecord{KeyValues: []KeyValue{}, Index: -1}
		s.mapRecords[key] = mapRec
		s.mapRecordsStack = append(s.mapRecordsStack, po)
	}

	index++
	if tc.definitionLevels[index] > dl {
		return po, index, true, nil
	}

	if rl == tc.repetitionLevels[index] || mapRec.Index < 0 {
		mapRec.Index++
	}

	if mapRec.Index >= len(mapRec.KeyValues) {
		mapRec.KeyValues = append(mapRec.KeyValues, KeyValue{
			Key: reflect.New(poType.Key()).Elem(), Value: reflect.New(poType.Elem()).Elem(),
		})
	}

	if index+1 >= len(tc.path) {
		return po, index, false, fmt.Errorf("invalid path: missing key/value component after map")
	}
	if strings.ToLower(tc.path[index+1]) == "key" {
		po = mapRec.KeyValues[mapRec.Index].Key
	} else {
		po = mapRec.KeyValues[mapRec.Index].Value
	}

	index++
	if tc.definitionLevels[index] > dl {
		return po, index, true, nil
	}
	return po, index, false, nil
}

func (s *unmarshalState) handleStruct(po reflect.Value, tc *tableContext, index int, dl int32) (reflect.Value, int, bool, error) {
	poType := po.Type()
	index++
	if index < len(tc.definitionLevels) && tc.definitionLevels[index] > dl {
		return po, index, true, nil
	}
	if index >= len(tc.path) {
		return po, index, true, nil
	}
	name := tc.path[index]
	if s.prevType != poType || name != s.prevFieldName {
		s.prevType = poType
		s.prevFieldName = name
		f, ok := poType.FieldByName(name)
		if !ok {
			return po, index, false, fmt.Errorf("field %q not found in struct type %v", name, poType)
		}
		s.prevFieldIndex = f.Index
	}
	po = po.FieldByIndex(s.prevFieldIndex)
	if !po.IsValid() {
		return po, index, false, fmt.Errorf("field access resulted in invalid value for field %q", name)
	}
	return po, index, false, nil
}

// storesUnsignedBits reports whether the unsigned annotation spans the physical integer.
func storesUnsignedBits(se *parquet.SchemaElement) bool {
	width := annotation.UnsignedWidth(se.ConvertedType, se.LogicalType)
	return se.GetType() == parquet.Type_INT32 && width == 32 || se.GetType() == parquet.Type_INT64 && width == 64
}

// unsignedValue preserves raw physical fields and interprets the bits for numeric conversions.
func unsignedValue(val any, k reflect.Kind) any {
	switch v := val.(type) {
	case int32:
		if k != reflect.Int32 && k >= reflect.Int && k <= reflect.Float64 {
			return uint32(v)
		}
	case int64:
		if k != reflect.Int64 && k >= reflect.Int && k <= reflect.Float64 {
			return uint64(v)
		}
	}
	return val
}

func integerOutOfRange(dst, src reflect.Value) bool {
	switch {
	case dst.CanInt() && src.CanInt():
		return dst.OverflowInt(src.Int())
	case dst.CanInt() && src.CanUint():
		n := src.Uint()
		return n > math.MaxInt64 || dst.OverflowInt(int64(n))
	case dst.CanUint() && src.CanInt():
		n := src.Int()
		return n < 0 || dst.OverflowUint(uint64(n))
	case dst.CanUint() && src.CanUint():
		return dst.OverflowUint(src.Uint())
	default:
		return false
	}
}

// The exclusive upper bounds are exact in float64, including 2^63 and 2^64.
var integerBounds = [...]struct{ lower, upper float64 }{
	reflect.Int:     {-1 << (strconv.IntSize - 1), 1 << (strconv.IntSize - 1)},
	reflect.Int8:    {-1 << 7, 1 << 7},
	reflect.Int16:   {-1 << 15, 1 << 15},
	reflect.Int32:   {-1 << 31, 1 << 31},
	reflect.Int64:   {-1 << 63, 1 << 63},
	reflect.Uint:    {0, 1 << strconv.IntSize},
	reflect.Uint8:   {0, 1 << 8},
	reflect.Uint16:  {0, 1 << 16},
	reflect.Uint32:  {0, 1 << 32},
	reflect.Uint64:  {0, 1 << 64},
	reflect.Uintptr: {0, math.Ldexp(1, reflect.TypeFor[uintptr]().Bits())},
}

// floatFitsInteger reports whether n, truncated toward zero as a Go conversion does, is in the integer kind's range; NaN and infinities are not.
func floatFitsInteger(kind reflect.Kind, n float64) bool {
	bounds := integerBounds[kind]
	t := math.Trunc(n)
	return t >= bounds.lower && t < bounds.upper
}

// overflowsFloat32 reports a finite value that rounds to an infinity as a float32.
func overflowsFloat32(n float64) bool {
	return !math.IsInf(n, 0) && math.IsInf(float64(float32(n)), 0)
}

func setPrimitiveValue(po reflect.Value, val any) error {
	if !po.IsValid() {
		return fmt.Errorf("invalid reflect value encountered before setting value")
	}
	if val == nil {
		return nil
	}
	value := reflect.ValueOf(val)
	if !value.IsValid() {
		return nil
	}

	poType := po.Type()
	valueType := value.Type()
	if poType != valueType {
		if valueType.Kind() == reflect.String && poType.Kind() == reflect.Slice && poType.Elem().Kind() == reflect.Uint8 {
			value = reflect.ValueOf([]byte(value.String()))
		} else if !valueType.ConvertibleTo(poType) || (poType.Kind() == reflect.String && (value.CanInt() || value.CanUint())) {
			return fmt.Errorf("cannot convert value of type %v to type %v", valueType, poType)
		} else {
			if value.CanFloat() && (po.CanInt() || po.CanUint()) && !floatFitsInteger(poType.Kind(), value.Float()) {
				return fmt.Errorf("value %v out of range for %v", val, poType)
			}
			if value.CanFloat() && poType.Kind() == reflect.Float32 && overflowsFloat32(value.Float()) {
				return fmt.Errorf("value %v out of range for %v", val, poType)
			}
			if integerOutOfRange(po, value) {
				return fmt.Errorf("integer value %v out of range for %v", val, poType)
			}
			value = value.Convert(poType)
		}
	}
	if !po.CanSet() {
		return fmt.Errorf("cannot set value for field (unaddressable or unexported)")
	}
	if !value.Type().AssignableTo(po.Type()) {
		return fmt.Errorf("cannot assign value of type %v to field of type %v", value.Type(), po.Type())
	}
	po.Set(value)
	return nil
}

func (s *unmarshalState) processValue(root reflect.Value, prefixIndex int, tc *tableContext, rl, dl int32, val any) error {
	po, index := root, prefixIndex
	variant, isVariant := val.(types.Variant)
	// Only a REPEATED VARIANT's own slice holds its values; any other slice at the path end is a target, which cannot take one.
	container := tc.repeatedLeaf
	for index < len(tc.path) {
		if !po.IsValid() {
			return fmt.Errorf("invalid reflect value encountered during unmarshal")
		}

		if isVariant && index == len(tc.path)-1 {
			if !container {
				return assignVariantToTarget(po, variant)
			}
			// Without a slice, each value of the column would overwrite the one before.
			if po.Kind() != reflect.Slice {
				return fmt.Errorf("repeated VARIANT needs a slice, not %v", po.Type())
			}
			container = false
		}
		var done bool
		var err error
		switch po.Type().Kind() {
		case reflect.Slice:
			po, index, done, err = s.handleSlice(po, tc, index, rl, dl, val)
		case reflect.Map:
			po, index, done, err = s.handleMap(po, tc, index, rl, dl)
		case reflect.Pointer:
			if po.IsNil() {
				po.Set(reflect.New(po.Type().Elem()))
			}
			po = po.Elem()
			if !po.IsValid() {
				return fmt.Errorf("pointer dereference resulted in invalid value")
			}
			continue
		case reflect.Struct:
			po, index, done, err = s.handleStruct(po, tc, index, dl)
		default:
			if tc.unsignedBits {
				val = unsignedValue(val, po.Kind())
			}
			return setPrimitiveValue(po, val)
		}
		if err != nil {
			return fmt.Errorf("process value at index %d for %v: %w", index, columnpath.FromInternal(s.schemaHandler.InPathToExPath, common.PathToStr(tc.path)), err)
		}
		if done {
			return nil
		}
	}
	return nil
}
