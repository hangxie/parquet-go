package marshal

import (
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/types"
)

func TestHandleOldListLeaf_Coverage(t *testing.T) {
	type OldList struct {
		Array []int32 `json:"array"`
	}

	// Test direct call to handleOldListLeaf
	ol := OldList{Array: []int32{}}
	require.NoError(t, handleOldListLeaf(reflect.ValueOf(&ol).Elem(), int32(42), false))
	require.NoError(t, handleOldListLeaf(reflect.ValueOf(&ol).Elem(), -3.0, false))
	require.NoError(t, handleOldListLeaf(reflect.ValueOf(&ol).Elem(), 1.9, false))
	require.ErrorContains(t, handleOldListLeaf(reflect.ValueOf(&ol).Elem(), 1e10, false), "out of range")
	require.Equal(t, []int32{42, -3, 1}, ol.Array)

	// A UINT_32 element is the unsigned number in a wider slice, as a scalar field's value is
	type WideList struct {
		Array []uint64
	}
	wl := WideList{}
	require.NoError(t, handleOldListLeaf(reflect.ValueOf(&wl).Elem(), int32(-1), true))
	require.ErrorContains(t, handleOldListLeaf(reflect.ValueOf(&wl).Elem(), -1.0, false), "out of range")
	require.Equal(t, []uint64{4294967295}, wl.Array)

	// A platform-sized element reads as a scalar field does
	type IntList struct {
		Array []int
	}
	il := IntList{}
	require.NoError(t, handleOldListLeaf(reflect.ValueOf(&il).Elem(), int32(1), false))
	require.Equal(t, []int{1}, il.Array)
}

func TestSetPrimitiveValue_ComplexTypes(t *testing.T) {
	type FixedLenStruct struct {
		Data string `parquet:"name=data, type=FIXED_LEN_BYTE_ARRAY, length=4"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(FixedLenStruct))
	require.NoError(t, err)

	original := []any{
		FixedLenStruct{Data: "test"},
	}
	tmap, err := Marshal(original, sh)
	require.NoError(t, err)

	dst := make([]FixedLenStruct, 0)
	err = Unmarshal(tmap, 0, 1, &dst, sh, "")
	require.NoError(t, err)
	require.Equal(t, "test", dst[0].Data)
}

func TestSetByteSliceValue_Error(t *testing.T) {
	var b []byte
	po := reflect.ValueOf(&b).Elem()
	done, err := setByteSliceValue(po, 123) // int is not assignable to []byte
	require.False(t, done)
	require.Error(t, err)
}

func TestHandleOldListLeaf_EdgeCases(t *testing.T) {
	// Not a struct
	require.NoError(t, handleOldListLeaf(reflect.ValueOf(123), 456, false))

	// Struct with 2 fields
	type TwoFields struct {
		Array []int32
		Other int
	}
	tf := TwoFields{}
	require.NoError(t, handleOldListLeaf(reflect.ValueOf(&tf).Elem(), int32(1), false))
	require.Empty(t, tf.Array)

	// Struct with wrong field name
	type WrongName struct {
		NotArray []int32
	}
	wn := WrongName{}
	require.NoError(t, handleOldListLeaf(reflect.ValueOf(&wn).Elem(), int32(1), false))
	require.Empty(t, wn.NotArray)

	// Struct with non-slice array field
	type NotSlice struct {
		Array int
	}
	ns := NotSlice{}
	require.NoError(t, handleOldListLeaf(reflect.ValueOf(&ns).Elem(), int32(1), false))
	require.Equal(t, 0, ns.Array)

	// An element the field cannot hold is reported, not appended
	type StringList struct {
		Array []string
	}
	sl := StringList{}
	require.ErrorContains(t, handleOldListLeaf(reflect.ValueOf(&sl).Elem(), true, false), "cannot convert value of type bool to type string")
	require.Empty(t, sl.Array)
}

func TestSetPrimitiveValue_Errors(t *testing.T) {
	// !po.IsValid()
	err := setPrimitiveValue(reflect.Value{}, 123)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid reflect value")

	// !po.CanSet()
	type S struct {
		Exported int32
	}
	s := S{}
	v := reflect.ValueOf(s).Field(0)
	err = setPrimitiveValue(v, int32(123))
	require.Error(t, err)
	require.Contains(t, err.Error(), "cannot set value")

	// Incompatible types without conversion
	var b bool
	v2 := reflect.ValueOf(&b).Elem()
	err = setPrimitiveValue(v2, "not a bool")
	require.Error(t, err)
	require.Contains(t, err.Error(), "cannot convert value of type")
}

func TestStoresUnsignedBits(t *testing.T) {
	int32T, int64T := parquet.TypePtr(parquet.Type_INT32), parquet.TypePtr(parquet.Type_INT64)
	integer := func(width int8, signed bool) *parquet.LogicalType {
		return &parquet.LogicalType{INTEGER: &parquet.IntType{BitWidth: width, IsSigned: signed}}
	}
	testCases := map[string]struct {
		se   *parquet.SchemaElement
		want bool
	}{
		"UINT_32":                     {se: &parquet.SchemaElement{Type: int32T, ConvertedType: parquet.ConvertedTypePtr(parquet.ConvertedType_UINT_32)}, want: true},
		"INTEGER(32,false)":           {se: &parquet.SchemaElement{Type: int32T, LogicalType: integer(32, false)}, want: true},
		"INTEGER(32,true)":            {se: &parquet.SchemaElement{Type: int32T, LogicalType: integer(32, true)}},
		"INTEGER(16,false)":           {se: &parquet.SchemaElement{Type: int32T, LogicalType: integer(16, false)}},
		"logical wins over converted": {se: &parquet.SchemaElement{Type: int32T, ConvertedType: parquet.ConvertedTypePtr(parquet.ConvertedType_UINT_32), LogicalType: integer(32, true)}},
		"DATE over UINT_32":           {se: &parquet.SchemaElement{Type: int32T, ConvertedType: parquet.ConvertedTypePtr(parquet.ConvertedType_UINT_32), LogicalType: &parquet.LogicalType{DATE: parquet.NewDateType()}}},
		"UINT_64 on INT64":            {se: &parquet.SchemaElement{Type: int64T, ConvertedType: parquet.ConvertedTypePtr(parquet.ConvertedType_UINT_64)}, want: true},
		"unannotated INT32":           {se: &parquet.SchemaElement{Type: int32T}},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, storesUnsignedBits(tc.se))
		})
	}
}

func TestUnsignedValue(t *testing.T) {
	require.Equal(t, uint32(4294967295), unsignedValue(int32(-1), reflect.Uint64))
	require.Equal(t, uint32(4294967295), unsignedValue(int32(-1), reflect.Int64))
	require.Equal(t, uint32(4294967295), unsignedValue(int32(-1), reflect.Float64))
	// An interface keeps the stored value.
	require.Equal(t, int32(-1), unsignedValue(int32(-1), reflect.Interface))
	require.Equal(t, uint64(1<<64-1), unsignedValue(int64(-1), reflect.Uint64))
}

func TestIsOldListFormat(t *testing.T) {
	listGroup := &parquet.SchemaElement{Name: "array", ConvertedType: common.ToPtr(parquet.ConvertedType_LIST)}
	logicalGroup := &parquet.SchemaElement{Name: "array", LogicalType: &parquet.LogicalType{LIST: parquet.NewListType()}}
	plainGroup := &parquet.SchemaElement{Name: "array"}
	leaf := &parquet.SchemaElement{Name: "array", Type: common.ToPtr(parquet.Type_INT32)}
	path := []string{common.ParGoRootInName, "array", "array"}

	testCases := map[string]struct {
		path     []string
		index    int
		elements []*parquet.SchemaElement
		expected bool
	}{
		"list-annotated":   {path, 2, []*parquet.SchemaElement{{}, listGroup, leaf}, true},
		"logical-type":     {path, 2, []*parquet.SchemaElement{{}, logicalGroup, leaf}, true},
		"no-annotation":    {path, 2, []*parquet.SchemaElement{{}, plainGroup, leaf}, false},
		"inner-not-leaf":   {path, 2, []*parquet.SchemaElement{{}, listGroup, plainGroup}, false},
		"other-names":      {[]string{common.ParGoRootInName, "array", "item"}, 2, []*parquet.SchemaElement{{}, listGroup, leaf}, false},
		"case-insensitive": {[]string{common.ParGoRootInName, "Array", "ARRAY"}, 2, []*parquet.SchemaElement{{}, listGroup, leaf}, true},
		"index-zero":       {path, 0, []*parquet.SchemaElement{{}, listGroup, leaf}, false},
		"index-past-path":  {path, 3, []*parquet.SchemaElement{{}, listGroup, leaf}, false},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			sh := &schema.SchemaHandler{SchemaElements: tc.elements}
			require.Equal(t, tc.expected, isOldListFormat(tc.path, tc.index, []int{0, 1, 2}, sh))
		})
	}
}

func TestFloatFitsIntegerBounds(t *testing.T) {
	for _, field := range []any{int8(0), int16(0), int32(0), int64(0), int(0), uint8(0), uint16(0), uint32(0), uint64(0), uint(0), uintptr(0)} {
		dst := reflect.ValueOf(field)
		t.Run(dst.Kind().String(), func(t *testing.T) {
			bits := dst.Type().Bits()
			lower := 0.0
			if dst.CanInt() {
				bits--
				lower = -math.Ldexp(1, bits)
			}
			upper := math.Ldexp(1, bits)
			require.True(t, floatFitsInteger(dst.Kind(), lower))
			require.False(t, floatFitsInteger(dst.Kind(), math.Floor(math.Nextafter(lower, math.Inf(-1)))))
			require.True(t, floatFitsInteger(dst.Kind(), math.Floor(math.Nextafter(upper, 0))))
			require.True(t, floatFitsInteger(dst.Kind(), math.Nextafter(upper, 0)))
			require.False(t, floatFitsInteger(dst.Kind(), upper))
			for _, n := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
				require.False(t, floatFitsInteger(dst.Kind(), n))
			}
		})
	}
}

func TestSetPrimitiveValueIntegerRange(t *testing.T) {
	const invalidFloat = "out of range"
	type count int8
	type platformCount int
	for _, tc := range []struct {
		value     any
		field     any
		wantError string
	}{
		{int32(127), count(127), ""},
		{int32(-128), int8(-128), ""},
		{int32(1000), count(0), "out of range"},
		{int32(-129), int8(0), "out of range"},
		{int64(1 << 31), int32(0), "out of range"},
		{int64(-1), uint64(0), "out of range"},
		{int32(255), uint8(255), ""},
		{int32(256), uint8(0), "out of range"},
		{uint32(128), int8(0), "out of range"},
		{uint32(255), uint8(255), ""},
		{uint32(256), uint8(0), "out of range"},
		{uint64(1 << 63), int64(0), "out of range"},
		{uint64(1<<63 - 1), int64(1<<63 - 1), ""},
		{-0x1p63, int64(math.MinInt64), ""},
		{math.Nextafter(-0x1p63, math.Inf(-1)), int64(0), invalidFloat},
		{0x1p63, int64(0), invalidFloat},
		{0x1p63, uint64(1 << 63), ""},
		{math.Nextafter(0x1p64, 0), uint64(0xfffffffffffff800), ""},
		{0x1p64, uint64(0), invalidFloat},
		{math.Copysign(0, -1), uint8(0), ""},
		{1.9, int8(1), ""},
		{-1.9, int8(-1), ""},
		{127.9, int8(127), ""},
		{-128.9, int8(-128), ""},
		{128.0, int8(0), invalidFloat},
		{-0.9, uint8(0), ""},
		{-1.0, uint8(0), invalidFloat},
		{math.NaN(), int32(0), invalidFloat},
		{math.Inf(-1), int64(0), invalidFloat},
		{math.Inf(1), uint64(0), invalidFloat},
		{int64(math.MinInt), int(math.MinInt), ""},
		{int32(-7), platformCount(-7), ""},
		{uint64(math.MaxUint64), int(0), "out of range"},
		{uint64(math.MaxUint), uint(math.MaxUint), ""},
		{int32(-1), uint(0), "out of range"},
		{int64(7), uintptr(7), ""},
		{int64(-7), uintptr(0), "out of range"},
		{127.0, int(127), ""},
		{0x1p63, int(0), invalidFloat},
		{-1.0, uint(0), invalidFloat},
	} {
		t.Run(fmt.Sprintf("%T(%v) to %T", tc.value, tc.value, tc.field), func(t *testing.T) {
			dst := reflect.New(reflect.TypeOf(tc.field)).Elem()
			err := setPrimitiveValue(dst, tc.value)
			if tc.wantError == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantError)
			}
			require.Equal(t, tc.field, dst.Interface())
		})
	}
}

// TestSetPrimitiveValueFloat32Range pins that a finite double reads into a float32 field rounded, unless it overflows the float32 range.
func TestSetPrimitiveValueFloat32Range(t *testing.T) {
	type temperature float32
	for _, tc := range []struct {
		value     float64
		field     any
		wantError bool
	}{
		{1.9, float32(1.9), false},
		{math.MaxFloat32, temperature(math.MaxFloat32), false},
		{-math.MaxFloat32, float32(-math.MaxFloat32), false},
		{math.Nextafter(math.MaxFloat32, math.Inf(1)), float32(math.MaxFloat32), false},
		{math.Nextafter(math.MaxFloat32+0x1p103, 0), float32(math.MaxFloat32), false},
		// Halfway between MaxFloat32 and 2^128 rounds to even, which is infinity.
		{math.MaxFloat32 + 0x1p103, float32(0), true},
		{-(math.MaxFloat32 + 0x1p103), temperature(0), true},
		{1e300, float32(0), true},
		{-1e300, temperature(0), true},
		{math.Inf(1), float32(math.Inf(1)), false},
	} {
		t.Run(fmt.Sprintf("%v to %T", tc.value, tc.field), func(t *testing.T) {
			dst := reflect.New(reflect.TypeOf(tc.field)).Elem()
			err := setPrimitiveValue(dst, tc.value)
			if tc.wantError {
				require.ErrorContains(t, err, "out of range")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.field, dst.Interface())
		})
	}

	var f float32
	require.NoError(t, setPrimitiveValue(reflect.ValueOf(&f).Elem(), math.NaN()))
	require.True(t, math.IsNaN(float64(f)))
}

// TestSetPrimitiveValuePlatformSizedRange pins that int, uint and uintptr fields take a value past 32 bits only where they are 64 bits wide.
func TestSetPrimitiveValuePlatformSizedRange(t *testing.T) {
	intT, uintT, uintptrT := reflect.TypeFor[int](), reflect.TypeFor[uint](), reflect.TypeFor[uintptr]()
	for _, tc := range []struct {
		value     any
		field     reflect.Type
		wantError string
	}{
		{int64(1 << 31), intT, "out of range"},
		{int64(math.MinInt32 - 1), intT, "out of range"},
		{0x1p31, intT, "out of range"},
		{-0x1p31 - 1, intT, "out of range"},
		{uint64(1 << 32), uintT, "out of range"},
		{0x1p32, uintT, "out of range"},
		{uint64(1 << 32), uintptrT, "out of range"},
		{0x1p32, uintptrT, "out of range"},
	} {
		t.Run(fmt.Sprintf("%T(%v) to %v", tc.value, tc.value, tc.field), func(t *testing.T) {
			dst := reflect.New(tc.field).Elem()
			err := setPrimitiveValue(dst, tc.value)
			if tc.field.Bits() < 64 {
				require.ErrorContains(t, err, tc.wantError)
				require.True(t, dst.IsZero())
				return
			}
			require.NoError(t, err)
			require.Equal(t, reflect.ValueOf(tc.value).Convert(tc.field).Interface(), dst.Interface())
		})
	}
}

// variantTree contains itself, so a VARIANT read into it must not step into its slices forever.
type variantTree []variantTree

// TestUnmarshalVariantTargetShape pins that a collection VARIANT is rejected when the Go type is one level too deep or too shallow.
func TestUnmarshalVariantTargetShape(t *testing.T) {
	type list struct {
		L []any `parquet:"name=l, type=LIST, valuetype=VARIANT"`
	}
	type repeated struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	type mapping struct {
		M map[string]any `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=VARIANT"`
	}
	values := []any{[]any{"a"}, "b"}
	const tooDeep, tooShallow = "could not set variant value at path end", "repeated VARIANT needs a slice"
	for name, tc := range map[string]struct {
		row     any
		target  any
		wantErr string
	}{
		"list into a recursive slice":     {list{values}, []struct{ L variantTree }{}, tooDeep},
		"list into slices":                {list{values}, []struct{ L [][]any }{}, tooDeep},
		"repeated into a recursive slice": {repeated{values}, []struct{ V variantTree }{}, tooDeep},
		"repeated into slices":            {repeated{values}, []struct{ V [][]any }{}, tooDeep},
		"map into a recursive slice":      {mapping{map[string]any{"one": values}}, []struct{ M map[string]variantTree }{}, tooDeep},
		"map into slices":                 {mapping{map[string]any{"one": values}}, []struct{ M map[string][]any }{}, tooDeep},
		// Each element would overwrite the one before, keeping only the last.
		"repeated into any":         {repeated{values}, []struct{ V any }{}, tooShallow},
		"repeated into a pointer":   {repeated{values}, []struct{ V *any }{}, tooShallow},
		"repeated into one variant": {repeated{values}, []struct{ V types.Variant }{}, tooShallow},
	} {
		t.Run(name, func(t *testing.T) {
			sh, err := schema.NewSchemaHandlerFromStruct(reflect.New(reflect.TypeOf(tc.row)).Interface())
			require.NoError(t, err)
			tables, err := Marshal([]any{tc.row}, sh)
			require.NoError(t, err)
			dst := reflect.New(reflect.TypeOf(tc.target)).Interface()
			done := make(chan error, 1)
			go func() { done <- Unmarshal(tables, 0, 1, dst, sh, "") }()
			select {
			case err := <-done:
				require.ErrorContains(t, err, tc.wantErr)
			case <-time.After(5 * time.Second):
				t.Fatal("unmarshal did not return")
			}
		})
	}
}
