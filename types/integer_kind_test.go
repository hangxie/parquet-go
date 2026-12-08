package types

import (
	"math"
	"reflect"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/parquet"
)

type (
	kindInt16  int16
	kindUint16 uint16
	kindInt    int
)

func TestGoInteger(t *testing.T) {
	type namedInt32 int32

	testCases := []struct {
		name     string
		value    any
		i        int64
		u        uint64
		unsigned bool
		kind     reflect.Kind
		ok       bool
	}{
		{name: "int32", value: int32(-7), i: -7, kind: reflect.Int32, ok: true},
		{name: "int64", value: int64(math.MinInt64), i: math.MinInt64, kind: reflect.Int64, ok: true},
		{name: "named int32", value: namedInt32(-7), i: -7, kind: reflect.Int32, ok: true},
		{name: "int8", value: int8(-128), i: -128, kind: reflect.Int8, ok: true},
		{name: "named int16", value: kindInt16(-300), i: -300, kind: reflect.Int16, ok: true},
		{name: "uint8", value: uint8(255), u: 255, unsigned: true, kind: reflect.Uint8, ok: true},
		{name: "named uint16", value: kindUint16(65535), u: 65535, unsigned: true, kind: reflect.Uint16, ok: true},
		{name: "uint32", value: uint32(math.MaxUint32), u: math.MaxUint32, unsigned: true, kind: reflect.Uint32, ok: true},
		{name: "uint64", value: uint64(math.MaxUint64), u: math.MaxUint64, unsigned: true, kind: reflect.Uint64, ok: true},
		{name: "int", value: int(-7), i: -7, kind: reflect.Int, ok: true},
		{name: "named int", value: kindInt(7), i: 7, kind: reflect.Int, ok: true},
		{name: "uint", value: uint(math.MaxUint), u: math.MaxUint, unsigned: true, kind: reflect.Uint, ok: true},
		{name: "uintptr", value: uintptr(7), u: 7, unsigned: true, kind: reflect.Uintptr, ok: true},
		{name: "string", value: "7", kind: reflect.String},
		{name: "nil", value: nil, kind: reflect.Invalid},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			n, ok := goInteger(tc.value)
			require.Equal(t, tc.ok, ok)
			require.Equal(t, goInt{i: tc.i, u: tc.u, unsigned: tc.unsigned, kind: tc.kind}, n)
		})
	}
}

func TestStoresUnsignedBits(t *testing.T) {
	ct := parquet.ConvertedTypePtr
	testCases := []struct {
		name  string
		width int
		cT    *parquet.ConvertedType
		lT    *parquet.LogicalType
		want  bool
	}{
		{name: "UINT_32 on INT32", width: 32, cT: ct(parquet.ConvertedType_UINT_32), want: true},
		{name: "UINT_64 on INT64", width: 64, cT: ct(parquet.ConvertedType_UINT_64), want: true},
		{name: "INTEGER(32,false) on INT32", width: 32, lT: createIntegerLogicalType(32, false), want: true},
		{name: "INTEGER(64,false) on INT64", width: 64, lT: createIntegerLogicalType(64, false), want: true},
		{name: "UINT_64 on INT32", width: 32, cT: ct(parquet.ConvertedType_UINT_64)},
		{name: "narrow unsigned", width: 32, cT: ct(parquet.ConvertedType_UINT_16)},
		{name: "signed", width: 32, cT: ct(parquet.ConvertedType_INT_32)},
		{name: "logical wins over converted", width: 32, cT: ct(parquet.ConvertedType_UINT_32), lT: createIntegerLogicalType(32, true)},
		{name: "not an integer annotation", width: 32, cT: ct(parquet.ConvertedType_DECIMAL)},
		{name: "unannotated", width: 64},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, storesUnsignedBits(tc.width, tc.cT, tc.lT))
		})
	}
}

func TestGoIntFits(t *testing.T) {
	signed := func(i int64, kind reflect.Kind) goInt { return goInt{i: i, kind: kind} }
	unsigned := func(u uint64, kind reflect.Kind) goInt { return goInt{u: u, unsigned: true, kind: kind} }
	testCases := []struct {
		name         string
		n            goInt
		width        int
		unsignedBits bool
		want         bool
	}{
		{name: "int32 min", n: signed(math.MinInt32, reflect.Int64), width: 32, want: true},
		{name: "below int32 min", n: signed(math.MinInt32-1, reflect.Int64), width: 32},
		{name: "int32 max", n: signed(math.MaxInt32, reflect.Int64), width: 32, want: true},
		{name: "above int32 max", n: signed(math.MaxInt32+1, reflect.Int64), width: 32},
		{name: "signed upper half of UINT_32", n: signed(math.MaxUint32, reflect.Int64), width: 32, unsignedBits: true, want: true},
		{name: "signed above UINT_32", n: signed(math.MaxUint32+1, reflect.Int64), width: 32, unsignedBits: true},
		{name: "int32 negative at UINT_32 is the stored pattern", n: signed(-1, reflect.Int32), width: 32, unsignedBits: true, want: true},
		{name: "int16 negative at UINT_32 is out of range", n: signed(-1, reflect.Int16), width: 32, unsignedBits: true},
		{name: "int64 negative at UINT_32 is out of range", n: signed(-1, reflect.Int64), width: 32, unsignedBits: true},
		{name: "int64 negative at UINT_64 is the stored pattern", n: signed(-1, reflect.Int64), width: 64, unsignedBits: true, want: true},
		{name: "int32 negative at UINT_64 is out of range", n: signed(-1, reflect.Int32), width: 64, unsignedBits: true},
		{name: "positive at UINT_64", n: signed(math.MaxInt64, reflect.Int64), width: 64, unsignedBits: true, want: true},
		{name: "unsigned int32 max", n: unsigned(math.MaxInt32, reflect.Uint32), width: 32, want: true},
		{name: "unsigned above int32 max", n: unsigned(math.MaxInt32+1, reflect.Uint32), width: 32},
		{name: "unsigned upper half of UINT_32", n: unsigned(math.MaxUint32, reflect.Uint32), width: 32, unsignedBits: true, want: true},
		{name: "unsigned above UINT_32", n: unsigned(math.MaxUint32+1, reflect.Uint64), width: 32, unsignedBits: true},
		{name: "any signed fits INT64", n: signed(math.MinInt64, reflect.Int64), width: 64, want: true},
		{name: "unsigned int64 max", n: unsigned(math.MaxInt64, reflect.Uint64), width: 64, want: true},
		{name: "unsigned above int64 max", n: unsigned(math.MaxInt64+1, reflect.Uint64), width: 64},
		{name: "unsigned upper half of UINT_64", n: unsigned(math.MaxUint64, reflect.Uint64), width: 64, unsignedBits: true, want: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.n.fits(tc.width, tc.unsignedBits))
		})
	}
}

func TestColumnInteger(t *testing.T) {
	type namedInt32 int32
	type namedInt64 int64
	int32T, int64T, byteArrayT := parquet.TypePtr(parquet.Type_INT32), parquet.TypePtr(parquet.Type_INT64), parquet.TypePtr(parquet.Type_BYTE_ARRAY)
	ct := parquet.ConvertedTypePtr
	dateLT := &parquet.LogicalType{DATE: parquet.NewDateType()}

	testCases := []struct {
		name     string
		value    any
		pT       *parquet.Type
		cT       *parquet.ConvertedType
		lT       *parquet.LogicalType
		physical any
		replaced bool
		exact    bool
		errMsg   string
	}{
		{name: "int32 at INT32", value: int32(5), pT: int32T, physical: int32(5)},
		{name: "named int32 at INT32", value: namedInt32(5), pT: int32T, physical: namedInt32(5)},
		{name: "int64 at INT64", value: int64(5), pT: int64T, physical: int64(5)},
		{name: "named int64 at INT64", value: namedInt64(5), pT: int64T, physical: namedInt64(5)},
		{name: "int16 at INT32", value: kindInt16(-5), pT: int32T, physical: int32(-5), replaced: true, exact: true},
		{name: "uint8 at INT64", value: uint8(200), pT: int64T, physical: int64(200), replaced: true, exact: true},
		{name: "named int32 at INT64", value: namedInt32(-5), pT: int64T, physical: int64(-5), replaced: true, exact: true},
		{name: "int64 at INT32", value: int64(5), pT: int32T, physical: int32(5), replaced: true, exact: true},
		{
			name: "int64 beyond INT32", value: int64(1<<32 + 5), pT: int32T, physical: int32(5), replaced: true,
			errMsg: "INT32: value cannot be rendered: value 4294967301 is out of range",
		},
		{
			name: "uint32 beyond unannotated INT32", value: uint32(math.MaxUint32), pT: int32T, physical: int32(-1), replaced: true,
			errMsg: "INT32: value cannot be rendered: value 4294967295 is out of range",
		},
		{name: "uint32 at UINT_32", value: uint32(math.MaxUint32), pT: int32T, cT: ct(parquet.ConvertedType_UINT_32), physical: int32(-1), replaced: true},
		{name: "int64 at INTEGER(32,false)", value: int64(math.MaxUint32), pT: int32T, lT: createIntegerLogicalType(32, false), physical: int32(-1), replaced: true},
		{
			name: "uint64 beyond unannotated INT64", value: uint64(1<<63 + 1), pT: int64T, physical: int64(math.MinInt64 + 1), replaced: true,
			errMsg: "INT64: value cannot be rendered: value 9223372036854775809 is out of range",
		},
		{name: "uint64 at UINT_64", value: uint64(1<<63 + 1), pT: int64T, cT: ct(parquet.ConvertedType_UINT_64), physical: int64(math.MinInt64 + 1), replaced: true},
		{
			name: "another kind's negative at UINT_32", value: kindInt16(-1), pT: int32T, cT: ct(parquet.ConvertedType_UINT_32), physical: int32(-1), replaced: true, exact: true,
			errMsg: "UINT_32: value cannot be rendered: value -1 is out of range",
		},
		{
			name: "int32 negative at UINT_64", value: int32(-1), pT: int64T, cT: ct(parquet.ConvertedType_UINT_64), physical: int64(-1), replaced: true, exact: true,
			errMsg: "UINT_64: value cannot be rendered: value -1 is out of range",
		},
		{
			name: "int64 above UINT_32", value: int64(math.MaxUint32 + 1), pT: int32T, cT: ct(parquet.ConvertedType_UINT_32), physical: int32(0), replaced: true,
			errMsg: "UINT_32: value cannot be rendered: value 4294967296 is out of range",
		},
		{
			name: "uint32 at DATE over UINT_32", value: uint32(math.MaxUint32), pT: int32T, cT: ct(parquet.ConvertedType_UINT_32), lT: dateLT, physical: int32(-1), replaced: true,
			errMsg: "INT32: value cannot be rendered: value 4294967295 is out of range",
		},
		{name: "named int at INT32", value: kindInt(5), pT: int32T, physical: int32(5), replaced: true, exact: true},
		{name: "uint at UINT_32", value: uint(math.MaxUint32), pT: int32T, cT: ct(parquet.ConvertedType_UINT_32), physical: int32(-1), replaced: true},
		{name: "string at INT32", value: "5", pT: int32T, physical: "5"},
		{name: "int16 at BYTE_ARRAY", value: kindInt16(5), pT: byteArrayT, physical: kindInt16(5)},
		{name: "no physical type", value: kindInt16(5), physical: kindInt16(5)},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// convertValue asks needsColumnInteger first, so the test does too.
			physical, replaced, exact, err := tc.value, false, false, error(nil)
			if needsColumnInteger(tc.value, tc.pT) {
				physical, replaced, exact, err = columnInteger(tc.value, &parquet.SchemaElement{Type: tc.pT, ConvertedType: tc.cT, LogicalType: tc.lT})
			}
			require.Equal(t, tc.physical, physical)
			require.Equal(t, tc.replaced, replaced)
			require.Equal(t, tc.exact, exact)
			if tc.errMsg == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrUnrenderable)
			require.EqualError(t, err, tc.errMsg)
		})
	}
}

// TestConvertIntegerKindBadMode pins that a bad mode is reported ahead of a value out of its column's range.
func TestConvertIntegerKindBadMode(t *testing.T) {
	se := &parquet.SchemaElement{Type: parquet.TypePtr(parquet.Type_INT32)}
	got, err := ConvertValue(int64(1<<32+5), se, WithValueMode(ValueMode(99)))
	require.ErrorIs(t, err, ErrUnsupportedValueMode)
	require.Equal(t, int64(1<<32+5), got)
}

func TestInterfaceToParquetTypeWithLogical(t *testing.T) {
	type namedInt32 int32
	type namedInt64 int64
	int32T, int64T, boolT := parquet.TypePtr(parquet.Type_INT32), parquet.TypePtr(parquet.Type_INT64), parquet.TypePtr(parquet.Type_BOOLEAN)
	ct := parquet.ConvertedTypePtr
	dateLT := &parquet.LogicalType{DATE: parquet.NewDateType()}

	testCases := []struct {
		name     string
		value    any
		pT       *parquet.Type
		cT       *parquet.ConvertedType
		lT       *parquet.LogicalType
		expected any
		errMsg   string
	}{
		{name: "int32", value: int32(7), pT: int32T, expected: int32(7)},
		{name: "named int64", value: namedInt64(-7), pT: int64T, expected: int64(-7)},
		{name: "int8 at INT_8", value: int8(-5), pT: int32T, cT: ct(parquet.ConvertedType_INT_8), expected: int32(-5)},
		{name: "int16 above UINT_8", value: kindInt16(300), pT: int32T, cT: ct(parquet.ConvertedType_UINT_8), errMsg: "UINT_8 value 300 is out of range"},
		{name: "int32 above UINT_8", value: int32(256), pT: int32T, cT: ct(parquet.ConvertedType_UINT_8), errMsg: "UINT_8 value 256 is out of range"},
		{name: "int32 below INTEGER(16,true)", value: int32(-40000), pT: int32T, lT: createIntegerLogicalType(16, true), errMsg: "INT_16 value -40000 is out of range"},
		{name: "int64 beyond INT32", value: int64(1<<32 + 5), pT: int32T, errMsg: "INT32 value 4294967301 is out of range"},
		{name: "uint32 beyond unannotated INT32", value: uint32(math.MaxUint32), pT: int32T, errMsg: "INT32 value 4294967295 is out of range"},
		{name: "uint32 at UINT_32", value: uint32(math.MaxUint32), pT: int32T, cT: ct(parquet.ConvertedType_UINT_32), expected: int32(-1)},
		{name: "int64 at INTEGER(32,false)", value: int64(math.MaxUint32), pT: int32T, lT: createIntegerLogicalType(32, false), expected: int32(-1)},
		{name: "int32 pattern at UINT_32", value: int32(-1), pT: int32T, cT: ct(parquet.ConvertedType_UINT_32), expected: int32(-1)},
		{name: "named int32 pattern at UINT_32", value: namedInt32(-1), pT: int32T, cT: ct(parquet.ConvertedType_UINT_32), expected: int32(-1)},
		{name: "int8 negative at UINT_32", value: int8(-1), pT: int32T, cT: ct(parquet.ConvertedType_UINT_32), errMsg: "UINT_32 value -1 is out of range"},
		{name: "int64 negative at INTEGER(32,false)", value: int64(-1), pT: int32T, lT: createIntegerLogicalType(32, false), errMsg: "UINT_32 value -1 is out of range"},
		{name: "int64 above UINT_32", value: int64(math.MaxUint32 + 1), pT: int32T, cT: ct(parquet.ConvertedType_UINT_32), errMsg: "UINT_32 value 4294967296 is out of range"},
		{name: "int64 pattern at UINT_64", value: int64(-1), pT: int64T, cT: ct(parquet.ConvertedType_UINT_64), expected: int64(-1)},
		{name: "named int64 pattern at UINT_64", value: namedInt64(-1), pT: int64T, cT: ct(parquet.ConvertedType_UINT_64), expected: int64(-1)},
		{name: "int32 negative at UINT_64", value: int32(-1), pT: int64T, cT: ct(parquet.ConvertedType_UINT_64), errMsg: "UINT_64 value -1 is out of range"},
		{name: "uint64 beyond unannotated INT64", value: uint64(1<<63 + 1), pT: int64T, errMsg: "INT64 value 9223372036854775809 is out of range"},
		{name: "uint64 at UINT_64", value: uint64(1<<63 + 1), pT: int64T, cT: ct(parquet.ConvertedType_UINT_64), expected: int64(math.MinInt64 + 1)},
		{name: "int32 at DATE over INT_8", value: int32(200), pT: int32T, cT: ct(parquet.ConvertedType_INT_8), lT: dateLT, expected: int32(200)},
		{name: "uint32 at DATE over UINT_32", value: uint32(math.MaxUint32), pT: int32T, cT: ct(parquet.ConvertedType_UINT_32), lT: dateLT, errMsg: "INT32 value 4294967295 is out of range"},
		{name: "narrow annotation on INT64 is not the column's range", value: int64(1000), pT: int64T, cT: ct(parquet.ConvertedType_INT_8), expected: int64(1000)},
		{name: "int", value: int(5), pT: int32T, expected: int32(5)},
		{name: "named int", value: kindInt(5), pT: int64T, expected: int64(5)},
		{name: "int negative at UINT_64", value: int(-1), pT: int64T, cT: ct(parquet.ConvertedType_UINT_64), errMsg: "UINT_64 value -1 is out of range"},
		{name: "uint", value: uint(5), pT: int64T, expected: int64(5)},
		{name: "uint at UINT_32", value: uint(math.MaxUint32), pT: int32T, cT: ct(parquet.ConvertedType_UINT_32), expected: int32(-1)},
		{name: "uintptr", value: uintptr(5), pT: int32T, expected: int32(5)},
		{name: "uintptr above UINT_8", value: uintptr(256), pT: int32T, cT: ct(parquet.ConvertedType_UINT_8), errMsg: "UINT_8 value 256 is out of range"},
		{name: "string", value: "5", pT: int32T, errMsg: "convert string to int32"},
		{name: "other column types are unchanged", value: kindInt16(1), pT: boolT, errMsg: "convert types.kindInt16 to bool"},
		{name: "nil", value: nil, pT: int32T, expected: nil},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := InterfaceToParquetTypeWithLogical(tc.value, tc.pT, tc.cT, tc.lT)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expected, got)
		})
	}
}

// TestPlatformSizedIntegerRange pins that int and uint maximums pass a column's range only where those types are 32 bits wide.
func TestPlatformSizedIntegerRange(t *testing.T) {
	int32T, int64T := parquet.TypePtr(parquet.Type_INT32), parquet.TypePtr(parquet.Type_INT64)
	uint64CT := parquet.ConvertedTypePtr(parquet.ConvertedType_UINT_64)
	maxUint := uint64(math.MaxUint)
	wide := strconv.IntSize == 64

	got, err := InterfaceToParquetTypeWithLogical(int(math.MaxInt), int32T, nil, nil)
	if wide {
		require.EqualError(t, err, "INT32 value 9223372036854775807 is out of range")
	} else {
		require.NoError(t, err)
		require.Equal(t, int32(math.MaxInt32), got)
	}

	got, err = InterfaceToParquetTypeWithLogical(uint(math.MaxUint), int64T, nil, nil)
	if wide {
		require.EqualError(t, err, "INT64 value 18446744073709551615 is out of range")
	} else {
		require.NoError(t, err)
		require.Equal(t, int64(maxUint), got)
	}

	// UINT_64 holds uint's maximum on any platform, as its bit pattern where uint is 64 bits wide.
	got, err = InterfaceToParquetTypeWithLogical(uint(math.MaxUint), int64T, uint64CT, nil)
	require.NoError(t, err)
	require.Equal(t, int64(maxUint), got)

	rendered, err := ConvertValue(int(math.MaxInt), &parquet.SchemaElement{Type: int32T})
	if wide {
		require.ErrorIs(t, err, ErrUnrenderable)
		require.EqualError(t, err, "INT32: value cannot be rendered: value 9223372036854775807 is out of range")
		require.Equal(t, int32(-1), rendered)
	} else {
		require.NoError(t, err)
		require.Equal(t, int(math.MaxInt), rendered)
	}
}

// TestInterfaceToParquetTypeUnsignedPattern pins that, with no annotation to check, an unsigned value is taken as the bit pattern it fits.
func TestInterfaceToParquetTypeUnsignedPattern(t *testing.T) {
	int32T, int64T := parquet.TypePtr(parquet.Type_INT32), parquet.TypePtr(parquet.Type_INT64)

	got, err := InterfaceToParquetType(uint32(math.MaxUint32), int32T)
	require.NoError(t, err)
	require.Equal(t, int32(-1), got)

	got, err = InterfaceToParquetType(uint64(math.MaxUint64), int64T)
	require.NoError(t, err)
	require.Equal(t, int64(-1), got)

	_, err = InterfaceToParquetType(uint64(math.MaxUint32+1), int32T)
	require.EqualError(t, err, "INT32 value 4294967296 is out of range")

	_, err = InterfaceToParquetType(int64(math.MaxUint32), int32T)
	require.EqualError(t, err, "INT32 value 4294967295 is out of range")
}
