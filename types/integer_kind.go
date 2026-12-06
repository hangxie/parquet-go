package types

import (
	"fmt"
	"math"
	"reflect"

	"github.com/hangxie/parquet-go/v3/internal/annotation"
	"github.com/hangxie/parquet-go/v3/parquet"
)

// goInt is a fixed-size Go integer: its value, held as signed or unsigned, and its kind.
type goInt struct {
	i        int64
	u        uint64
	unsigned bool
	kind     reflect.Kind
}

// goInteger reads a fixed-size Go integer, named or not; int, uint and uintptr are refused because their size depends on the platform.
func goInteger(val any) (goInt, bool) {
	switch v := val.(type) {
	case int32:
		return goInt{i: int64(v), kind: reflect.Int32}, true
	case int64:
		return goInt{i: v, kind: reflect.Int64}, true
	}
	rv := reflect.ValueOf(val)
	n := goInt{kind: rv.Kind()}
	switch n.kind {
	case reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n.i = rv.Int()
		return n, true
	case reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n.u, n.unsigned = rv.Uint(), true
		return n, true
	}
	return n, false
}

// storesUnsignedBits reports an unsigned annotation as wide as the physical type, which stores its upper half as negative values.
func storesUnsignedBits(width int, cT *parquet.ConvertedType, lT *parquet.LogicalType) bool {
	return annotation.UnsignedWidth(cT, lT) == width
}

// fits reports whether n has one value in a column width bits wide; only the column's own kind stores an unsigned upper half as negative.
func (n goInt) fits(width int, unsignedBits bool) bool {
	switch {
	case n.unsigned && width == 64:
		return n.u <= math.MaxInt64 || unsignedBits
	case n.unsigned:
		return n.u <= math.MaxInt32 || unsignedBits && n.u <= math.MaxUint32
	case unsignedBits && n.i < 0:
		return n.kind == reflect.Int32 && width == 32 || n.kind == reflect.Int64 && width == 64
	case unsignedBits:
		return width == 64 || n.i <= math.MaxUint32
	}
	return width == 64 || n.i >= math.MinInt32 && n.i <= math.MaxInt32
}

// bits returns n as a 64-bit pattern, which an INT32 column truncates.
func (n goInt) bits() int64 {
	if n.unsigned {
		return int64(n.u)
	}
	return n.i
}

// outOfRange reports n by the value it holds.
func (n goInt) outOfRange() string {
	if n.unsigned {
		return fmt.Sprintf("value %d is out of range", n.u)
	}
	return fmt.Sprintf("value %d is out of range", n.i)
}

// integerColumnLabel names the range a Go integer did not fit: the unsigned annotation's, or the physical type's.
func integerColumnLabel(pT parquet.Type, unsignedColumn bool) string {
	switch {
	case !unsignedColumn:
		return pT.String()
	case pT == parquet.Type_INT32:
		return "UINT_32"
	}
	return "UINT_64"
}

// needsColumnInteger reports a value at an INT32 or INT64 column that is not that column's built-in, kept small so it inlines.
func needsColumnInteger(val any, pT *parquet.Type) bool {
	if pT == nil {
		return false
	}
	switch *pT {
	case parquet.Type_INT32:
		_, ok := val.(int32)
		return !ok
	case parquet.Type_INT64:
		_, ok := val.(int64)
		return !ok
	}
	return false
}

// convertIntegerKind renders a Go integer of another kind as its column's physical value, handing back the caller's where that passes through.
func convertIntegerKind(val any, se *parquet.SchemaElement, cfg ValueConfig) (any, error) {
	physical, replaced, exact, rangeErr := columnInteger(val, se)
	// A bad mode describes the call, so it is reported ahead of anything about the value.
	if !replaced || !cfg.Mode.IsValid() {
		return convertValue(val, se, cfg)
	}
	rendered, err := convertValue(physical, se, cfg)
	if rangeErr != nil {
		err = rangeErr
	}
	// The caller's value comes back only when it is the number stored, so raw output still writes back.
	if exact && rendered == physical {
		rendered = val
	}
	return rendered, err
}

// columnInteger reads a Go integer of another kind as the INT32 or INT64 value its column holds; exact says it is the same number.
func columnInteger(val any, se *parquet.SchemaElement) (physical any, replaced, exact bool, err error) {
	pT, cT, lT := se.GetType(), se.ConvertedType, se.LogicalType
	width, ownKind := 64, reflect.Int64
	if pT == parquet.Type_INT32 {
		width, ownKind = 32, reflect.Int32
	}
	n, ok := goInteger(val)
	if !ok || n.kind == ownKind {
		return val, false, false, nil
	}
	unsignedBits := storesUnsignedBits(width, cT, lT)
	if !n.fits(width, unsignedBits) {
		err = errUnrenderable(integerColumnLabel(pT, unsignedBits), "%s", n.outOfRange())
	}
	exact = n.fits(width, false)
	if width == 32 {
		return int32(n.bits()), true, exact, err
	}
	return n.bits(), true, exact, err
}

// physicalInteger converts a Go integer to its INT32 or INT64 column's value; when not annotated, an unsigned value may be any bit pattern.
func physicalInteger(src any, pT parquet.Type, cT *parquet.ConvertedType, lT *parquet.LogicalType, annotated bool) (any, error) {
	// The column's own built-in is stored as it is, checked only against a narrow annotation.
	switch src.(type) {
	case int32:
		if pT == parquet.Type_INT32 {
			return narrowInteger(src, cT, lT)
		}
	case int64:
		if pT == parquet.Type_INT64 {
			return src, nil
		}
	}
	return otherPhysicalInteger(src, pT, cT, lT, annotated)
}

// narrowInteger refuses an INT32 value outside its column's narrow annotation.
func narrowInteger(src any, cT *parquet.ConvertedType, lT *parquet.LogicalType) (any, error) {
	if cT == nil && lT == nil {
		return src, nil
	}
	if it := narrowIntegerType(cT, lT); it != nil {
		if err := checkNarrowInteger(src, it); err != nil {
			return nil, err
		}
	}
	return src, nil
}

// otherPhysicalInteger is physicalInteger for a value that is not already the column's built-in type.
func otherPhysicalInteger(src any, pT parquet.Type, cT *parquet.ConvertedType, lT *parquet.LogicalType, annotated bool) (any, error) {
	width, goType := 64, "int64"
	if pT == parquet.Type_INT32 {
		width, goType = 32, "int32"
	}
	n, ok := goInteger(src)
	if !ok {
		switch n.kind {
		case reflect.Int, reflect.Uint, reflect.Uintptr:
			return nil, fmt.Errorf("convert %T to %s: its size depends on the platform, use a fixed-size integer type", src, goType)
		}
		return nil, fmt.Errorf("convert %T to %s", src, goType)
	}
	unsignedColumn := annotated && storesUnsignedBits(width, cT, lT)
	if !n.fits(width, unsignedColumn || !annotated && n.unsigned) {
		return nil, fmt.Errorf("%s %s", integerColumnLabel(pT, unsignedColumn), n.outOfRange())
	}
	if width == 64 {
		return n.bits(), nil
	}
	return narrowInteger(int32(n.bits()), cT, lT)
}
