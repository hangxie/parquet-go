package types

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/hangxie/parquet-go/v3/parquet"
)

// ConvertIntegerLogicalValue converts value based on INTEGER logical type width/sign.
func ConvertIntegerLogicalValue(val any, pT *parquet.Type, intType *parquet.IntType) any {
	if val == nil || intType == nil {
		return val
	}

	bitWidth := intType.GetBitWidth()
	signed := intType.GetIsSigned()

	// A cast that changes nothing returns val, keeping a named type's own marshaling.
	cast32 := func(v int32) any {
		if signed {
			switch bitWidth {
			case 8:
				return int8(v)
			case 16:
				return int16(v)
			default:
				return val
			}
		}

		switch bitWidth {
		case 8:
			return uint8(v)
		case 16:
			return uint16(v)
		case 32:
			return uint32(v)
		default:
			return uint32(v)
		}
	}

	cast64 := func(v int64) any {
		if signed {
			if bitWidth == 64 {
				return val
			}
			return int32(v)
		}

		if bitWidth == 64 {
			return uint64(v)
		}
		return uint32(v)
	}

	// Built-ins first, so an int64 never reaches the int32 reflection check.
	switch v := val.(type) {
	case int32:
		return cast32(v)
	case int64:
		return cast64(v)
	}
	if v, ok := namedInteger[int32](val); ok {
		return cast32(v)
	}
	if v, ok := namedInteger[int64](val); ok {
		return cast64(v)
	}
	return val
}

// integerLabel names an integer annotation as the schema spells it, declared width and
// all. Built only in the error branches: this runs once per value.
func integerLabel(it *parquet.IntType) string {
	if it.GetIsSigned() {
		return "INT_" + strconv.Itoa(int(it.GetBitWidth()))
	}
	return "UINT_" + strconv.Itoa(int(it.GetBitWidth()))
}

// strToIntegerLogical scans an INTEGER logical value using the annotation's width and
// signedness, inverting ConvertIntegerLogicalValue. Without it an unsigned column falls
// through to the physical INT32/INT64 scan, which rejects every value above the signed
// maximum: exactly the values the read path renders for the upper half of the range.
func strToIntegerLogical(s string, it *parquet.IntType, pT *parquet.Type) (any, bool, error) {
	if pT == nil || (*pT != parquet.Type_INT32 && *pT != parquet.Type_INT64) {
		return nil, false, nil
	}
	physWidth := 32
	if *pT == parquet.Type_INT64 {
		physWidth = 64
	}

	width := int(it.GetBitWidth())
	switch width {
	case 8, 16, 32:
		// The format pins these widths to INT32. On any other column the annotation does
		// not describe the range the column holds, and the read path renders the wider
		// value as it stands, so the physical scan takes it back rather than this
		// rejecting what the reader just emitted.
		if physWidth != 32 {
			return nil, false, nil
		}
	case 64:
		if physWidth != 64 {
			return nil, false, nil
		}
	default:
		// Not a width the format defines; the column decides the range instead.
		width = physWidth
	}

	zero := any(int32(0))
	if physWidth == 64 {
		zero = int64(0)
	}

	// Surrounding whitespace is ordinary in a CSV field, and strToDecimal already drops it
	// before its own strict scan.
	text := strings.TrimSpace(s)

	if it.GetIsSigned() {
		v, err := strconv.ParseInt(text, 10, width)
		if err != nil {
			return zero, true, wrapScanErr(integerLabel(it), s, err)
		}
		if physWidth == 32 {
			return int32(v), true, nil
		}
		return v, true, nil
	}

	v, err := strconv.ParseUint(text, 10, width)
	if err != nil {
		return zero, true, wrapScanErr(integerLabel(it), s, err)
	}
	if physWidth == 32 {
		return int32(uint32(v)), true, nil
	}
	return int64(v), true, nil
}

// Shared, read-only: the write path resolves one per value and must not allocate.
var (
	intType8   = parquet.IntType{BitWidth: 8, IsSigned: true}
	intType16  = parquet.IntType{BitWidth: 16, IsSigned: true}
	intType32  = parquet.IntType{BitWidth: 32, IsSigned: true}
	intType64  = parquet.IntType{BitWidth: 64, IsSigned: true}
	uintType8  = parquet.IntType{BitWidth: 8}
	uintType16 = parquet.IntType{BitWidth: 16}
	uintType32 = parquet.IntType{BitWidth: 32}
	uintType64 = parquet.IntType{BitWidth: 64}
)

// convertedIntegerType maps a legacy integer annotation to the INTEGER type it stands
// for, so both spellings reach one strict reader. nil for any other converted type.
func convertedIntegerType(cT parquet.ConvertedType) *parquet.IntType {
	switch cT {
	case parquet.ConvertedType_INT_8:
		return &intType8
	case parquet.ConvertedType_INT_16:
		return &intType16
	case parquet.ConvertedType_INT_32:
		return &intType32
	case parquet.ConvertedType_INT_64:
		return &intType64
	case parquet.ConvertedType_UINT_8:
		return &uintType8
	case parquet.ConvertedType_UINT_16:
		return &uintType16
	case parquet.ConvertedType_UINT_32:
		return &uintType32
	case parquet.ConvertedType_UINT_64:
		return &uintType64
	}
	return nil
}

// narrowIntegerType returns the annotation when it pins the column to a range narrower
// than its physical type, which raw mode can check too. nil otherwise.
func narrowIntegerType(cT *parquet.ConvertedType, lT *parquet.LogicalType) *parquet.IntType {
	var it *parquet.IntType
	// A logical type hides the converted one, as it does on read.
	switch {
	case lT != nil:
		it = lT.GetINTEGER()
	case cT != nil:
		it = convertedIntegerType(*cT)
	}
	if !isNarrowInteger(it) {
		return nil
	}
	return it
}

// isNarrowInteger reports whether the annotation pins the column to a range narrower than
// the physical type it sits on. Only 8 and 16 are narrower than the INT32 they sit on;
// 32- and 64-bit unsigned carry their upper half as a negative value. Undefined widths,
// such as the 0 and 12 a hand-built schema can hold, are not checked against anything.
func isNarrowInteger(it *parquet.IntType) bool {
	return it != nil && (it.GetBitWidth() == 8 || it.GetBitWidth() == 16)
}

// errNarrowInteger reports a value outside the range a narrower annotation declares, in
// either mode. The rendering it accompanies is the cast the column has always produced:
// uint8(256) is 0, which is the substitution the deprecated path keeps.
func errNarrowInteger(val any, it *parquet.IntType) error {
	if !isNarrowInteger(it) {
		return nil
	}
	if reason := narrowIntegerReason(val, it); reason != "" {
		return errUnrenderable(integerLabel(it), "%s", reason)
	}
	return nil
}

// convertIntegerLogicalValue renders an annotated integer, reporting one the annotation
// cannot hold.
func convertIntegerLogicalValue(val any, pT *parquet.Type, it *parquet.IntType) (any, error) {
	return ConvertIntegerLogicalValue(val, pT, it), errNarrowInteger(val, it)
}

// narrowIntegerReason reports why val does not fit the range its annotation declares, or
// "" when it does. 256 is not a UINT_8 in either mode or either direction, since every
// value one holds fits the physical INT32. The two paths name the annotation themselves:
// a scan reports what it would not store, a rendering what the column could not produce.
func narrowIntegerReason(val any, it *parquet.IntType) string {
	v, ok := valueInt32(val)
	if !ok {
		return ""
	}
	width := int(it.GetBitWidth())
	var minValue, maxValue int64
	if it.GetIsSigned() {
		maxValue = int64(1)<<(width-1) - 1
		minValue = -maxValue - 1
	} else {
		maxValue = int64(1)<<width - 1
	}
	if int64(v) < minValue || int64(v) > maxValue {
		return fmt.Sprintf("value %d is out of range", v)
	}
	return ""
}

// checkNarrowInteger reports a value the scan would not store in the annotated column.
func checkNarrowInteger(val any, it *parquet.IntType) error {
	if reason := narrowIntegerReason(val, it); reason != "" {
		return fmt.Errorf("%s %s", integerLabel(it), reason)
	}
	return nil
}

// isAnnotatedInteger reports whether either annotation fixes the width and signedness.
func isAnnotatedInteger(cT *parquet.ConvertedType, lT *parquet.LogicalType) bool {
	if lT != nil {
		return lT.IsSetINTEGER()
	}
	return cT != nil && convertedIntegerType(*cT) != nil
}
