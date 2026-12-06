// Package annotation reads integer annotations the types and marshal packages must agree on.
package annotation

import "github.com/hangxie/parquet-go/v3/parquet"

// UnsignedWidth reports the width an unsigned integer annotation declares, or 0; a logical type hides the converted one, as on read.
func UnsignedWidth(cT *parquet.ConvertedType, lT *parquet.LogicalType) int {
	if lT != nil {
		if it := lT.GetINTEGER(); it != nil && !it.GetIsSigned() {
			return int(it.GetBitWidth())
		}
		return 0
	}
	if cT == nil {
		return 0
	}
	switch *cT {
	case parquet.ConvertedType_UINT_8:
		return 8
	case parquet.ConvertedType_UINT_16:
		return 16
	case parquet.ConvertedType_UINT_32:
		return 32
	case parquet.ConvertedType_UINT_64:
		return 64
	}
	return 0
}
