package annotation

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/parquet"
)

func TestUnsignedWidth(t *testing.T) {
	ct := parquet.ConvertedTypePtr
	integer := func(width int8, signed bool) *parquet.LogicalType {
		return &parquet.LogicalType{INTEGER: &parquet.IntType{BitWidth: width, IsSigned: signed}}
	}
	testCases := map[string]struct {
		cT   *parquet.ConvertedType
		lT   *parquet.LogicalType
		want int
	}{
		"UINT_8":                      {cT: ct(parquet.ConvertedType_UINT_8), want: 8},
		"UINT_16":                     {cT: ct(parquet.ConvertedType_UINT_16), want: 16},
		"UINT_32":                     {cT: ct(parquet.ConvertedType_UINT_32), want: 32},
		"UINT_64":                     {cT: ct(parquet.ConvertedType_UINT_64), want: 64},
		"INT_32":                      {cT: ct(parquet.ConvertedType_INT_32)},
		"DECIMAL":                     {cT: ct(parquet.ConvertedType_DECIMAL)},
		"INTEGER(32,false)":           {lT: integer(32, false), want: 32},
		"INTEGER(64,true)":            {lT: integer(64, true)},
		"logical wins over converted": {cT: ct(parquet.ConvertedType_UINT_32), lT: integer(32, true)},
		"logical without INTEGER":     {lT: &parquet.LogicalType{DATE: parquet.NewDateType()}},
		"logical DATE over UINT_32":   {cT: ct(parquet.ConvertedType_UINT_32), lT: &parquet.LogicalType{DATE: parquet.NewDateType()}},
		"unannotated":                 {},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, UnsignedWidth(tc.cT, tc.lT))
		})
	}
}
