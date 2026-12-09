package reader

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/parquet"
)

func TestByteSliceType(t *testing.T) {
	type row struct {
		Value *[]string
		N     int64
	}
	got := byteSliceType(reflect.TypeFor[row]())
	require.Equal(t, reflect.TypeFor[*[][]byte](), got.Field(0).Type)
	require.Equal(t, reflect.TypeFor[int64](), got.Field(1).Type)
}

func TestDecodeStatisticsMinMaxByteSlices(t *testing.T) {
	pt := parquet.Type_BYTE_ARRAY
	se := &parquet.SchemaElement{Type: &pt}
	stats := &parquet.Statistics{MinValue: []byte{}, MaxValue: []byte{255}}
	r := &ParquetReader{byteSlices: true}
	minimum, maximum, err := r.DecodeStatisticsMinMax(se, stats)
	require.NoError(t, err)
	require.Equal(t, []byte{}, minimum)
	require.Equal(t, []byte{255}, maximum)
	maximum.([]byte)[0] = 0
	require.Equal(t, byte(255), stats.MaxValue[0])
	minimum, maximum, err = r.DecodeStatisticsMinMax(se, nil)
	require.NoError(t, err)
	require.Nil(t, minimum)
	require.Nil(t, maximum)
}
