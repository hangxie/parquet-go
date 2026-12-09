package writer

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/reader"
	"github.com/hangxie/parquet-go/v3/source/buffer"
	"github.com/hangxie/parquet-go/v3/source/writerfile"
)

func float16LE(bits uint16) []byte {
	return float16.FromBits(bits).ToLEBytes()
}

func float16FromFloat32(v float32) []byte {
	return float16.New(v).ToLEBytes()
}

// testSchema is schema for the testint table shared by the broad writer tests.
// FLOAT16 has dedicated round-trip, statistics, and error-path coverage below.
var testSchema = arrow.NewSchema(
	[]arrow.Field{
		{Name: "int8", Type: arrow.PrimitiveTypes.Int8},
		{Name: "int16", Type: arrow.PrimitiveTypes.Int16},
		{Name: "int32", Type: arrow.PrimitiveTypes.Int32},
		{Name: "int64", Type: arrow.PrimitiveTypes.Int64},
		{Name: "uint8", Type: arrow.PrimitiveTypes.Uint8},
		{Name: "uint16", Type: arrow.PrimitiveTypes.Uint16},
		{Name: "uint32", Type: arrow.PrimitiveTypes.Uint32},
		{Name: "uint64", Type: arrow.PrimitiveTypes.Uint64},
		{Name: "float32", Type: arrow.PrimitiveTypes.Float32},
		{Name: "float64", Type: arrow.PrimitiveTypes.Float64},
		{Name: "pt-date32", Type: arrow.PrimitiveTypes.Date32},
		{Name: "pt-date64", Type: arrow.PrimitiveTypes.Date64},
		{Name: "bin", Type: arrow.BinaryTypes.Binary},
		{Name: "str", Type: arrow.BinaryTypes.String},
		{Name: "bool", Type: arrow.FixedWidthTypes.Boolean},
		{Name: "fwt-date32", Type: arrow.FixedWidthTypes.Date32},
		{Name: "fwt-date64", Type: arrow.FixedWidthTypes.Date64},
		{Name: "t32ms", Type: arrow.FixedWidthTypes.Time32ms},
		{Name: "ts-ms", Type: arrow.FixedWidthTypes.Timestamp_ms},
	},
	nil,
)

// testRecord populates the schema testSchema with proper values
func testRecord(mem memory.Allocator) arrow.RecordBatch {
	col1 := func() arrow.Array {
		ib := array.NewInt8Builder(mem)
		defer ib.Release()

		ib.AppendValues([]int8{-1, -2, -3, -4, -5, -6, -7, -8, -9, -10}, nil)
		return ib.NewInt8Array()
	}()
	defer col1.Release()
	col2 := func() arrow.Array {
		ib := array.NewInt16Builder(mem)
		defer ib.Release()

		ib.AppendValues([]int16{
			-11, -12, -13, -14, -15, -16, -17, -18, -19,
			-20,
		}, nil)
		return ib.NewInt16Array()
	}()
	defer col2.Release()
	col3 := func() arrow.Array {
		ib := array.NewInt32Builder(mem)
		defer ib.Release()
		ib.AppendValues([]int32{
			-21, -22, -23, -24, -25, -26, -27, -28, -29,
			-30,
		}, nil)
		return ib.NewInt32Array()
	}()
	defer col3.Release()
	col4 := func() arrow.Array {
		ib := array.NewInt64Builder(mem)
		defer ib.Release()
		ib.AppendValues([]int64{
			-31, -32, -33, -34, -35, -36, -37, -38, -39,
			-40,
		}, nil)
		return ib.NewInt64Array()
	}()
	defer col4.Release()
	col5 := func() arrow.Array {
		ib := array.NewUint8Builder(mem)
		defer ib.Release()
		ib.AppendValues([]uint8{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, nil)
		return ib.NewUint8Array()
	}()
	defer col5.Release()
	col6 := func() arrow.Array {
		ib := array.NewUint16Builder(mem)
		defer ib.Release()
		ib.AppendValues([]uint16{
			11, 12, 13, 14, 15, 16, 17, 18, 19,
			20,
		}, nil)
		return ib.NewUint16Array()
	}()
	defer col6.Release()
	col7 := func() arrow.Array {
		ib := array.NewUint32Builder(mem)
		defer ib.Release()
		ib.AppendValues([]uint32{
			21, 22, 23, 24, 25, 26, 27, 28, 29,
			30,
		}, nil)
		return ib.NewUint32Array()
	}()
	defer col7.Release()
	col8 := func() arrow.Array {
		ib := array.NewUint64Builder(mem)
		defer ib.Release()
		ib.AppendValues([]uint64{
			31, 32, 33, 34, 35, 36, 37, 38, 39,
			40,
		}, nil)
		return ib.NewUint64Array()
	}()
	defer col8.Release()
	col9 := func() arrow.Array {
		ib := array.NewFloat32Builder(mem)
		defer ib.Release()
		ib.AppendValues([]float32{
			1.1, 2.2, 3.3, 4.4, 5.5, 6.6, 7.7,
			8.8, 9.9, 10.10,
		}, nil)
		return ib.NewFloat32Array()
	}()
	defer col9.Release()
	col10 := func() arrow.Array {
		ib := array.NewFloat64Builder(mem)
		defer ib.Release()
		ib.AppendValues([]float64{
			10.1, 12.2, 13.3, 14.4, 15.5, 16.6,
			17.7, 18.8, 19.9, 20.10,
		}, nil)
		return ib.NewFloat64Array()
	}()
	defer col10.Release()
	col11 := func() arrow.Array {
		ib := array.NewDate32Builder(mem)
		defer ib.Release()
		ib.AppendValues([]arrow.Date32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
			nil)
		return ib.NewDate32Array()
	}()
	defer col11.Release()
	col12 := func() arrow.Array {
		ib := array.NewDate64Builder(mem)
		defer ib.Release()
		ib.AppendValues([]arrow.Date64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
			nil)
		return ib.NewDate64Array()
	}()
	defer col12.Release()
	col13 := func() arrow.Array {
		ib := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		defer ib.Release()
		ib.AppendValues([][]byte{
			[]byte("A"), []byte("B"), []byte("C"),
			[]byte("D"), []byte("E"), []byte("F"), []byte("G"),
			[]byte("H"), []byte("I"), []byte("J"),
		}, nil)
		return ib.NewBinaryArray()
	}()
	defer col13.Release()
	col14 := func() arrow.Array {
		ib := array.NewStringBuilder(mem)
		defer ib.Release()
		ib.AppendValues([]string{
			"a", "b", "c", "d", "e", "f", "g",
			"h", "i", "j",
		}, nil)
		return ib.NewStringArray()
	}()
	defer col14.Release()
	col15 := func() arrow.Array {
		ib := array.NewBooleanBuilder(mem)
		defer ib.Release()
		ib.AppendValues([]bool{
			true, false, true, false, true,
			false, true, false, true, false,
		}, nil)
		return ib.NewBooleanArray()
	}()
	defer col15.Release()
	col16 := func() arrow.Array {
		ib := array.NewDate32Builder(mem)
		defer ib.Release()
		ib.AppendValues([]arrow.Date32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
			nil)
		return ib.NewDate32Array()
	}()
	defer col16.Release()
	col17 := func() arrow.Array {
		ib := array.NewDate64Builder(mem)
		defer ib.Release()
		ib.AppendValues([]arrow.Date64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
			nil)
		return ib.NewDate64Array()
	}()
	defer col17.Release()
	col18 := func() arrow.Array {
		dtype := arrow.FixedWidthTypes.Time32ms
		ib := array.NewTime32Builder(mem, dtype.(*arrow.Time32Type))
		defer ib.Release()
		ib.AppendValues([]arrow.Time32{
			arrow.Time32(1), arrow.Time32(2),
			arrow.Time32(3), arrow.Time32(4), arrow.Time32(5),
			arrow.Time32(6), arrow.Time32(7), arrow.Time32(8),
			arrow.Time32(9), arrow.Time32(10),
		}, nil)
		return ib.NewTime32Array()
	}()
	defer col18.Release()
	col19 := func() arrow.Array {
		dtype := arrow.FixedWidthTypes.Timestamp_ms
		ib := array.NewTimestampBuilder(mem, dtype.(*arrow.TimestampType))
		defer ib.Release()
		ib.AppendValues([]arrow.Timestamp{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
			nil)
		return ib.NewTimestampArray()
	}()
	defer col19.Release()
	cols := []arrow.Array{
		col1, col2, col3, col4, col5, col6, col7,
		col8, col9, col10, col11, col12, col13, col14, col15, col16, col17,
		col18, col19,
	}
	return array.NewRecordBatch(testSchema, cols, -1)
}

func TestWriteArrow_EmptyRecord(t *testing.T) {
	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int32},
			{Name: "name", Type: arrow.BinaryTypes.String},
		},
		nil,
	)

	mem := memory.NewGoAllocator()

	// Build empty columns (0 rows)
	col1 := func() arrow.Array {
		ib := array.NewInt32Builder(mem)
		defer ib.Release()
		return ib.NewInt32Array()
	}()
	defer col1.Release()

	col2 := func() arrow.Array {
		sb := array.NewStringBuilder(mem)
		defer sb.Release()
		return sb.NewStringArray()
	}()
	defer col2.Release()

	record := array.NewRecordBatch(schema, []arrow.Array{col1, col2}, 0)

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	aw, err := NewArrowWriter(schema, fw, WithNP(1))
	require.NoError(t, err)

	err = aw.WriteArrow(record)
	require.NoError(t, err)

	err = aw.WriteStop()
	require.NoError(t, err)

	// Verify the file is valid with 0 rows
	pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
	pr, err := reader.NewParquetReaderWithContext(context.Background(), pf, nil, reader.WithNP(1))
	require.NoError(t, err)
	require.Equal(t, int64(0), pr.GetNumRows())
	_ = pr.ReadStopWithContext(context.Background())
	require.NoError(t, pf.Close())
}

func TestArrowWriterFloat16RoundTrip(t *testing.T) {
	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "float16_field", Type: arrow.FixedWidthTypes.Float16, Nullable: true},
		},
		nil,
	)

	mem := memory.NewGoAllocator()
	builder := array.NewFloat16Builder(mem)
	defer builder.Release()
	builder.Append(float16.New(1))
	builder.AppendNull()
	builder.Append(float16.New(-2.5))
	col := builder.NewFloat16Array()
	defer col.Release()

	record := array.NewRecordBatch(schema, []arrow.Array{col}, int64(col.Len()))
	defer record.Release()

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	aw, err := NewArrowWriter(schema, fw, WithNP(1))
	require.NoError(t, err)

	require.NoError(t, aw.WriteArrow(record))
	require.NoError(t, aw.WriteStop())

	rawPF := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
	rawReader := &reader.ParquetReader{PFile: rawPF}
	require.NoError(t, rawReader.ReadFooterWithContext(context.Background()))
	require.Equal(t, "float16_field", rawReader.Footer.Schema[1].GetName())
	require.NoError(t, rawPF.Close())

	pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
	pr, err := reader.NewParquetReaderWithContext(context.Background(), pf, nil, reader.WithNP(1))
	require.NoError(t, err)

	expectedMin := float16FromFloat32(-2.5)
	expectedMax := float16FromFloat32(1)

	float16Element := pr.Footer.Schema[1]
	require.Equal(t, parquet.Type_FIXED_LEN_BYTE_ARRAY, float16Element.GetType())
	require.Equal(t, int32(2), float16Element.GetTypeLength())
	require.NotNil(t, float16Element.LogicalType)
	require.NotNil(t, float16Element.LogicalType.FLOAT16)

	stats := pr.Footer.RowGroups[0].Columns[0].MetaData.Statistics
	require.NotNil(t, stats)
	require.Equal(t, expectedMin, stats.Min)
	require.Equal(t, expectedMax, stats.Max)
	require.Equal(t, expectedMin, stats.MinValue)
	require.Equal(t, expectedMax, stats.MaxValue)
	require.NotNil(t, stats.NullCount)
	require.Equal(t, int64(1), *stats.NullCount)

	columnIndex, err := pr.ReadColumnIndexWithContext(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, [][]byte{expectedMin}, columnIndex.MinValues)
	require.Equal(t, [][]byte{expectedMax}, columnIndex.MaxValues)
	require.Equal(t, []int64{1}, columnIndex.NullCounts)

	rows, err := pr.ReadByNumberWithContext(context.Background(), int(pr.GetNumRows()))
	require.NoError(t, err)
	actual := make([][]any, 0, len(rows))
	for _, row := range rows {
		actual = append(actual, rowToSliceOfValues(row))
	}
	require.Equal(t, [][]any{
		{string(float16FromFloat32(1))},
		{nil},
		{string(float16FromFloat32(-2.5))},
	}, actual)

	require.NoError(t, fw.Close())
	require.NoError(t, pr.ReadStopWithContext(context.Background()))
	require.NoError(t, pf.Close())
}

func TestArrowWriterFloat16TotalOrderStats(t *testing.T) {
	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "fp16", Type: arrow.FixedWidthTypes.Float16, Nullable: false},
		},
		nil,
	)

	mem := memory.NewGoAllocator()
	builder := array.NewFloat16Builder(mem)
	defer builder.Release()
	builder.AppendValues([]float16.Num{
		float16.FromBits(0x0000), // +0
		float16.FromBits(0x8000), // -0
		float16.FromBits(0x7E00), // positive quiet NaN
		float16.FromBits(0xFE00), // negative quiet NaN
		float16.FromBits(0x7C00), // +Inf
		float16.FromBits(0xFC00), // -Inf
		float16.FromBits(0x0001), // positive subnormal
		float16.FromBits(0x8001), // negative subnormal
	}, nil)
	col := builder.NewFloat16Array()
	defer col.Release()

	record := array.NewRecordBatch(schema, []arrow.Array{col}, int64(col.Len()))
	defer record.Release()

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	aw, err := NewArrowWriter(schema, fw, WithNP(1))
	require.NoError(t, err)

	require.NoError(t, aw.WriteArrow(record))
	require.NoError(t, aw.WriteStop())

	pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
	pr, err := reader.NewParquetReaderWithContext(context.Background(), pf, nil, reader.WithNP(1))
	require.NoError(t, err)

	// The FLOAT16 total order places NaN beyond every finite value at both ends, but the
	// spec requires bounds to be computed from non-NaN values only, so the infinities win.
	expectedMin := float16LE(0xFC00)
	expectedMax := float16LE(0x7C00)
	stats := pr.Footer.RowGroups[0].Columns[0].MetaData.Statistics
	require.NotNil(t, stats)
	require.Equal(t, expectedMin, stats.MinValue)
	require.Equal(t, expectedMax, stats.MaxValue)

	columnIndex, err := pr.ReadColumnIndexWithContext(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, [][]byte{expectedMin}, columnIndex.MinValues)
	require.Equal(t, [][]byte{expectedMax}, columnIndex.MaxValues)

	require.NoError(t, fw.Close())
	require.NoError(t, pr.ReadStopWithContext(context.Background()))
	require.NoError(t, pf.Close())
}

func TestArrowWriterFloat16MixedSchema(t *testing.T) {
	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
			{Name: "fp16", Type: arrow.FixedWidthTypes.Float16, Nullable: true},
			{Name: "label", Type: arrow.BinaryTypes.String, Nullable: true},
		},
		nil,
	)

	mem := memory.NewGoAllocator()
	idBuilder := array.NewInt32Builder(mem)
	defer idBuilder.Release()
	idBuilder.AppendValues([]int32{1, 2, 3}, nil)
	idCol := idBuilder.NewInt32Array()
	defer idCol.Release()

	fp16Builder := array.NewFloat16Builder(mem)
	defer fp16Builder.Release()
	fp16Builder.Append(float16.New(1))
	fp16Builder.AppendNull()
	fp16Builder.Append(float16.New(-2))
	fp16Col := fp16Builder.NewFloat16Array()
	defer fp16Col.Release()

	labelBuilder := array.NewStringBuilder(mem)
	defer labelBuilder.Release()
	labelBuilder.Append("one")
	labelBuilder.Append("two")
	labelBuilder.AppendNull()
	labelCol := labelBuilder.NewStringArray()
	defer labelCol.Release()

	record := array.NewRecordBatch(schema, []arrow.Array{idCol, fp16Col, labelCol}, int64(idCol.Len()))
	defer record.Release()

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	aw, err := NewArrowWriter(schema, fw, WithNP(1))
	require.NoError(t, err)

	require.NoError(t, aw.WriteArrow(record))
	require.NoError(t, aw.WriteStop())

	rawPF := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
	rawReader := &reader.ParquetReader{PFile: rawPF}
	require.NoError(t, rawReader.ReadFooterWithContext(context.Background()))
	require.Equal(t, "fp16", rawReader.Footer.Schema[2].GetName())
	require.NoError(t, rawPF.Close())

	pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
	pr, err := reader.NewParquetReaderWithContext(context.Background(), pf, nil, reader.WithNP(1))
	require.NoError(t, err)

	rows, err := pr.ReadByNumberWithContext(context.Background(), int(pr.GetNumRows()))
	require.NoError(t, err)
	actual := make([][]any, 0, len(rows))
	for _, row := range rows {
		actual = append(actual, rowToSliceOfValues(row))
	}
	require.Equal(t, [][]any{
		{int32(1), string(float16FromFloat32(1)), "one"},
		{int32(2), nil, "two"},
		{int32(3), string(float16FromFloat32(-2)), nil},
	}, actual)

	fp16Element := pr.Footer.Schema[2]
	require.Equal(t, parquet.Type_FIXED_LEN_BYTE_ARRAY, fp16Element.GetType())
	require.NotNil(t, fp16Element.LogicalType)
	require.NotNil(t, fp16Element.LogicalType.FLOAT16)

	require.NoError(t, fw.Close())
	require.NoError(t, pr.ReadStopWithContext(context.Background()))
	require.NoError(t, pf.Close())
}

func TestNewArrowWriterFromWriter(t *testing.T) {
	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int32},
		}, nil,
	)

	var buf bytes.Buffer
	aw, err := NewArrowWriterFromWriter(schema, &buf, WithNP(1))
	require.NoError(t, err)
	require.NotNil(t, aw)

	// Verify GZIP compression default
	require.Equal(t, parquet.CompressionCodec_GZIP, aw.compressionType)

	require.NoError(t, aw.WriteStop())
	require.Greater(t, buf.Len(), 4)
}

func TestNewArrowWriterErrors(t *testing.T) {
	t.Run("init_base_error", func(t *testing.T) {
		schema := arrow.NewSchema(
			[]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int32},
			}, nil,
		)

		aw, err := NewArrowWriter(schema, &invalidFileWriter{})
		require.ErrorIs(t, err, errWrite)
		require.Nil(t, aw)
	})

	t.Run("schema_error", func(t *testing.T) {
		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)

		aw, err := NewArrowWriter(nil, fw)
		require.Error(t, err)
		require.Contains(t, err.Error(), "create schema from arrow definition")
		require.Nil(t, aw)
	})
}

func TestWriteArrowErrors(t *testing.T) {
	t.Run("column_conversion_error", func(t *testing.T) {
		schema := arrow.NewSchema(
			[]arrow.Field{
				{Name: "unsupported", Type: arrow.Null},
			}, nil,
		)
		col := array.NewNull(1)
		defer col.Release()
		record := array.NewRecordBatch(schema, []arrow.Array{col}, 1)
		defer record.Release()

		aw := &ArrowWriter{}
		err := aw.WriteArrow(record)
		require.Error(t, err)
		require.Contains(t, err.Error(), "arrow column conversion")
	})

	t.Run("write_row_error", func(t *testing.T) {
		schema := arrow.NewSchema(
			[]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int32},
			}, nil,
		)
		mem := memory.NewGoAllocator()
		builder := array.NewInt32Builder(mem)
		defer builder.Release()
		builder.Append(1)
		col := builder.NewInt32Array()
		defer col.Release()
		record := array.NewRecordBatch(schema, []arrow.Array{col}, 1)
		defer record.Release()

		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		aw, err := NewArrowWriter(schema, fw, WithNP(1))
		require.NoError(t, err)
		aw.stopped = true

		err = aw.WriteArrow(record)
		require.Error(t, err)
		require.Contains(t, err.Error(), "write row")
	})

	t.Run("non_nullable_float16_with_null", func(t *testing.T) {
		schema := arrow.NewSchema(
			[]arrow.Field{
				{Name: "fp16", Type: arrow.FixedWidthTypes.Float16, Nullable: false},
			}, nil,
		)

		mem := memory.NewGoAllocator()
		builder := array.NewFloat16Builder(mem)
		defer builder.Release()
		builder.Append(float16.New(1))
		builder.AppendNull()
		col := builder.NewFloat16Array()
		defer col.Release()
		record := array.NewRecordBatch(schema, []arrow.Array{col}, int64(col.Len()))
		defer record.Release()

		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		aw, err := NewArrowWriter(schema, fw, WithNP(1))
		require.NoError(t, err)

		err = aw.WriteArrow(record)
		require.Error(t, err)
		require.Contains(t, err.Error(), "field with name 'fp16' is marked non-nullable but its column array contains Null value at index 1")
		require.NoError(t, fw.Close())
	})
}

// testNullableSchema is schema for the testing the support for nullability
// across the broad writer fixture. FLOAT16 nullable handling is covered below.
var testNullableSchema = arrow.NewSchema(
	[]arrow.Field{
		{Name: "int8", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
		{Name: "int16", Type: arrow.PrimitiveTypes.Int16, Nullable: true},
		{Name: "int32", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "int64", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "uint8", Type: arrow.PrimitiveTypes.Uint8, Nullable: true},
		{Name: "uint16", Type: arrow.PrimitiveTypes.Uint16, Nullable: true},
		{Name: "uint32", Type: arrow.PrimitiveTypes.Uint32, Nullable: true},
		{Name: "uint64", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
		{Name: "float32", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "float64", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "pt-date32", Type: arrow.PrimitiveTypes.Date32, Nullable: true},
		{Name: "pt-date64", Type: arrow.PrimitiveTypes.Date64, Nullable: true},
		{Name: "bin", Type: arrow.BinaryTypes.Binary, Nullable: true},
		{Name: "str", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "bool", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{
			Name: "fwt-date32", Type: arrow.FixedWidthTypes.Date32,
			Nullable: true,
		},
		{
			Name: "fwt-date64", Type: arrow.FixedWidthTypes.Date64,
			Nullable: true,
		},
		{Name: "t32ms", Type: arrow.FixedWidthTypes.Time32ms, Nullable: true},
		{
			Name: "ts-ms", Type: arrow.FixedWidthTypes.Timestamp_ms,
			Nullable: true,
		},
	},
	nil,
)

// testRecordWithNulls populates the schema testNullableSchema
func testRecordWithNulls(mem memory.Allocator) arrow.RecordBatch {
	col1 := func() arrow.Array {
		ib := array.NewInt8Builder(mem)
		defer ib.Release()
		ib.Append(-1)
		ib.AppendNull()
		ib.Append(-2)
		ib.AppendNull()
		return ib.NewInt8Array()
	}()
	defer col1.Release()
	col2 := func() arrow.Array {
		ib := array.NewInt16Builder(mem)
		defer ib.Release()
		ib.AppendNull()
		ib.Append(-11)
		ib.AppendNull()
		ib.Append(-12)
		return ib.NewInt16Array()
	}()
	defer col2.Release()
	col3 := func() arrow.Array {
		ib := array.NewInt32Builder(mem)
		defer ib.Release()
		ib.Append(-21)
		ib.AppendNull()
		ib.Append(-22)
		ib.AppendNull()
		return ib.NewInt32Array()
	}()
	defer col3.Release()
	col4 := func() arrow.Array {
		ib := array.NewInt64Builder(mem)
		defer ib.Release()
		ib.AppendNull()
		ib.Append(-31)
		ib.AppendNull()
		ib.Append(-32)
		return ib.NewInt64Array()
	}()
	defer col4.Release()
	col5 := func() arrow.Array {
		ib := array.NewUint8Builder(mem)
		defer ib.Release()
		ib.Append(1)
		ib.AppendNull()
		ib.Append(2)
		ib.AppendNull()
		return ib.NewUint8Array()
	}()
	defer col5.Release()
	col6 := func() arrow.Array {
		ib := array.NewUint16Builder(mem)
		defer ib.Release()
		ib.AppendNull()
		ib.Append(11)
		ib.AppendNull()
		ib.Append(12)
		return ib.NewUint16Array()
	}()
	defer col6.Release()
	col7 := func() arrow.Array {
		ib := array.NewUint32Builder(mem)
		defer ib.Release()
		ib.Append(21)
		ib.AppendNull()
		ib.Append(22)
		ib.AppendNull()
		return ib.NewUint32Array()
	}()
	defer col7.Release()
	col8 := func() arrow.Array {
		ib := array.NewUint64Builder(mem)
		defer ib.Release()
		ib.AppendNull()
		ib.Append(31)
		ib.AppendNull()
		ib.Append(32)
		return ib.NewUint64Array()
	}()
	defer col8.Release()
	col9 := func() arrow.Array {
		ib := array.NewFloat32Builder(mem)
		defer ib.Release()
		ib.Append(1.1)
		ib.AppendNull()
		ib.Append(1.2)
		ib.AppendNull()
		return ib.NewFloat32Array()
	}()
	defer col9.Release()
	col10 := func() arrow.Array {
		ib := array.NewFloat64Builder(mem)
		defer ib.Release()
		ib.AppendNull()
		ib.Append(10.1)
		ib.AppendNull()
		ib.Append(10.2)
		return ib.NewFloat64Array()
	}()
	defer col10.Release()
	col11 := func() arrow.Array {
		ib := array.NewDate32Builder(mem)
		defer ib.Release()
		ib.Append(1)
		ib.AppendNull()
		ib.Append(2)
		ib.AppendNull()
		return ib.NewDate32Array()
	}()
	defer col11.Release()
	col12 := func() arrow.Array {
		ib := array.NewDate64Builder(mem)
		defer ib.Release()
		ib.AppendNull()
		ib.Append(1)
		ib.AppendNull()
		ib.Append(2)
		return ib.NewDate64Array()
	}()
	defer col12.Release()
	col13 := func() arrow.Array {
		ib := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		defer ib.Release()
		ib.Append([]byte("A"))
		ib.AppendNull()
		ib.Append([]byte("B"))
		ib.AppendNull()
		return ib.NewBinaryArray()
	}()
	defer col13.Release()
	col14 := func() arrow.Array {
		ib := array.NewStringBuilder(mem)
		defer ib.Release()
		ib.AppendNull()
		ib.Append("a")
		ib.AppendNull()
		ib.Append("b")
		return ib.NewStringArray()
	}()
	defer col14.Release()
	col15 := func() arrow.Array {
		ib := array.NewBooleanBuilder(mem)
		defer ib.Release()
		ib.Append(true)
		ib.AppendNull()
		ib.Append(false)
		ib.AppendNull()
		return ib.NewBooleanArray()
	}()
	defer col15.Release()
	col16 := func() arrow.Array {
		ib := array.NewDate32Builder(mem)
		defer ib.Release()
		ib.AppendNull()
		ib.Append(1)
		ib.AppendNull()
		ib.Append(2)
		return ib.NewDate32Array()
	}()
	defer col16.Release()
	col17 := func() arrow.Array {
		ib := array.NewDate64Builder(mem)
		defer ib.Release()
		ib.Append(1)
		ib.AppendNull()
		ib.Append(2)
		ib.AppendNull()
		return ib.NewDate64Array()
	}()
	defer col17.Release()
	col18 := func() arrow.Array {
		dtype := arrow.FixedWidthTypes.Time32ms
		ib := array.NewTime32Builder(mem, dtype.(*arrow.Time32Type))
		defer ib.Release()
		ib.AppendNull()
		ib.Append(1)
		ib.AppendNull()
		ib.Append(2)
		return ib.NewTime32Array()
	}()
	defer col18.Release()
	col19 := func() arrow.Array {
		dtype := arrow.FixedWidthTypes.Timestamp_ms
		ib := array.NewTimestampBuilder(mem, dtype.(*arrow.TimestampType))
		defer ib.Release()
		ib.Append(1)
		ib.AppendNull()
		ib.Append(2)
		ib.AppendNull()
		return ib.NewTimestampArray()
	}()
	defer col19.Release()
	cols := []arrow.Array{
		col1, col2, col3, col4, col5, col6, col7,
		col8, col9, col10, col11, col12, col13, col14, col15, col16, col17,
		col18, col19,
	}
	return array.NewRecordBatch(testNullableSchema, cols, -1)
}

// TestE2EValid tests the whole cycle of creating a parquet file from arrow
// covering all the currently supported types by using sequential writer
// running a single goroutine.

// TestE2EConcurrentValid tests the whole cycle of creating a parquet file
// from arrow covering all the currently supported types by using a
// concurrent writer running four goroutines

// TestE2NullabilityValid tests the whole cycle of creating a parquet file
// from arrow record which contains Null values covering all the currently
// supported types by using schema in which all fields are marked Nullable.

func rowToSliceOfValues(s any) []any {
	v := reflect.ValueOf(s)
	res := []any{}
	for i := range v.NumField() {
		field := v.Field(i)
		if field.Type().Kind() == reflect.Pointer {
			if field.IsNil() {
				res = append(res, nil)
				continue
			}
			res = append(res, field.Elem().Interface())
		} else {
			res = append(res, field.Interface())
		}
	}
	return res
}

func TestArrowWriter(t *testing.T) {
	expectedTable := "" +
		"{-1 -11 -21 -31 1 11 21 31 1.1 10.1 1 1 A a true 1 1 1 1}" +
		"{-2 -12 -22 -32 2 12 22 32 2.2 12.2 2 2 B b false 2 2 2 2}" +
		"{-3 -13 -23 -33 3 13 23 33 3.3 13.3 3 3 C c true 3 3 3 3}" +
		"{-4 -14 -24 -34 4 14 24 34 4.4 14.4 4 4 D d false 4 4 4 4}" +
		"{-5 -15 -25 -35 5 15 25 35 5.5 15.5 5 5 E e true 5 5 5 5}" +
		"{-6 -16 -26 -36 6 16 26 36 6.6 16.6 6 6 F f false 6 6 6 6}" +
		"{-7 -17 -27 -37 7 17 27 37 7.7 17.7 7 7 G g true 7 7 7 7}" +
		"{-8 -18 -28 -38 8 18 28 38 8.8 18.8 8 8 H h false 8 8 8 8}" +
		"{-9 -19 -29 -39 9 19 29 39 9.9 19.9 9 9 I i true 9 9 9 9}" +
		"{-10 -20 -30 -40 10 20 30 40 10.1 20.1 10 10 J j false 10 10 10 10}"

	t.Run("concurrent", func(t *testing.T) {
		var err error
		ts := testSchema

		buf := new(bytes.Buffer)
		fw := writerfile.NewWriterFile(buf)
		require.Nil(t, err)

		w, err := NewArrowWriter(ts, fw)
		require.Nil(t, err)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		rec := testRecord(mem)
		defer rec.Release()
		err = w.WriteArrow(rec)
		require.Nil(t, err)

		err = w.WriteStop()
		require.Nil(t, err)

		parquetFile := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())

		pr, err := reader.NewParquetReaderWithContext(context.Background(), parquetFile, nil, reader.WithNP(1))
		require.Nil(t, err)

		num := int(pr.GetNumRows())
		res, err := pr.ReadByNumberWithContext(context.Background(), num)
		require.Nil(t, err)

		actualTable := ""
		for _, row := range res {
			actualTable = actualTable + fmt.Sprintf("%v", row)
		}
		require.Equal(t, expectedTable, actualTable)

		err = fw.Close()
		require.Nil(t, err)
		err = pr.ReadStopWithContext(context.Background())
		require.Nil(t, err)
		err = parquetFile.Close()
		require.Nil(t, err)
	})

	t.Run("nullability", func(t *testing.T) {
		var err error
		ts := testNullableSchema

		buf := new(bytes.Buffer)
		fw := writerfile.NewWriterFile(buf)
		require.Nil(t, err)

		w, err := NewArrowWriter(ts, fw, WithNP(1))
		require.Nil(t, err)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		rec := testRecordWithNulls(mem)
		defer rec.Release()
		err = w.WriteArrow(rec)
		require.Nil(t, err)

		err = w.WriteStop()
		require.Nil(t, err)

		parquetFile := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())

		pr, err := reader.NewParquetReaderWithContext(context.Background(), parquetFile, nil, reader.WithNP(1))
		require.Nil(t, err)

		num := int(pr.GetNumRows())
		res, err := pr.ReadByNumberWithContext(context.Background(), num)
		require.Nil(t, err)

		actualTable := [][]any{}
		for _, row := range res {
			actualTable = append(actualTable, rowToSliceOfValues(row))
		}
		expectedNullableTable := [][]any{
			{
				-1, nil, -21, nil, 1, nil, 21, nil, float32(1.1), nil, 1, nil, "A", nil, true,
				nil, 1, nil, 1,
			},

			{
				nil, -11, nil, -31, nil, 11, nil, 31, nil, 10.1, nil, 1, nil, "a",
				nil, 1, nil, 1, nil,
			},

			{
				-2, nil, -22, nil, 2, nil, 22, nil, float32(1.2), nil, 2, nil, "B", nil, false,
				nil, 2, nil, 2,
			},

			{
				nil, -12, nil, -32, nil, 12, nil, 32, nil, 10.2, nil, 2, nil, "b",
				nil, 2, nil, 2, nil,
			},
		}
		require.Equal(t, len(expectedNullableTable), len(actualTable))
		require.Equal(t, len(expectedNullableTable[0]), len(actualTable[0]))
		for i := range expectedNullableTable {
			for j := range expectedNullableTable[i] {
				require.EqualValues(t, expectedNullableTable[i][j], actualTable[i][j],
					"mismatch at: [%d][%d]", i, j)
			}
		}

		err = fw.Close()
		require.Nil(t, err)
		err = pr.ReadStopWithContext(context.Background())
		require.Nil(t, err)
		err = parquetFile.Close()
		require.Nil(t, err)
	})

	t.Run("sequential", func(t *testing.T) {
		var err error
		ts := testSchema

		buf := new(bytes.Buffer)
		fw := writerfile.NewWriterFile(buf)
		require.Nil(t, err)

		w, err := NewArrowWriter(ts, fw, WithNP(1))
		require.Nil(t, err)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		rec := testRecord(mem)
		defer rec.Release()
		err = w.WriteArrow(rec)
		require.Nil(t, err)

		err = w.WriteStop()
		require.Nil(t, err)

		parquetFile := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())

		pr, err := reader.NewParquetReaderWithContext(context.Background(), parquetFile, nil, reader.WithNP(1))
		require.Nil(t, err)

		num := int(pr.GetNumRows())
		res, err := pr.ReadByNumberWithContext(context.Background(), num)
		require.Nil(t, err)

		actualTable := ""
		for _, row := range res {
			actualTable = actualTable + fmt.Sprintf("%v", row)
		}
		require.Equal(t, expectedTable, actualTable)

		err = fw.Close()
		require.Nil(t, err)
		err = pr.ReadStopWithContext(context.Background())
		require.Nil(t, err)
		err = parquetFile.Close()
		require.Nil(t, err)
	})
}

func TestWriteArrowWithoutColumns(t *testing.T) {
	schema := arrow.NewSchema(nil, nil)
	var buf bytes.Buffer
	aw, err := NewArrowWriter(schema, writerfile.NewWriterFile(&buf), WithNP(1))
	require.NoError(t, err)
	for _, numRows := range []int64{3, 0, 2} {
		record := array.NewRecordBatch(schema, nil, numRows)
		require.NoError(t, aw.WriteArrow(record))
		record.Release()
	}
	require.NoError(t, aw.WriteStop())

	pr, err := reader.NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes()), nil, reader.WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStopWithContext(context.Background()) }()
	require.Equal(t, int64(5), pr.GetNumRows())
	rows, err := pr.ReadByNumberWithContext(context.Background(), 10)
	require.NoError(t, err)
	require.Len(t, rows, 5)
}

func TestWriteArrowCopiesStringBuffers(t *testing.T) {
	type record struct {
		S string `parquet:"name=s, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	schema := arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.BinaryTypes.String}}, nil)
	var buf bytes.Buffer
	aw, err := NewArrowWriter(schema, writerfile.NewWriterFile(&buf), WithNP(1))
	require.NoError(t, err)
	// The caller owns the value buffer and reuses it once the batch is released.
	values := []byte("abcdef")
	offsets := arrow.Int32Traits.CastToBytes([]int32{0, 3, 6})
	data := array.NewData(arrow.BinaryTypes.String, 2,
		[]*memory.Buffer{nil, memory.NewBufferBytes(offsets), memory.NewBufferBytes(values)}, nil, 0, 0)
	col := array.NewStringData(data)
	batch := array.NewRecordBatch(schema, []arrow.Array{col}, 2)
	require.NoError(t, aw.WriteArrow(batch))
	batch.Release()
	col.Release()
	data.Release()
	copy(values, "zzzzzz")
	require.NoError(t, aw.WriteStop())

	pr, pf, err := createTestParquetReader(buf.Bytes(), new(record), reader.WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pf.Close() }()
	got := make([]record, 2)
	//nolint:staticcheck
	require.NoError(t, pr.Read(&got))
	require.Equal(t, []record{{"abc"}, {"def"}}, got)
}

func TestArrowWriterFixedSizeBinary(t *testing.T) {
	ctx := t.Context()
	dt := &arrow.FixedSizeBinaryType{ByteWidth: 3}
	s := arrow.NewSchema([]arrow.Field{{Name: "payload", Type: dt, Nullable: true}}, nil)
	builder := array.NewFixedSizeBinaryBuilder(memory.NewGoAllocator(), dt)
	defer builder.Release()
	builder.Append([]byte{0, 255, 1})
	builder.AppendNull()
	col := builder.NewArray()
	defer col.Release()
	batch := array.NewRecordBatch(s, []arrow.Array{col}, 2)
	defer batch.Release()
	var buf bytes.Buffer
	w, err := NewArrowWriterFromWriterWithContext(ctx, s, &buf)
	require.NoError(t, err)
	require.NoError(t, w.WriteArrowWithContext(ctx, batch))
	require.NoError(t, w.WriteStopWithContext(ctx))
	r, err := reader.NewParquetColumnReaderWithContext(ctx, buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes()))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.ReadStopWithContext(ctx)) }()
	require.Equal(t, int32(3), r.Footer.Schema[1].GetTypeLength())
	values, _, _, err := r.ReadColumnByIndexWithContext(ctx, 0, 2)
	require.NoError(t, err)
	require.Equal(t, []any{string([]byte{0, 255, 1}), nil}, values)
}
