package writer

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/reader"
	"github.com/hangxie/parquet-go/v3/source"
	"github.com/hangxie/parquet-go/v3/source/buffer"
	"github.com/hangxie/parquet-go/v3/source/writerfile"
)

// TestNaNExcludedFromBounds verifies the Parquet spec rule that min/max statistics must be
// computed from non-NaN values only. A NaN must neither become a bound nor displace one,
// regardless of where it falls in the value sequence, and a column whose non-null values are
// all NaN must carry no bounds at all.
func TestNaNExcludedFromBounds(t *testing.T) {
	type Entry struct {
		Value float32 `parquet:"name=value, type=FLOAT"`
	}

	nan := float32(math.NaN())
	tests := []struct {
		name     string
		values   []float32
		hasStats bool
		min, max float32
	}{
		{name: "nan_first", values: []float32{nan, 1, 2, 3}, hasStats: true, min: 1, max: 3},
		{name: "nan_middle", values: []float32{1, 2, nan, 3}, hasStats: true, min: 1, max: 3},
		{name: "nan_last", values: []float32{1, 2, 3, nan}, hasStats: true, min: 1, max: 3},
		{name: "nan_only", values: []float32{nan, nan}, hasStats: false},
		{name: "nan_with_infinities", values: []float32{nan, float32(math.Inf(1)), float32(math.Inf(-1))}, hasStats: true, min: float32(math.Inf(-1)), max: float32(math.Inf(1))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
			require.NoError(t, err)
			for _, value := range tt.values {
				require.NoError(t, pw.Write(Entry{Value: value}))
			}
			require.NoError(t, pw.WriteStop())

			pr, pf, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
			require.NoError(t, err)
			defer func() { require.NoError(t, pf.Close()) }()

			stats := pr.Footer.RowGroups[0].Columns[0].MetaData.Statistics
			require.NotNil(t, stats)
			if !tt.hasStats {
				require.Nil(t, stats.MinValue)
				require.Nil(t, stats.MaxValue)
				return
			}
			require.Equal(t, tt.min, decodeFloat32Bound(t, stats.MinValue))
			require.Equal(t, tt.max, decodeFloat32Bound(t, stats.MaxValue))
		})
	}
}

func decodeFloat32Bound(t *testing.T, encoded []byte) float32 {
	t.Helper()
	require.Len(t, encoded, 4)
	return math.Float32frombits(binary.LittleEndian.Uint32(encoded))
}

// TestOffsetIndexFirstRowIndex verifies that PageLocation.first_row_index
// advances by the number of rows (repetition-level-0 entries) in each page,
// not by the leaf value count. For a repeated column values > rows, so the
// value-based math would push first_row_index past the row-group row count.
// Pages are row-aligned, so first_row_index must be strictly increasing and
// every indexed page must begin at a row boundary.
func TestOffsetIndexFirstRowIndex(t *testing.T) {
	type ListStruct struct {
		ID     int32   `parquet:"name=id, type=INT32"`
		Values []int32 `parquet:"name=values, type=INT32, repetitiontype=REPEATED"`
	}

	const numRows = 8
	const valuesPerRow = 50

	assertOffsetIndex := func(t *testing.T, pw *ParquetWriter, buf *bytes.Buffer) {
		for i := range numRows {
			values := make([]int32, valuesPerRow)
			for j := range values {
				values[j] = int32(i*valuesPerRow + j)
			}
			require.NoError(t, pw.Write(ListStruct{ID: int32(i), Values: values}))
		}
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(ListStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		require.Equal(t, int64(numRows), pr.GetNumRows())

		// The leaf column "values" carries repeated data; find it and check
		// every page location advertises a row-based first_row_index.
		var checkedMultiPage bool
		for col := range pr.Footer.RowGroups[0].Columns {
			//nolint:staticcheck
			oi, err := pr.ReadOffsetIndex(0, col)
			require.NoError(t, err)
			if oi == nil {
				continue
			}
			prev := int64(-1)
			for _, loc := range oi.PageLocations {
				require.Greater(t, loc.FirstRowIndex, prev)
				require.Less(t, loc.FirstRowIndex, int64(numRows))
				prev = loc.FirstRowIndex
			}
			require.Equal(t, int64(0), oi.PageLocations[0].FirstRowIndex)
			if len(oi.PageLocations) > 1 {
				checkedMultiPage = true
			}
		}
		require.True(t, checkedMultiPage)
	}

	t.Run("v1", func(t *testing.T) {
		pw, buf, err := createTestParquetWriter(new(ListStruct), WithNP(1), WithPageSize(64))
		require.NoError(t, err)
		assertOffsetIndex(t, pw, buf)
	})

	t.Run("v2", func(t *testing.T) {
		pw, buf, err := createTestParquetWriter(new(ListStruct), WithNP(1), WithPageSize(64), WithDataPageVersion(2))
		require.NoError(t, err)
		assertOffsetIndex(t, pw, buf)
	})
}

func TestColumnIndex(t *testing.T) {
	t.Run("raw_fixed_length_bounds", func(t *testing.T) {
		type Entry struct {
			Value string `parquet:"name=value, type=FIXED_LEN_BYTE_ARRAY, length=6"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1), WithBinaryMinMaxTruncateLength(3))
		require.NoError(t, err)
		for _, value := range []string{"aaaaaa", "zzzzzz"} {
			require.NoError(t, pw.Write(Entry{Value: value}))
		}
		require.NoError(t, pw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		defer func() { require.NoError(t, pf.Close()) }()
		pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1)) //nolint:staticcheck
		require.NoError(t, err)
		require.NoError(t, pr.ReadFooter()) //nolint:staticcheck

		chunk := pr.Footer.RowGroups[0].Columns[0]
		require.Equal(t, []byte("aaa"), chunk.MetaData.Statistics.MinValue)
		require.Equal(t, []byte("zz{"), chunk.MetaData.Statistics.MaxValue)
		require.False(t, chunk.MetaData.Statistics.GetIsMinValueExact())
		require.False(t, chunk.MetaData.Statistics.GetIsMaxValueExact())
		index, err := readColumnIndex(pr.PFile, *chunk.ColumnIndexOffset)
		require.NoError(t, err)
		require.Equal(t, [][]byte{[]byte("aaa")}, index.MinValues)
		require.Equal(t, [][]byte{[]byte("zz{")}, index.MaxValues)
	})

	t.Run("annotated_documents_are_not_truncated", func(t *testing.T) {
		type Entry struct {
			Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=JSON"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1), WithBinaryMinMaxTruncateLength(3))
		require.NoError(t, err)
		for _, value := range []string{`{"a":1}`, `{"z":9}`} {
			require.NoError(t, pw.Write(Entry{Value: value}))
		}
		require.NoError(t, pw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		defer func() { require.NoError(t, pf.Close()) }()
		pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1)) //nolint:staticcheck
		require.NoError(t, err)
		require.NoError(t, pr.ReadFooter()) //nolint:staticcheck

		chunk := pr.Footer.RowGroups[0].Columns[0]
		require.Equal(t, []byte(`{"a":1}`), chunk.MetaData.Statistics.MinValue)
		require.Equal(t, []byte(`{"z":9}`), chunk.MetaData.Statistics.MaxValue)
		require.True(t, chunk.MetaData.Statistics.GetIsMinValueExact())
		require.True(t, chunk.MetaData.Statistics.GetIsMaxValueExact())
		index, err := readColumnIndex(pr.PFile, *chunk.ColumnIndexOffset)
		require.NoError(t, err)
		require.Equal(t, [][]byte{[]byte(`{"a":1}`)}, index.MinValues)
		require.Equal(t, [][]byte{[]byte(`{"z":9}`)}, index.MaxValues)
	})

	t.Run("default_binary_bounds_are_not_truncated", func(t *testing.T) {
		type rawEntry struct {
			Value string `parquet:"name=value, type=BYTE_ARRAY"`
		}
		type stringEntry struct {
			Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8"`
		}

		value := strings.Repeat("a", 70)
		tests := []struct {
			name string
			obj  any
			row  any
		}{
			{name: "raw", obj: new(rawEntry), row: rawEntry{Value: value}},
			{name: "utf8", obj: new(stringEntry), row: stringEntry{Value: value}},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				pw, buf, err := createTestParquetWriter(tt.obj, WithNP(1))
				require.NoError(t, err)
				require.NoError(t, pw.Write(tt.row))
				require.NoError(t, pw.WriteStop())

				pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
				defer func() { require.NoError(t, pf.Close()) }()
				pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1)) //nolint:staticcheck
				require.NoError(t, err)
				require.NoError(t, pr.ReadFooter()) //nolint:staticcheck

				chunk := pr.Footer.RowGroups[0].Columns[0]
				require.Equal(t, []byte(value), chunk.MetaData.Statistics.MinValue)
				require.Equal(t, []byte(value), chunk.MetaData.Statistics.MaxValue)
				require.True(t, chunk.MetaData.Statistics.GetIsMinValueExact())
				require.True(t, chunk.MetaData.Statistics.GetIsMaxValueExact())
				index, err := readColumnIndex(pr.PFile, *chunk.ColumnIndexOffset)
				require.NoError(t, err)
				require.Equal(t, [][]byte{[]byte(value)}, index.MinValues)
				require.Equal(t, [][]byte{[]byte(value)}, index.MaxValues)
			})
		}
	})

	t.Run("truncated_binary_bounds", func(t *testing.T) {
		tests := []struct {
			name string
			obj  any
			rows []any
		}{
			{
				name: "plain",
				obj: new(struct {
					Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8"`
				}),
				rows: []any{
					struct {
						Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8"`
					}{Value: "aaaaaa"},
					struct {
						Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8"`
					}{Value: "zzzzzz"},
				},
			},
			{
				name: "dictionary",
				obj: new(struct {
					Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
				}),
				rows: []any{
					struct {
						Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
					}{Value: "aaaaaa"},
					struct {
						Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
					}{Value: "zzzzzz"},
				},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				pw, buf, err := createTestParquetWriter(tt.obj, WithNP(1), WithBinaryMinMaxTruncateLength(3))
				require.NoError(t, err)
				for _, row := range tt.rows {
					require.NoError(t, pw.Write(row))
				}
				require.NoError(t, pw.WriteStop())

				pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
				defer func() { require.NoError(t, pf.Close()) }()
				pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1)) //nolint:staticcheck
				require.NoError(t, err)
				require.NoError(t, pr.ReadFooter()) //nolint:staticcheck

				chunk := pr.Footer.RowGroups[0].Columns[0]
				stats := chunk.MetaData.Statistics
				require.Equal(t, []byte("aaa"), stats.MinValue)
				require.Equal(t, []byte("zz{"), stats.MaxValue)
				require.False(t, stats.GetIsMinValueExact())
				require.False(t, stats.GetIsMaxValueExact())

				index, err := readColumnIndex(pr.PFile, *chunk.ColumnIndexOffset)
				require.NoError(t, err)
				require.Equal(t, [][]byte{[]byte("aaa")}, index.MinValues)
				require.Equal(t, [][]byte{[]byte("zz{")}, index.MaxValues)
			})
		}
	})

	t.Run("raw_overflow_preserves_exact_max_and_index", func(t *testing.T) {
		type Entry struct {
			Value string `parquet:"name=value, type=BYTE_ARRAY"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1), WithBinaryMinMaxTruncateLength(2))
		require.NoError(t, err)
		require.NoError(t, pw.Write(Entry{Value: string([]byte{0xff, 0xff, 0x01})}))
		require.NoError(t, pw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		defer func() { require.NoError(t, pf.Close()) }()
		pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1)) //nolint:staticcheck
		require.NoError(t, err)
		require.NoError(t, pr.ReadFooter()) //nolint:staticcheck

		chunk := pr.Footer.RowGroups[0].Columns[0]
		require.True(t, chunk.IsSetColumnIndexOffset())
		require.Equal(t, []byte{0xff, 0xff}, chunk.MetaData.Statistics.MinValue)
		require.Equal(t, []byte{0xff, 0xff, 0x01}, chunk.MetaData.Statistics.MaxValue)
		require.False(t, chunk.MetaData.Statistics.GetIsMinValueExact())
		require.True(t, chunk.MetaData.Statistics.GetIsMaxValueExact())
		index, err := readColumnIndex(pr.PFile, *chunk.ColumnIndexOffset)
		require.NoError(t, err)
		require.Equal(t, [][]byte{{0xff, 0xff}}, index.MinValues)
		require.Equal(t, [][]byte{{0xff, 0xff, 0x01}}, index.MaxValues)
	})

	t.Run("all_null_counts", func(t *testing.T) {
		type Entry struct {
			X *int64 `parquet:"name=x, type=INT64"`
			Y *int64 `parquet:"name=z, type=INT64"`
		}

		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		pw, err := NewParquetWriter(fw, new(Entry), WithNP(1))
		require.NoError(t, err)

		entries := []Entry{
			{common.ToPtr(int64(0)), nil},
			{common.ToPtr(int64(1)), nil},
			{common.ToPtr(int64(2)), nil},
			{common.ToPtr(int64(3)), nil},
			{common.ToPtr(int64(4)), nil},
			{common.ToPtr(int64(5)), nil},
		}
		for _, entry := range entries {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		defer func() {
			require.NoError(t, pf.Close())
		}()
		//nolint:staticcheck
		pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
		require.Nil(t, err)

		//nolint:staticcheck
		require.Nil(t, pr.ReadFooter())

		require.Equal(t, 1, len(pr.Footer.RowGroups))
		columns := pr.Footer.RowGroups[0].GetColumns()
		require.Equal(t, 2, len(columns))

		// Column x has real values: not a null page, with genuine min/max.
		colIdx, err := readColumnIndex(pr.PFile, *columns[0].ColumnIndexOffset)
		require.NoError(t, err)
		require.Equal(t, true, colIdx.IsSetNullCounts())
		require.Equal(t, []int64{0}, colIdx.GetNullCounts())
		require.Equal(t, []bool{false}, colIdx.GetNullPages())

		// Column z is entirely null: the single page must be flagged as a null
		// page with empty (not bogus) min/max bounds.
		colIdx, err = readColumnIndex(pr.PFile, *columns[1].ColumnIndexOffset)
		require.NoError(t, err)
		require.Equal(t, true, colIdx.IsSetNullCounts())
		require.Equal(t, []int64{6}, colIdx.GetNullCounts())
		require.Equal(t, []bool{true}, colIdx.GetNullPages())
		require.Equal(t, [][]byte{{}}, colIdx.GetMinValues())
		require.Equal(t, [][]byte{{}}, colIdx.GetMaxValues())
	})

	t.Run("all_null_byte_array_page", func(t *testing.T) {
		// Regression for the spec-violating case in issue #327: an all-null
		// BYTE_ARRAY page must set null_pages=true with empty min/max. Otherwise
		// the empty byte-array bound reads as a real min of "", and a
		// predicate-pushdown engine evaluating `col <= ""` would wrongly match
		// this page.
		type Entry struct {
			S *string `parquet:"name=s, type=BYTE_ARRAY, convertedtype=UTF8"`
		}

		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		pw, err := NewParquetWriter(fw, new(Entry), WithNP(1))
		require.NoError(t, err)

		for range 4 {
			require.NoError(t, pw.Write(Entry{S: nil}))
		}
		require.NoError(t, pw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		defer func() {
			require.NoError(t, pf.Close())
		}()
		//nolint:staticcheck
		pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
		require.NoError(t, err)
		//nolint:staticcheck
		require.NoError(t, pr.ReadFooter())

		columns := pr.Footer.RowGroups[0].GetColumns()
		require.Equal(t, 1, len(columns))

		colIdx, err := readColumnIndex(pr.PFile, *columns[0].ColumnIndexOffset)
		require.NoError(t, err)
		require.Equal(t, []bool{true}, colIdx.GetNullPages())
		require.Equal(t, []int64{4}, colIdx.GetNullCounts())
		require.Equal(t, [][]byte{{}}, colIdx.GetMinValues())
		require.Equal(t, [][]byte{{}}, colIdx.GetMaxValues())
	})

	t.Run("null_counts", func(t *testing.T) {
		type Entry struct {
			X *int64 `parquet:"name=x, type=INT64"`
			Y *int64 `parquet:"name=y, type=INT64"`
			Z *int64 `parquet:"name=z, type=INT64, omitstats=true"`
			U int64  `parquet:"name=u, type=INT64"`
			V int64  `parquet:"name=v, type=INT64, omitstats=true"`
		}

		type Expect struct {
			HasColumnIndex  bool
			IsSetNullCounts bool
			NullCounts      []int64
			NullPages       []bool
		}

		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		pw, err := NewParquetWriter(fw, new(Entry), WithNP(1))
		require.NoError(t, err)

		entries := []Entry{
			{common.ToPtr(int64(0)), common.ToPtr(int64(0)), common.ToPtr(int64(0)), 1, 1},
			{nil, common.ToPtr(int64(1)), common.ToPtr(int64(1)), 2, 2},
			{nil, nil, nil, 3, 3},
		}
		for _, entry := range entries {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		defer func() {
			require.NoError(t, pf.Close())
		}()
		//nolint:staticcheck
		pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
		require.Nil(t, err)

		//nolint:staticcheck
		require.Nil(t, pr.ReadFooter())

		require.Equal(t, 1, len(pr.Footer.RowGroups))
		chunks := pr.Footer.RowGroups[0].GetColumns()
		require.Equal(t, 5, len(chunks))

		// Columns z and v use omitstats: their non-null pages have no min/max,
		// so no ColumnIndex may be written for them (empty bounds with
		// null_pages=false would violate the spec). The stats-bearing columns
		// each have a real value per page and so are never null pages.
		expects := []Expect{
			{true, true, []int64{2}, []bool{false}},
			{true, true, []int64{1}, []bool{false}},
			{false, false, nil, nil},
			{true, true, []int64{0}, []bool{false}},
			{false, false, nil, nil},
		}
		for i, chunk := range chunks {
			if !expects[i].HasColumnIndex {
				require.False(t, chunk.IsSetColumnIndexOffset())
				continue
			}
			require.True(t, chunk.IsSetColumnIndexOffset())
			colIdx, err := readColumnIndex(pr.PFile, *chunk.ColumnIndexOffset)
			require.NoError(t, err)
			require.Equal(t, expects[i].IsSetNullCounts, colIdx.IsSetNullCounts())
			require.Equal(t, expects[i].NullCounts, colIdx.GetNullCounts())
			require.Equal(t, expects[i].NullPages, colIdx.GetNullPages())
		}
	})

	t.Run("dict_encoded_column_index_size", func(t *testing.T) {
		// Dict-encoded columns have a dictionary page followed by data pages.
		// ColumnIndex entries must only correspond to data pages, not dictionary pages.
		type Entry struct {
			Val string `parquet:"name=val, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
		}

		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		pw, err := NewParquetWriter(fw, new(Entry), WithNP(1))
		require.NoError(t, err)

		entries := []Entry{
			{Val: "alpha"},
			{Val: "beta"},
			{Val: "alpha"},
		}
		for _, entry := range entries {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		defer func() {
			require.NoError(t, pf.Close())
		}()
		//nolint:staticcheck
		pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
		require.NoError(t, err)
		//nolint:staticcheck
		require.NoError(t, pr.ReadFooter())

		require.Equal(t, 1, len(pr.Footer.RowGroups))
		columns := pr.Footer.RowGroups[0].GetColumns()
		require.Equal(t, 1, len(columns))

		colIdx, err := readColumnIndex(pr.PFile, *columns[0].ColumnIndexOffset)
		require.NoError(t, err)

		// There should be exactly 1 data page, so ColumnIndex arrays should have length 1.
		// A bug would produce length 2 (one phantom entry for the dict page + one for data).
		require.Equal(t, 1, len(colIdx.GetMinValues()))
		require.Equal(t, 1, len(colIdx.GetMaxValues()))
		require.Equal(t, 1, len(colIdx.GetNullPages()))
	})

	t.Run("level_histograms", func(t *testing.T) {
		// Optional field: maxDefinitionLevel=1, maxRepetitionLevel=0
		// X has values [ptr(1), nil, ptr(3)] → defLevels=[1,0,1]
		// Histogram: defLevel 0 → 1, defLevel 1 → 2
		type Entry struct {
			X *int64 `parquet:"name=x, type=INT64"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
		require.NoError(t, err)

		entries := []Entry{
			{common.ToPtr(int64(1))},
			{nil},
			{common.ToPtr(int64(3))},
		}
		for _, entry := range entries {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		defer func() {
			require.NoError(t, pf.Close())
		}()
		//nolint:staticcheck
		pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
		require.NoError(t, err)
		//nolint:staticcheck
		require.NoError(t, pr.ReadFooter())

		columns := pr.Footer.RowGroups[0].GetColumns()
		colIdx, err := readColumnIndex(pr.PFile, *columns[0].ColumnIndexOffset)
		require.NoError(t, err)

		// One page, maxDefLevel=1 → histogram has 2 elements: [count_of_0, count_of_1]
		require.True(t, colIdx.IsSetDefinitionLevelHistograms())
		require.Equal(t, []int64{1, 2}, colIdx.GetDefinitionLevelHistograms())

		// maxRepLevel=0 for non-nested → no repetition histogram
		require.False(t, colIdx.IsSetRepetitionLevelHistograms())
	})

	t.Run("level_histograms_required_field", func(t *testing.T) {
		// Required field: maxDefinitionLevel=0, maxRepetitionLevel=0
		// No histograms should be set since they'd be trivial
		type Entry struct {
			X int64 `parquet:"name=x, type=INT64"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
		require.NoError(t, err)

		require.NoError(t, pw.Write(Entry{X: 42}))
		require.NoError(t, pw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		defer func() {
			require.NoError(t, pf.Close())
		}()
		//nolint:staticcheck
		pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
		require.NoError(t, err)
		//nolint:staticcheck
		require.NoError(t, pr.ReadFooter())

		columns := pr.Footer.RowGroups[0].GetColumns()
		colIdx, err := readColumnIndex(pr.PFile, *columns[0].ColumnIndexOffset)
		require.NoError(t, err)

		// Required field: maxDefLevel=0 → histogram would be trivial [0, values], so none
		require.False(t, colIdx.IsSetDefinitionLevelHistograms())
		require.False(t, colIdx.IsSetRepetitionLevelHistograms())
	})
}

func TestSizeStatistics(t *testing.T) {
	t.Run("byte_array_column", func(t *testing.T) {
		// BYTE_ARRAY column should have unencoded_byte_array_data_bytes set.
		// Values: "ab" (2), "cde" (3), "f" (1) → total = 6 bytes (excludes 4-byte length prefixes)
		type Entry struct {
			S string `parquet:"name=s, type=BYTE_ARRAY, convertedtype=UTF8"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
		require.NoError(t, err)

		require.NoError(t, pw.Write(Entry{S: "ab"}))
		require.NoError(t, pw.Write(Entry{S: "cde"}))
		require.NoError(t, pw.Write(Entry{S: "f"}))
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)
		defer func() {
			require.NoError(t, pf.Close())
		}()

		columns := pr.Footer.RowGroups[0].GetColumns()
		ss := columns[0].MetaData.SizeStatistics
		require.NotNil(t, ss, "SizeStatistics should be set")
		require.True(t, ss.IsSetUnencodedByteArrayDataBytes())
		require.Equal(t, int64(6), ss.GetUnencodedByteArrayDataBytes())
	})

	t.Run("non_byte_array_required", func(t *testing.T) {
		// Required INT64 column: maxDefLevel=0, maxRepLevel=0, not BYTE_ARRAY.
		// SizeStatistics should be nil — nothing to report.
		type Entry struct {
			X int64 `parquet:"name=x, type=INT64"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
		require.NoError(t, err)

		require.NoError(t, pw.Write(Entry{X: 42}))
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)
		defer func() {
			require.NoError(t, pf.Close())
		}()

		columns := pr.Footer.RowGroups[0].GetColumns()
		require.Nil(t, columns[0].MetaData.SizeStatistics)
	})

	t.Run("non_byte_array_optional", func(t *testing.T) {
		// Optional INT64 column: maxDefLevel=1 → has def histogram but no byte array bytes.
		type Entry struct {
			X *int64 `parquet:"name=x, type=INT64"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
		require.NoError(t, err)

		require.NoError(t, pw.Write(Entry{X: common.ToPtr(int64(42))}))
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)
		defer func() {
			require.NoError(t, pf.Close())
		}()

		columns := pr.Footer.RowGroups[0].GetColumns()
		ss := columns[0].MetaData.SizeStatistics
		require.NotNil(t, ss)
		require.False(t, ss.IsSetUnencodedByteArrayDataBytes())
		require.True(t, ss.IsSetDefinitionLevelHistogram())
	})

	t.Run("level_histograms_aggregated", func(t *testing.T) {
		// Optional INT64 field: maxDefLevel=1.
		// Values: [ptr(1), nil, ptr(3)] → defLevels=[1,0,1]
		// Aggregated histogram: [1, 2] (one 0, two 1s)
		type Entry struct {
			X *int64 `parquet:"name=x, type=INT64"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
		require.NoError(t, err)

		require.NoError(t, pw.Write(Entry{X: common.ToPtr(int64(1))}))
		require.NoError(t, pw.Write(Entry{X: nil}))
		require.NoError(t, pw.Write(Entry{X: common.ToPtr(int64(3))}))
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)
		defer func() {
			require.NoError(t, pf.Close())
		}()

		columns := pr.Footer.RowGroups[0].GetColumns()
		ss := columns[0].MetaData.SizeStatistics
		require.NotNil(t, ss)
		require.True(t, ss.IsSetDefinitionLevelHistogram())
		require.Equal(t, []int64{1, 2}, ss.GetDefinitionLevelHistogram())
		// maxRepLevel=0 → no rep histogram
		require.False(t, ss.IsSetRepetitionLevelHistogram())
	})

	t.Run("required_field_no_histograms", func(t *testing.T) {
		// Required INT64 field: maxDefLevel=0, maxRepLevel=0
		type Entry struct {
			X int64 `parquet:"name=x, type=INT64"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
		require.NoError(t, err)

		require.NoError(t, pw.Write(Entry{X: 42}))
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)
		defer func() {
			require.NoError(t, pf.Close())
		}()

		columns := pr.Footer.RowGroups[0].GetColumns()
		ss := columns[0].MetaData.SizeStatistics
		// Both levels are 0 → SizeStatistics should be nil (no useful info)
		require.Nil(t, ss)
	})

	t.Run("nullable_byte_array", func(t *testing.T) {
		// Nullable BYTE_ARRAY: both unencoded bytes and def histogram
		type Entry struct {
			S *string `parquet:"name=s, type=BYTE_ARRAY, convertedtype=UTF8"`
		}

		pw, buf, err := createTestParquetWriter(new(Entry), WithNP(1))
		require.NoError(t, err)

		s1, s2 := "hello", "go"
		require.NoError(t, pw.Write(Entry{S: &s1}))
		require.NoError(t, pw.Write(Entry{S: nil}))
		require.NoError(t, pw.Write(Entry{S: &s2}))
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
		require.NoError(t, err)
		defer func() {
			require.NoError(t, pf.Close())
		}()

		columns := pr.Footer.RowGroups[0].GetColumns()
		ss := columns[0].MetaData.SizeStatistics
		require.NotNil(t, ss)
		// "hello"=5 + "go"=2 = 7
		require.True(t, ss.IsSetUnencodedByteArrayDataBytes())
		require.Equal(t, int64(7), ss.GetUnencodedByteArrayDataBytes())
		// defLevels=[1,0,1] → histogram [1, 2]
		require.True(t, ss.IsSetDefinitionLevelHistogram())
		require.Equal(t, []int64{1, 2}, ss.GetDefinitionLevelHistogram())
	})
}

//nolint:gocognit
func TestDataPageVersion(t *testing.T) {
	type TestStruct struct {
		Name  string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Age   int32  `parquet:"name=age, type=INT32"`
		Score *int64 `parquet:"name=score, type=INT64"`
	}

	t.Run("v2_basic", func(t *testing.T) {
		pw, buf, err := createTestParquetWriter(new(TestStruct), WithNP(1), WithDataPageVersion(2))
		require.NoError(t, err)

		testData := []TestStruct{
			{Name: "Alice", Age: 25, Score: common.ToPtr(int64(100))},
			{Name: "Bob", Age: 30, Score: common.ToPtr(int64(200))},
			{Name: "Charlie", Age: 35, Score: nil},
			{Name: "David", Age: 40, Score: common.ToPtr(int64(400))},
		}

		for _, entry := range testData {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		require.Greater(t, buf.Len(), 0)

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(TestStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		require.Equal(t, int64(4), pr.GetNumRows())

		results := make([]TestStruct, 4)
		//nolint:staticcheck
		require.NoError(t, pr.Read(&results))

		for i := range testData {
			require.Equal(t, testData[i].Name, results[i].Name)
			require.Equal(t, testData[i].Age, results[i].Age)
			if testData[i].Score == nil {
				require.Nil(t, results[i].Score)
			} else {
				require.NotNil(t, results[i].Score)
				require.Equal(t, *testData[i].Score, *results[i].Score)
			}
		}
	})

	t.Run("v2_with_dictionary", func(t *testing.T) {
		type DictStruct struct {
			Category string `parquet:"name=category, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"`
			Value    int32  `parquet:"name=value, type=INT32"`
		}

		pw, buf, err := createTestParquetWriter(new(DictStruct), WithNP(1), WithDataPageVersion(2))
		require.NoError(t, err)

		testData := []DictStruct{
			{Category: "A", Value: 1},
			{Category: "B", Value: 2},
			{Category: "A", Value: 3},
			{Category: "C", Value: 4},
			{Category: "B", Value: 5},
			{Category: "A", Value: 6},
		}

		for _, entry := range testData {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		require.Greater(t, buf.Len(), 0)

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(DictStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		require.Equal(t, int64(6), pr.GetNumRows())

		results := make([]DictStruct, 6)
		//nolint:staticcheck
		require.NoError(t, pr.Read(&results))

		for i := range testData {
			require.Equal(t, testData[i].Category, results[i].Category)
			require.Equal(t, testData[i].Value, results[i].Value)
		}
	})

	t.Run("v1_default_behavior", func(t *testing.T) {
		type SimpleStruct struct {
			Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		}

		pw, buf, err := createTestParquetWriter(new(SimpleStruct), WithNP(1))
		require.NoError(t, err)

		require.Equal(t, int32(1), pw.dataPageVersion)

		testData := []SimpleStruct{
			{Name: "Test1"},
			{Name: "Test2"},
		}

		for _, entry := range testData {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(SimpleStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		require.Equal(t, int64(2), pr.GetNumRows())
	})

	t.Run("version_switching", func(t *testing.T) {
		type ValueStruct struct {
			Value int32 `parquet:"name=value, type=INT32"`
		}

		pw, buf, err := createTestParquetWriter(new(ValueStruct), WithNP(1))
		require.NoError(t, err)

		require.Equal(t, int32(1), pw.dataPageVersion)

		pw.dataPageVersion = 2

		testData := []ValueStruct{
			{Value: 1},
			{Value: 2},
			{Value: 3},
		}

		for _, entry := range testData {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(ValueStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		require.Equal(t, int64(3), pr.GetNumRows())

		results := make([]ValueStruct, 3)
		//nolint:staticcheck
		require.NoError(t, pr.Read(&results))

		for i := range testData {
			require.Equal(t, testData[i].Value, results[i].Value)
		}
	})

	t.Run("v2_page_header_type", func(t *testing.T) {
		type ValueStruct struct {
			Value int32 `parquet:"name=value, type=INT32"`
		}

		pw, buf, err := createTestParquetWriter(new(ValueStruct), WithNP(1), WithDataPageVersion(2))
		require.NoError(t, err)

		for i := 0; i < 100; i++ {
			require.NoError(t, pw.Write(ValueStruct{Value: int32(i)}))
		}
		require.NoError(t, pw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		defer func() { _ = pf.Close() }()

		//nolint:staticcheck
		pr, err := reader.NewParquetReader(pf, new(ValueStruct), reader.WithNP(1))
		require.NoError(t, err)
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		require.Equal(t, int64(100), pr.GetNumRows())

		results := make([]ValueStruct, 100)
		//nolint:staticcheck
		require.NoError(t, pr.Read(&results))

		for i := range results {
			require.Equal(t, int32(i), results[i].Value)
		}
	})

	t.Run("variant_support", func(t *testing.T) {
		type Nested struct {
			Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
			Age  int32  `parquet:"name=age, type=INT32"`
		}
		type MyStruct struct {
			Val any `parquet:"name=val, type=VARIANT, repetitiontype=OPTIONAL"`
		}

		pw, buf, err := createTestParquetWriter(new(MyStruct), WithNP(1))
		require.NoError(t, err)

		records := []MyStruct{
			{Val: Nested{Name: "Alice", Age: 30}},
			{Val: map[string]any{"city": "New York"}},
			{Val: int64(123)},
			{Val: nil},
		}

		for _, rec := range records {
			require.NoError(t, pw.Write(rec))
		}
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(MyStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		res := make([]MyStruct, len(records))
		//nolint:staticcheck
		require.NoError(t, pr.Read(&res))

		for i, rec := range res {
			if i == 3 {
				require.Nil(t, rec.Val)
				continue
			}

			// Value is already decoded to interface{} (map, int64, etc)
			require.NotNil(t, rec.Val)

			switch i {
			case 0:
				obj, ok := rec.Val.(map[string]any)
				require.True(t, ok, "Expected map[string]any for row 0")
				require.Equal(t, "Alice", obj["Name"])
			case 1:
				obj, ok := rec.Val.(map[string]any)
				require.True(t, ok, "Expected map[string]any for row 1")
				require.Equal(t, "New York", obj["city"])
			case 2:
				val, ok := rec.Val.(int64)
				require.True(t, ok, "Expected int64 for row 2")
				require.Equal(t, int64(123), val)
			}
		}
	})

	t.Run("json_writer_variant", func(t *testing.T) {
		jsonSchema := `{"Tag":"name=parquet-go-root","Fields":[{"Tag":"name=val, type=VARIANT, repetitiontype=OPTIONAL"}]}`
		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		jw, err := NewJSONWriter(jsonSchema, fw, WithNP(1))
		require.NoError(t, err)

		records := []string{
			`{"val": {"name": "Alice", "age": 30}}`,
			`{"val": null}`,
		}

		for _, rec := range records {
			require.NoError(t, jw.Write(rec))
		}
		require.NoError(t, jw.WriteStop())

		type MyStruct struct {
			Val any `parquet:"name=val, type=VARIANT, repetitiontype=OPTIONAL"`
		}
		pr, pf, err := createTestParquetReader(buf.Bytes(), new(MyStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		res := make([]MyStruct, 2)
		//nolint:staticcheck
		require.NoError(t, pr.Read(&res))

		require.NotNil(t, res[0].Val)
		// Value is already decoded
		obj, ok := res[0].Val.(map[string]any)
		require.True(t, ok, "Expected map[string]any")
		require.Equal(t, "Alice", obj["name"])

		require.Nil(t, res[1].Val)
	})

	t.Run("plain_dictionary_v2_rejected", func(t *testing.T) {
		type PlainDictStruct struct {
			Field string `parquet:"name=field, type=BYTE_ARRAY, encoding=PLAIN_DICTIONARY"`
		}
		pw, _, err := createTestParquetWriter(new(PlainDictStruct), WithNP(1), WithDataPageVersion(2))
		require.NoError(t, err)

		err = pw.Write(PlainDictStruct{Field: "test"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "PLAIN_DICTIONARY")
		require.Contains(t, err.Error(), "v1")
	})

	t.Run("delta_encoding_v1_rejected", func(t *testing.T) {
		type DeltaStruct struct {
			Field string `parquet:"name=field, type=BYTE_ARRAY, encoding=DELTA_LENGTH_BYTE_ARRAY"`
		}
		pw, _, err := createTestParquetWriter(new(DeltaStruct), WithNP(1))
		require.NoError(t, err)

		// Default is v1
		require.Equal(t, int32(1), pw.dataPageVersion)

		err = pw.Write(DeltaStruct{Field: "test"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "DELTA_LENGTH_BYTE_ARRAY")
		require.Contains(t, err.Error(), "v2")
	})

	t.Run("delta_binary_packed_v1_rejected", func(t *testing.T) {
		type DeltaIntStruct struct {
			Value int32 `parquet:"name=value, type=INT32, encoding=DELTA_BINARY_PACKED"`
		}
		pw, _, err := createTestParquetWriter(new(DeltaIntStruct), WithNP(1))
		require.NoError(t, err)

		// Default is v1
		err = pw.Write(DeltaIntStruct{Value: 123})
		require.Error(t, err)
		require.Contains(t, err.Error(), "DELTA_BINARY_PACKED")
		require.Contains(t, err.Error(), "v2")
	})

	t.Run("validation_only_happens_once", func(t *testing.T) {
		type SimpleStruct struct {
			Value int32 `parquet:"name=value, type=INT32"`
		}
		pw, buf, err := createTestParquetWriter(new(SimpleStruct), WithNP(1))
		require.NoError(t, err)

		// Write multiple records - validation should only happen on first write
		for i := range 100 {
			require.NoError(t, pw.Write(SimpleStruct{Value: int32(i)}))
		}
		require.NoError(t, pw.WriteStop())
		require.Greater(t, buf.Len(), 0)
	})
}

func TestPerColumnCompression(t *testing.T) {
	t.Run("per_column_compression_basic", func(t *testing.T) {
		// Test struct with per-column compression specified
		type TestStruct struct {
			Name  string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, compression=GZIP"`
			Age   int32  `parquet:"name=age, type=INT32, compression=SNAPPY"`
			Score int64  `parquet:"name=score, type=INT64"` // No compression specified - should use file default
		}

		pw, buf, err := createTestParquetWriter(new(TestStruct), WithNP(1), WithCompressionCodec(parquet.CompressionCodec_ZSTD))
		require.NoError(t, err)

		testData := []TestStruct{
			{Name: "Alice", Age: 25, Score: 100},
			{Name: "Bob", Age: 30, Score: 200},
			{Name: "Charlie", Age: 35, Score: 300},
		}

		for _, entry := range testData {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		// Read back and verify
		pr, pf, err := createTestParquetReader(buf.Bytes(), new(TestStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		require.Equal(t, int64(3), pr.GetNumRows())

		results := make([]TestStruct, 3)
		//nolint:staticcheck
		require.NoError(t, pr.Read(&results))

		for i := range testData {
			require.Equal(t, testData[i].Name, results[i].Name)
			require.Equal(t, testData[i].Age, results[i].Age)
			require.Equal(t, testData[i].Score, results[i].Score)
		}

		// Verify compression codecs in metadata
		require.NotNil(t, pr.Footer)
		require.Equal(t, 1, len(pr.Footer.RowGroups))
		columns := pr.Footer.RowGroups[0].GetColumns()
		require.Equal(t, 3, len(columns))

		// Name should use GZIP
		require.Equal(t, parquet.CompressionCodec_GZIP, columns[0].MetaData.GetCodec())
		// Age should use SNAPPY
		require.Equal(t, parquet.CompressionCodec_SNAPPY, columns[1].MetaData.GetCodec())
		// Score should use file default (ZSTD)
		require.Equal(t, parquet.CompressionCodec_ZSTD, columns[2].MetaData.GetCodec())
	})

	t.Run("per_column_compression_with_dictionary", func(t *testing.T) {
		type DictStruct struct {
			Category string `parquet:"name=category, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY, compression=GZIP"`
			Value    int32  `parquet:"name=value, type=INT32, compression=SNAPPY"`
		}

		pw, buf, err := createTestParquetWriter(new(DictStruct), WithNP(1), WithCompressionCodec(parquet.CompressionCodec_ZSTD))
		require.NoError(t, err)

		testData := []DictStruct{
			{Category: "A", Value: 1},
			{Category: "B", Value: 2},
			{Category: "A", Value: 3},
			{Category: "C", Value: 4},
		}

		for _, entry := range testData {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(DictStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		require.Equal(t, int64(4), pr.GetNumRows())

		results := make([]DictStruct, 4)
		//nolint:staticcheck
		require.NoError(t, pr.Read(&results))

		for i := range testData {
			require.Equal(t, testData[i].Category, results[i].Category)
			require.Equal(t, testData[i].Value, results[i].Value)
		}

		// Verify compression codecs
		columns := pr.Footer.RowGroups[0].GetColumns()
		require.Equal(t, parquet.CompressionCodec_GZIP, columns[0].MetaData.GetCodec())
		require.Equal(t, parquet.CompressionCodec_SNAPPY, columns[1].MetaData.GetCodec())
	})

	t.Run("per_column_compression_uncompressed", func(t *testing.T) {
		type TestStruct struct {
			Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, compression=UNCOMPRESSED"`
			Age  int32  `parquet:"name=age, type=INT32"` // Should use file default
		}

		pw, buf, err := createTestParquetWriter(new(TestStruct), WithNP(1), WithCompressionCodec(parquet.CompressionCodec_SNAPPY))
		require.NoError(t, err)

		testData := []TestStruct{
			{Name: "Alice", Age: 25},
			{Name: "Bob", Age: 30},
		}

		for _, entry := range testData {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(TestStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		columns := pr.Footer.RowGroups[0].GetColumns()
		require.Equal(t, parquet.CompressionCodec_UNCOMPRESSED, columns[0].MetaData.GetCodec())
		require.Equal(t, parquet.CompressionCodec_SNAPPY, columns[1].MetaData.GetCodec())
	})

	t.Run("compression_nil_fallback_to_file_default", func(t *testing.T) {
		// When compression tag is not specified (nil), should use file-level compression
		type TestStruct struct {
			ColA string `parquet:"name=col_a, type=BYTE_ARRAY, convertedtype=UTF8"` // No compression tag
			ColB int32  `parquet:"name=col_b, type=INT32"`                          // No compression tag
			ColC int64  `parquet:"name=col_c, type=INT64"`                          // No compression tag
		}

		pw, buf, err := createTestParquetWriter(new(TestStruct), WithNP(1), WithCompressionCodec(parquet.CompressionCodec_GZIP))
		require.NoError(t, err)

		testData := []TestStruct{
			{ColA: "test1", ColB: 1, ColC: 100},
			{ColA: "test2", ColB: 2, ColC: 200},
		}

		for _, entry := range testData {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(TestStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		// All columns should use file-level compression (GZIP)
		columns := pr.Footer.RowGroups[0].GetColumns()
		require.Equal(t, 3, len(columns))
		require.Equal(t, parquet.CompressionCodec_GZIP, columns[0].MetaData.GetCodec(), "ColA should use file default GZIP")
		require.Equal(t, parquet.CompressionCodec_GZIP, columns[1].MetaData.GetCodec(), "ColB should use file default GZIP")
		require.Equal(t, parquet.CompressionCodec_GZIP, columns[2].MetaData.GetCodec(), "ColC should use file default GZIP")

		// Verify data integrity
		results := make([]TestStruct, 2)
		//nolint:staticcheck
		require.NoError(t, pr.Read(&results))
		for i := range testData {
			require.Equal(t, testData[i], results[i])
		}
	})

	t.Run("map_key_value_compression", func(t *testing.T) {
		// Test keycompression and valuecompression for map types
		type TestStruct struct {
			Data map[string]int32 `parquet:"name=data, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, keycompression=GZIP, valuetype=INT32, valuecompression=ZSTD"`
		}

		pw, buf, err := createTestParquetWriter(new(TestStruct), WithNP(1), WithCompressionCodec(parquet.CompressionCodec_SNAPPY))
		require.NoError(t, err)

		testData := []TestStruct{
			{Data: map[string]int32{"a": 1, "b": 2}},
			{Data: map[string]int32{"c": 3}},
		}

		for _, entry := range testData {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(TestStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		// Verify compression codecs - map has key and value columns
		columns := pr.Footer.RowGroups[0].GetColumns()
		require.Equal(t, 2, len(columns))
		// Key should use GZIP
		require.Equal(t, parquet.CompressionCodec_GZIP, columns[0].MetaData.GetCodec(), "map key should use GZIP")
		// Value should use ZSTD
		require.Equal(t, parquet.CompressionCodec_ZSTD, columns[1].MetaData.GetCodec(), "map value should use ZSTD")
	})

	t.Run("list_value_compression", func(t *testing.T) {
		// Test valuecompression for list types
		type TestStruct struct {
			Items []string `parquet:"name=items, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8, valuecompression=GZIP"`
		}

		pw, buf, err := createTestParquetWriter(new(TestStruct), WithNP(1), WithCompressionCodec(parquet.CompressionCodec_SNAPPY))
		require.NoError(t, err)

		testData := []TestStruct{
			{Items: []string{"a", "b", "c"}},
			{Items: []string{"d", "e"}},
		}

		for _, entry := range testData {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(TestStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		// Verify compression codec - list has one element column
		columns := pr.Footer.RowGroups[0].GetColumns()
		require.Equal(t, 1, len(columns))
		// Element should use GZIP
		require.Equal(t, parquet.CompressionCodec_GZIP, columns[0].MetaData.GetCodec(), "list element should use GZIP")
	})

	t.Run("per_column_compression_all_codecs", func(t *testing.T) {
		type TestStruct struct {
			ColA string `parquet:"name=col_a, type=BYTE_ARRAY, convertedtype=UTF8, compression=GZIP"`
			ColB string `parquet:"name=col_b, type=BYTE_ARRAY, convertedtype=UTF8, compression=SNAPPY"`
			ColC string `parquet:"name=col_c, type=BYTE_ARRAY, convertedtype=UTF8, compression=ZSTD"`
			ColD string `parquet:"name=col_d, type=BYTE_ARRAY, convertedtype=UTF8, compression=LZ4_RAW"`
		}

		pw, buf, err := createTestParquetWriter(new(TestStruct), WithNP(1))
		require.NoError(t, err)

		testData := []TestStruct{
			{ColA: "a1", ColB: "b1", ColC: "c1", ColD: "d1"},
			{ColA: "a2", ColB: "b2", ColC: "c2", ColD: "d2"},
		}

		for _, entry := range testData {
			require.NoError(t, pw.Write(entry))
		}
		require.NoError(t, pw.WriteStop())

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(TestStruct), reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pf.Close() }()
		//nolint:staticcheck
		defer func() { _ = pr.ReadStop() }()

		columns := pr.Footer.RowGroups[0].GetColumns()
		require.Equal(t, parquet.CompressionCodec_GZIP, columns[0].MetaData.GetCodec())
		require.Equal(t, parquet.CompressionCodec_SNAPPY, columns[1].MetaData.GetCodec())
		require.Equal(t, parquet.CompressionCodec_ZSTD, columns[2].MetaData.GetCodec())
		require.Equal(t, parquet.CompressionCodec_LZ4_RAW, columns[3].MetaData.GetCodec())

		// Verify data is read correctly
		results := make([]TestStruct, 2)
		//nolint:staticcheck
		require.NoError(t, pr.Read(&results))
		for i := range testData {
			require.Equal(t, testData[i], results[i])
		}
	})
}

func TestWriteCRC_RoundTrip(t *testing.T) {
	type testRecord struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Age  int32  `parquet:"name=age, type=INT32"`
	}

	testCases := []struct {
		name     string
		writeCRC bool
		crcMode  common.CRCMode
	}{
		{
			name:     "crc_enabled_strict_read",
			writeCRC: true,
			crcMode:  common.CRCStrict,
		},
		{
			name:     "crc_enabled_auto_read",
			writeCRC: true,
			crcMode:  common.CRCAuto,
		},
		{
			name:     "crc_disabled_auto_read",
			writeCRC: false,
			crcMode:  common.CRCAuto,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Write
			pw, buf, err := createTestParquetWriter(new(testRecord), WithNP(1), WithWriteCRC(tc.writeCRC))
			require.NoError(t, err)

			for i := range 10 {
				require.NoError(t, pw.Write(testRecord{
					Name: fmt.Sprintf("name_%d", i),
					Age:  int32(20 + i),
				}))
			}
			require.NoError(t, pw.WriteStop())

			// Read
			pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
			//nolint:staticcheck
			pr, err := reader.NewParquetReader(pf, new(testRecord),
				reader.WithNP(1), reader.WithCRCMode(tc.crcMode))
			require.NoError(t, err)

			results := make([]testRecord, 10)
			//nolint:staticcheck
			require.NoError(t, pr.Read(&results))
			//nolint:staticcheck
			require.NoError(t, pr.ReadStop())
			_ = pf.Close()

			require.Len(t, results, 10)
			for i, r := range results {
				require.Equal(t, fmt.Sprintf("name_%d", i), r.Name)
				require.Equal(t, int32(20+i), r.Age)
			}
		})
	}
}

func TestWriteCRC_DictEncoding_RoundTrip(t *testing.T) {
	type testRecord struct {
		Category string `parquet:"name=category, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	}

	// Write with CRC
	pw, buf, err := createTestParquetWriter(new(testRecord), WithNP(1), WithWriteCRC(true))
	require.NoError(t, err)

	for i := range 20 {
		require.NoError(t, pw.Write(testRecord{
			Category: fmt.Sprintf("cat_%d", i%5),
		}))
	}
	require.NoError(t, pw.WriteStop())

	// Read with strict CRC
	pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
	//nolint:staticcheck
	pr, err := reader.NewParquetReader(pf, new(testRecord),
		reader.WithNP(1), reader.WithCRCMode(common.CRCStrict))
	require.NoError(t, err)

	results := make([]testRecord, 20)
	//nolint:staticcheck
	require.NoError(t, pr.Read(&results))
	//nolint:staticcheck
	require.NoError(t, pr.ReadStop())
	_ = pf.Close()

	require.Len(t, results, 20)
	for i, r := range results {
		require.Equal(t, fmt.Sprintf("cat_%d", i%5), r.Category)
	}
}

// TestOmitStats_SerializedMetadata pins what a written file carries for a column tagged
// omitstats, on both encodings and whether or not its pages hold any value at all.
func TestOmitStats_SerializedMetadata(t *testing.T) {
	type row struct {
		Plain  string  `parquet:"name=plain, type=BYTE_ARRAY, convertedtype=UTF8"`
		Text   string  `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8, omitstats=true"`
		Dict   string  `parquet:"name=dict, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY, omitstats=true"`
		AllNil *string `parquet:"name=allnil, type=BYTE_ARRAY, convertedtype=UTF8, omitstats=true"`
		// All null and dictionary encoded: its chunk leads with a dictionary page, and
		// all-null pages keep the bounds that would otherwise leave a column index behind.
		DictNil *string `parquet:"name=dictnil, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY, omitstats=true"`
	}

	var out bytes.Buffer
	pw, err := NewParquetWriterWithContext(context.Background(), writerfile.NewWriterFile(&out), new(row), WithNP(1))
	require.NoError(t, err)
	for i := range 8 {
		value := fmt.Sprintf("value-%d", i)
		require.NoError(t, pw.WriteWithContext(context.Background(), row{Plain: value, Text: value, Dict: "repeated"}))
	}
	require.NoError(t, pw.WriteStopWithContext(context.Background()))

	pr, err := reader.NewParquetColumnReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytes(out.Bytes()), reader.WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStopWithContext(context.Background())) }()

	columns := map[string]*parquet.ColumnChunk{}
	for _, column := range pr.Footer.RowGroups[0].Columns {
		columns[column.MetaData.GetPathInSchema()[0]] = column
	}

	plain := columns["plain"]
	require.NotNil(t, plain.MetaData.Statistics)
	require.NotNil(t, plain.MetaData.SizeStatistics)
	require.NotNil(t, plain.ColumnIndexOffset)

	for _, name := range []string{"text", "dict", "allnil", "dictnil"} {
		column := columns[name]
		require.NotNil(t, column, name)
		require.Nil(t, column.MetaData.Statistics, name)
		require.Nil(t, column.MetaData.SizeStatistics, name)
		require.Nil(t, column.ColumnIndexOffset, name)
		// The offset index is positional rather than statistical, so it stays.
		require.NotNil(t, column.OffsetIndexOffset, name)
	}
}

// TestOffsetIndex_UnencodedByteArrayDataBytes pins the per-page byte totals a reader sizes
// one page's buffer from, rather than assuming the chunk total applies to every page.
func TestOffsetIndex_UnencodedByteArrayDataBytes(t *testing.T) {
	type row struct {
		Text    string `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8"`
		Dict    string `parquet:"name=dict, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
		Num     int64  `parquet:"name=num, type=INT64"`
		Omitted string `parquet:"name=omitted, type=BYTE_ARRAY, convertedtype=UTF8, omitstats=true"`
	}

	// Lengths vary, so a byte counted against the wrong page shows up as a wrong entry
	// instead of cancelling out in the total.
	texts := make([]string, 64)
	for i := range texts {
		texts[i] = strings.Repeat("x", 1+(i*7)%23)
	}

	var out bytes.Buffer
	pw, err := NewParquetWriterWithContext(context.Background(), writerfile.NewWriterFile(&out), new(row),
		WithNP(1), WithPageSize(64), WithCompressionCodec(parquet.CompressionCodec_UNCOMPRESSED))
	require.NoError(t, err)
	for i, text := range texts {
		require.NoError(t, pw.WriteWithContext(context.Background(), row{Text: text, Dict: text, Num: int64(i), Omitted: text}))
	}
	require.NoError(t, pw.WriteStopWithContext(context.Background()))

	pr, err := reader.NewParquetColumnReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytes(out.Bytes()), reader.WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStopWithContext(context.Background())) }()

	columnOf := map[string]int{}
	for i, column := range pr.Footer.RowGroups[0].Columns {
		columnOf[column.MetaData.GetPathInSchema()[0]] = i
	}

	// Each page covers the rows from its own first_row_index up to the next page's, so the
	// values it holds are known and its total can be predicted exactly.
	assertPageTotals := func(t *testing.T, name string) {
		t.Helper()
		index, err := pr.ReadOffsetIndexWithContext(context.Background(), 0, columnOf[name])
		require.NoError(t, err)
		require.Greater(t, len(index.PageLocations), 1, "the test needs more than one page to be worth anything")
		require.Len(t, index.UnencodedByteArrayDataBytes, len(index.PageLocations))

		var total int64
		for i, location := range index.PageLocations {
			end := int64(len(texts))
			if i+1 < len(index.PageLocations) {
				end = index.PageLocations[i+1].FirstRowIndex
			}
			var want int64
			for _, text := range texts[location.FirstRowIndex:end] {
				want += int64(len(text))
			}
			require.Equal(t, want, index.UnencodedByteArrayDataBytes[i], "page %d", i)
			total += want
		}
		// The chunk total is the same measurement summed, so the two must agree.
		chunk := pr.Footer.RowGroups[0].Columns[columnOf[name]]
		require.Equal(t, total, chunk.MetaData.SizeStatistics.GetUnencodedByteArrayDataBytes())
	}

	t.Run("a byte array column carries one total per page", func(t *testing.T) {
		assertPageTotals(t, "text")
	})

	t.Run("a dictionary-encoded column measures its values too", func(t *testing.T) {
		assertPageTotals(t, "dict")
	})

	t.Run("a column of another type carries none", func(t *testing.T) {
		index, err := pr.ReadOffsetIndexWithContext(context.Background(), 0, columnOf["num"])
		require.NoError(t, err)
		require.NotEmpty(t, index.PageLocations)
		require.Nil(t, index.UnencodedByteArrayDataBytes)
	})

	t.Run("omitstats carries none", func(t *testing.T) {
		index, err := pr.ReadOffsetIndexWithContext(context.Background(), 0, columnOf["omitted"])
		require.NoError(t, err)
		require.NotEmpty(t, index.PageLocations, "the offset index itself is positional and stays")
		require.Nil(t, index.UnencodedByteArrayDataBytes)
	})
}

// TestOffsetIndex_UnencodedByteArrayDataBytes_NullPage covers a page holding no bytes at
// all: zero is a measurement and keeps its slot, where an unmeasured page drops the list.
func TestOffsetIndex_UnencodedByteArrayDataBytes_NullPage(t *testing.T) {
	type row struct {
		Text *string `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8"`
	}

	var out bytes.Buffer
	pw, err := NewParquetWriterWithContext(context.Background(), writerfile.NewWriterFile(&out), new(row),
		WithNP(1), WithPageSize(64), WithCompressionCodec(parquet.CompressionCodec_UNCOMPRESSED))
	require.NoError(t, err)
	for i := range 128 {
		value := row{}
		if i < 48 {
			text := strings.Repeat("y", 1+i%17)
			value.Text = &text
		}
		require.NoError(t, pw.WriteWithContext(context.Background(), value))
	}
	require.NoError(t, pw.WriteStopWithContext(context.Background()))

	pr, err := reader.NewParquetColumnReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytes(out.Bytes()), reader.WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStopWithContext(context.Background())) }()

	index, err := pr.ReadOffsetIndexWithContext(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Len(t, index.UnencodedByteArrayDataBytes, len(index.PageLocations))
	require.Contains(t, index.UnencodedByteArrayDataBytes, int64(0), "an all-null page measures zero bytes and keeps its slot")
}

func TestSignedZeroBounds(t *testing.T) {
	type entry struct {
		Float      float32 `parquet:"name=f, type=FLOAT"`
		Double     float64 `parquet:"name=d, type=DOUBLE"`
		Half       string  `parquet:"name=h, type=FIXED_LEN_BYTE_ARRAY, logicaltype=FLOAT16"`
		DictFloat  float32 `parquet:"name=df, type=FLOAT, encoding=RLE_DICTIONARY"`
		DictDouble float64 `parquet:"name=dd, type=DOUBLE, encoding=RLE_DICTIONARY"`
		DictHalf   string  `parquet:"name=dh, type=FIXED_LEN_BYTE_ARRAY, logicaltype=FLOAT16, encoding=RLE_DICTIONARY"`
	}

	negativeZero := math.Copysign(0, -1)
	for _, tc := range []struct {
		name               string
		values             []float64
		minBound, maxBound float64
	}{
		{"positive_zero", []float64{0}, negativeZero, 0},
		{"negative_zero", []float64{negativeZero}, negativeZero, 0},
		{"zero_minimum", []float64{0, 1}, negativeZero, 1},
		{"zero_maximum", []float64{-1, negativeZero}, -1, 0},
	} {
		for _, version := range []int32{1, 2} {
			t.Run(fmt.Sprintf("%s/v%d", tc.name, version), func(t *testing.T) {
				pw, buf, err := createTestParquetWriter(new(entry), WithNP(1), WithDataPageVersion(version))
				require.NoError(t, err)
				for _, value := range tc.values {
					f, half := float32(value), string(float16FromFloat32(float32(value)))
					require.NoError(t, pw.Write(entry{f, value, half, f, value, half}))
				}
				require.NoError(t, pw.WriteStop())
				pr, pf, err := createTestParquetReader(buf.Bytes(), new(entry), reader.WithNP(1))
				require.NoError(t, err)
				defer func() { require.NoError(t, pf.Close()) }()
				defer func() { require.NoError(t, pr.ReadStopWithContext(context.Background())) }()

				columns := pr.Footer.RowGroups[0].Columns
				require.Len(t, columns, 6)
				for i, chunk := range columns {
					t.Run(chunk.MetaData.PathInSchema[0], func(t *testing.T) {
						encoding := parquet.Encoding_PLAIN
						if i >= 3 {
							encoding = parquet.Encoding_RLE_DICTIONARY
						}
						checkSignedZeroColumn(t, buf.Bytes(), pr.PFile, chunk, version, encoding, tc.minBound, tc.maxBound)
					})
				}
			})
		}
	}
}

func checkSignedZeroColumn(t *testing.T, data []byte, pf source.ParquetFileReader, chunk *parquet.ColumnChunk, version int32, encoding parquet.Encoding, wantMin, wantMax float64) {
	t.Helper()
	var minBound, maxBound []byte
	switch chunk.MetaData.Type {
	case parquet.Type_FLOAT:
		minBound = binary.LittleEndian.AppendUint32(nil, math.Float32bits(float32(wantMin)))
		maxBound = binary.LittleEndian.AppendUint32(nil, math.Float32bits(float32(wantMax)))
	case parquet.Type_DOUBLE:
		minBound = binary.LittleEndian.AppendUint64(nil, math.Float64bits(wantMin))
		maxBound = binary.LittleEndian.AppendUint64(nil, math.Float64bits(wantMax))
	case parquet.Type_FIXED_LEN_BYTE_ARRAY:
		minBound = float16FromFloat32(float32(wantMin))
		maxBound = float16FromFloat32(float32(wantMax))
	default:
		t.Fatalf("unexpected physical type %v", chunk.MetaData.Type)
	}
	header, _ := rawPageHeaderAt(t, data, chunk.MetaData.DataPageOffset)
	var pageStats *parquet.Statistics
	if version == 1 {
		require.Equal(t, parquet.PageType_DATA_PAGE, header.Type)
		require.Equal(t, encoding, header.DataPageHeader.Encoding)
		pageStats = header.DataPageHeader.Statistics
	} else {
		require.Equal(t, parquet.PageType_DATA_PAGE_V2, header.Type)
		require.Equal(t, encoding, header.DataPageHeaderV2.Encoding)
		pageStats = header.DataPageHeaderV2.Statistics
	}
	for _, stats := range []*parquet.Statistics{pageStats, chunk.MetaData.Statistics} {
		require.NotNil(t, stats)
		require.Equal(t, minBound, stats.MinValue)
		require.Equal(t, maxBound, stats.MaxValue)
		require.Equal(t, minBound, stats.Min)
		require.Equal(t, maxBound, stats.Max)
		require.Equal(t, common.ToPtr(true), stats.IsMinValueExact)
		require.Equal(t, common.ToPtr(true), stats.IsMaxValueExact)
	}
	require.NotNil(t, chunk.ColumnIndexOffset)
	index, err := readColumnIndex(pf, *chunk.ColumnIndexOffset)
	require.NoError(t, err)
	require.Equal(t, [][]byte{minBound}, index.MinValues)
	require.Equal(t, [][]byte{maxBound}, index.MaxValues)
}

func TestMergePageResultsCountsOnlyEncryptedPages(t *testing.T) {
	pw, _, err := createTestParquetWriter(new(encryptedWriterRecord),
		WithFooterKey([]byte("0123456789abcdef")), WithColumnEncrypted("name"))
	require.NoError(t, err)
	plain, encrypted := pw.SchemaHandler.ValueColumns[0], pw.SchemaHandler.ValueColumns[1]
	pw.mergePageResults([]map[string][]*layout.Page{{encrypted: {layout.NewDataPage()}}})
	remaining := pw.remainingEncryptedDataPages()
	require.Equal(t, maxEncryptedDataPages-1, remaining)

	pw.pagesMapBuf[plain] = make([]*layout.Page, maxEncryptedDataPages)
	pw.mergePageResults([]map[string][]*layout.Page{{plain: {layout.NewDataPage()}}})
	require.Len(t, pw.pagesMapBuf[plain], maxEncryptedDataPages+1)
	require.Equal(t, remaining, pw.remainingEncryptedDataPages())
}
