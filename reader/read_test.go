package reader

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/marshal"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/source"
	"github.com/hangxie/parquet-go/v3/source/buffer"
	"github.com/hangxie/parquet-go/v3/source/writerfile"
	"github.com/hangxie/parquet-go/v3/types"
	"github.com/hangxie/parquet-go/v3/writer"
)

func TestParquetReader_SkipRows(t *testing.T) {
	testCases := map[string]struct {
		skip int64
	}{
		"10":  {10},
		"20":  {20},
		"30":  {30},
		"40":  {40},
		"max": {numRecord},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pr, err := parquetReader()
			require.NoError(t, err)
			err = pr.SkipRows(tc.skip)
			require.NoError(t, err)
			num, err := rowsLeft(pr)
			require.NoError(t, err)
			require.Equal(t, numRecord-tc.skip, num)
		})
	}
}

func TestParquetReader_ReadPartial(t *testing.T) {
	// Create test data with nested structure
	data, err := createNestedParquetData()
	require.NoError(t, err)

	buf := buffer.NewBufferReaderFromBytesNoAlloc(data)
	pr, err := NewParquetReader(buf, new(NestedRecord), WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()

	// First, let's check what paths are available in the schema
	require.NotNil(t, pr.SchemaHandler)
	require.NotEmpty(t, pr.SchemaHandler.IndexMap)

	// Schema paths are available for testing

	// Use any available field path for testing
	var nameField string
	for path := range pr.SchemaHandler.MapIndex {
		if path != common.ParGoRootInName && path != "" {
			nameField = path
			break
		}
	}

	require.NotEmpty(t, nameField)

	var invalidResult []string
	err = pr.ReadPartial(&invalidResult, "nonexistent_field")
	require.Error(t, err)
	require.Contains(t, err.Error(), "path not found")

	require.ErrorContains(t, pr.ReadPartial(nil, nameField), "non-nil pointer to a slice")
}

func TestParquetReader_ReadPartial_SiblingPrefix(t *testing.T) {
	// Reproduces issue #325: reading prefix "name" must not pick up data from
	// the sibling column "name2" whose path shares the same string prefix.
	type siblingInner struct {
		Value int64 `parquet:"name=value, type=INT64"`
	}
	type siblingRecord struct {
		Name  *siblingInner `parquet:"name=name"`
		Name2 *siblingInner `parquet:"name=name2"`
	}

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(fw, new(siblingRecord), writer.WithNP(1))
	require.NoError(t, err)

	const rows = 3
	for i := range int64(rows) {
		//nolint:staticcheck
		require.NoError(t, pw.Write(siblingRecord{
			Name:  &siblingInner{Value: i},
			Name2: &siblingInner{Value: i + 100},
		}))
	}
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop())

	// Run multiple times: before the fix, map iteration order made the sibling
	// column's data win nondeterministically.
	for range 20 {
		br := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		pr, err := NewParquetReader(br, new(siblingRecord), WithNP(1))
		require.NoError(t, err)

		out := make([]siblingInner, rows)
		err = pr.ReadPartial(&out, common.PathToStr([]string{common.ParGoRootExName, "name"}))
		require.NoError(t, err)
		_ = pr.ReadStop()

		for i := range int64(rows) {
			require.Equal(t, i, out[i].Value)
		}
	}
}

func TestParquetReader_ReadPartialByNumber(t *testing.T) {
	// Create test data
	data, err := createNestedParquetData()
	require.NoError(t, err)

	buf := buffer.NewBufferReaderFromBytesNoAlloc(data)
	pr, err := NewParquetReader(buf, new(NestedRecord), WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()

	// Use any available field path for testing
	var nameField string
	for path := range pr.SchemaHandler.MapIndex {
		if path != common.ParGoRootInName && path != "" {
			nameField = path
			break
		}
	}

	// Skip this test if we can't find any field paths
	if nameField == "" {
		t.Skip("No field paths found in schema")
	}

	// Test reading partial by number
	results, err := pr.ReadPartialByNumber(1, nameField)
	require.NoError(t, err)
	require.Len(t, results, 1)
	// Results type depends on the field - could be string, int32, float64, or bool

	// Test reading more records than available
	results, err = pr.ReadPartialByNumber(10, nameField)
	require.NoError(t, err)
	require.LessOrEqual(t, len(results), 2) // We only have 2 records

	// Test reading zero records
	results, err = pr.ReadPartialByNumber(0, nameField)
	require.NoError(t, err)
	require.Empty(t, results)

	// Test with invalid path
	_, err = pr.ReadPartialByNumber(1, "nonexistent_field")
	require.Error(t, err)
	require.Contains(t, err.Error(), "path not found")

	// Test with negative number (should return error)
	_, err = pr.ReadPartialByNumber(-1, nameField)
	require.Error(t, err)
	require.Contains(t, err.Error(), "negative maxReadNumber")
}

type partialTypeRecord struct {
	Small int32  `parquet:"name=small, type=INT32"`
	Big   int64  `parquet:"name=big, type=INT64"`
	Text  string `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func writePartialTypeFile(t *testing.T) []byte {
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriterWithContext(t.Context(), writerfile.NewWriterFile(&buf), new(partialTypeRecord), writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.WriteWithContext(t.Context(), partialTypeRecord{Small: 1, Big: 5000000000, Text: "a"}))
	require.NoError(t, pw.WriteWithContext(t.Context(), partialTypeRecord{Small: 2, Big: -1, Text: "b"}))
	require.NoError(t, pw.WriteStopWithContext(t.Context()))
	return buf.Bytes()
}

func openPartialTypeFile(t *testing.T, data []byte) *ParquetReader {
	pr, err := NewParquetReaderWithContext(t.Context(), buffer.NewBufferReaderFromBytesNoAlloc(data), nil, WithNP(1))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pr.ReadStopWithContext(context.Background())) })
	return pr
}

func partialTypePath(name string) string {
	return common.PathToStr([]string{common.ParGoRootExName, name})
}

func TestParquetReader_ReadPartialByNumber_TypeFollowsPrefix(t *testing.T) {
	data := writePartialTypeFile(t)
	expected := map[string][]any{
		"small": {int32(1), int32(2)},
		"big":   {int64(5000000000), int64(-1)},
		"text":  {"a", "b"},
	}
	// Each prefix is read once per reader because a read advances its columns.
	testCases := map[string][]string{
		"int64-after-int32":  {"small", "big"},
		"string-after-int32": {"small", "text"},
		"three-prefixes":     {"small", "big", "text"},
		"numbers-after-text": {"text", "big", "small"},
	}

	for name, prefixes := range testCases {
		t.Run(name, func(t *testing.T) {
			pr := openPartialTypeFile(t, data)
			for _, prefix := range prefixes {
				got, err := pr.ReadPartialByNumberWithContext(t.Context(), 2, partialTypePath(prefix))
				require.NoError(t, err)
				require.Equal(t, expected[prefix], got)
				require.Equal(t, reflect.TypeOf(expected[prefix][0]), pr.ObjPartialType)
			}
		})
	}
}

func TestParquetReader_ReadPartial_NamedType(t *testing.T) {
	type customerID int64
	pr := openPartialTypeFile(t, writePartialTypeFile(t))

	ids := make([]customerID, 10)
	require.NoError(t, pr.ReadPartialWithContext(t.Context(), &ids, partialTypePath("big")))
	require.Equal(t, []customerID{5000000000, -1}, ids)
}

func TestParquetReader_ReadByNumber_Negative(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()

	_, err = pr.ReadByNumber(-1)
	require.Error(t, err)
	require.Contains(t, err.Error(), "negative maxReadNumber")
}

func TestParquetReader_ReadStop(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)

	// Ensure column buffers are initialized
	require.NotNil(t, pr.ColumnBuffers)
	require.NotEmpty(t, pr.ColumnBuffers)

	// Call ReadStop - should succeed
	err = pr.ReadStop()
	require.NoError(t, err)

	// Calling again should be safe (files already closed)
	_ = pr.ReadStop()
	// May return error because files are already closed, but shouldn't panic
	// We don't assert on error here as behavior may vary

	// Test ReadStop with nil column buffers
	pr2, err := parquetReader()
	require.NoError(t, err)
	pr2.ColumnBuffers = nil
	err = pr2.ReadStop()
	require.NoError(t, err) // Should not error with nil buffers

	// Test ReadStop with empty column buffers
	pr3, err := parquetReader()
	require.NoError(t, err)
	pr3.ColumnBuffers = make(map[string]*ColumnBufferType)
	err = pr3.ReadStop()
	require.NoError(t, err) // Should not error with empty buffers
}

func TestParquetReader_Reset(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()

	// Read first 10 records
	records1 := make([]Record, 10)
	err = pr.Read(&records1)
	require.NoError(t, err)
	require.Len(t, records1, 10)

	// Verify first batch
	for i := range 10 {
		require.Equal(t, strconv.FormatInt(int64(i), 10), records1[i].Str1)
		require.Equal(t, int64(i), records1[i].Int1)
	}

	// Read next 10 records
	records2 := make([]Record, 10)
	err = pr.Read(&records2)
	require.NoError(t, err)
	require.Len(t, records2, 10)

	// Verify second batch (should be records 10-19)
	for i := range 10 {
		require.Equal(t, strconv.FormatInt(int64(i+10), 10), records2[i].Str1)
		require.Equal(t, int64(i+10), records2[i].Int1)
	}

	// Reset the reader
	err = pr.Reset()
	require.NoError(t, err)

	// Read first 10 records again after reset
	records3 := make([]Record, 10)
	err = pr.Read(&records3)
	require.NoError(t, err)
	require.Len(t, records3, 10)

	// Verify we're back at the beginning
	for i := range 10 {
		require.Equal(t, strconv.FormatInt(int64(i), 10), records3[i].Str1)
		require.Equal(t, int64(i), records3[i].Int1)
	}

	// Verify records match the first batch
	require.Equal(t, records1, records3)
}

func TestParquetReader_Reset_MultipleResets(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()

	// Read and reset multiple times
	for iteration := range 3 {
		t.Logf("Iteration %d", iteration)

		// Read first 5 records
		records := make([]Record, 5)
		err = pr.Read(&records)
		require.NoError(t, err)
		require.Len(t, records, 5)

		// Verify we always get the same first 5 records
		for i := range 5 {
			require.Equal(t, strconv.FormatInt(int64(i), 10), records[i].Str1)
			require.Equal(t, int64(i), records[i].Int1)
		}

		// Reset for next iteration
		if iteration < 2 { // Don't reset after last iteration
			err = pr.Reset()
			require.NoError(t, err)
		}
	}
}

type rtInner struct {
	A int32  `parquet:"name=a, type=INT32"`
	B string `parquet:"name=b, type=BYTE_ARRAY, convertedtype=UTF8"`
}

type rtComplexRow struct {
	ID       int64            `parquet:"name=id, type=INT64, compression=SNAPPY"`
	Name     string           `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, compression=SNAPPY"`
	Score    *float64         `parquet:"name=score, type=DOUBLE, repetitiontype=OPTIONAL, compression=SNAPPY"`
	Flag     bool             `parquet:"name=flag, type=BOOLEAN"`
	Tags     []string         `parquet:"name=tags, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8, valuecompression=SNAPPY"`
	Scores   map[string]int32 `parquet:"name=scores, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	Repeated []int32          `parquet:"name=repeated, type=INT32, repetitiontype=REPEATED"`
	Nested   rtInner          `parquet:"name=nested, type=STRUCT"`
	Children []rtInner        `parquet:"name=children, type=LIST, valuetype=STRUCT"`
}

func roundTripComplexRows(t *testing.T, dataPageVersion int32) []rtComplexRow {
	t.Helper()
	score := 9.5
	in := []rtComplexRow{
		{
			ID: 1, Name: "alice", Score: &score, Flag: true,
			Tags:     []string{"x", "y"},
			Scores:   map[string]int32{"math": 90},
			Repeated: []int32{1, 2, 3},
			Nested:   rtInner{A: 7, B: "inner"},
			Children: []rtInner{{A: 1, B: "c1"}, {A: 2, B: "c2"}},
		},
		{
			ID: 2, Name: "bob", Score: nil, Flag: false,
			Tags:     []string{},
			Scores:   map[string]int32{"sci": 80, "art": 70},
			Repeated: []int32{},
			Nested:   rtInner{A: 0, B: ""},
			Children: []rtInner{},
		},
	}

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	opts := []writer.WriterOption{writer.WithNP(1)}
	if dataPageVersion == 2 {
		opts = append(opts, writer.WithDataPageVersion(2))
	}
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(fw, new(rtComplexRow), opts...)
	require.NoError(t, err)
	for _, r := range in {
		//nolint:staticcheck
		require.NoError(t, pw.Write(r))
	}
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop())

	fr := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
	pr, err := NewParquetReader(fr, new(rtComplexRow), WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop()) }()

	out := make([]rtComplexRow, len(in))
	require.NoError(t, pr.Read(&out))
	return out
}

func TestRoundTrip_ComplexNested_V1(t *testing.T) {
	out := roundTripComplexRows(t, 1)
	require.Len(t, out, 2)
	require.Equal(t, int64(1), out[0].ID)
	require.Equal(t, "alice", out[0].Name)
	require.NotNil(t, out[0].Score)
	require.InDelta(t, 9.5, *out[0].Score, 1e-9)
	require.Equal(t, []string{"x", "y"}, out[0].Tags)
	require.Equal(t, map[string]int32{"math": 90}, out[0].Scores)
	require.Equal(t, []int32{1, 2, 3}, out[0].Repeated)
	require.Equal(t, rtInner{A: 7, B: "inner"}, out[0].Nested)
	require.Equal(t, []rtInner{{A: 1, B: "c1"}, {A: 2, B: "c2"}}, out[0].Children)

	require.Equal(t, "bob", out[1].Name)
	require.Nil(t, out[1].Score)
	require.Equal(t, map[string]int32{"sci": 80, "art": 70}, out[1].Scores)
}

func TestRoundTrip_ComplexNested_V2(t *testing.T) {
	out := roundTripComplexRows(t, 2)
	require.Len(t, out, 2)
	require.Equal(t, "alice", out[0].Name)
	require.Equal(t, []string{"x", "y"}, out[0].Tags)
	require.Equal(t, []rtInner{{A: 1, B: "c1"}, {A: 2, B: "c2"}}, out[0].Children)
	require.Nil(t, out[1].Score)
}

func TestReadUnknownLogicalType(t *testing.T) {
	type Row struct {
		Name    string `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING"`
		NullCol *int32 `parquet:"name=null_col, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL"`
	}

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(fw, new(Row), writer.WithNP(1))
	require.NoError(t, err)
	//nolint:staticcheck
	require.NoError(t, pw.Write(Row{Name: "foo", NullCol: nil}))
	//nolint:staticcheck
	require.NoError(t, pw.Write(Row{Name: "bar", NullCol: nil}))
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop())

	fr := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
	pr, err := NewParquetReader(fr, new(Row), WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop()) }()

	rows := make([]Row, 2)
	require.NoError(t, pr.Read(&rows))
	require.Equal(t, "foo", rows[0].Name)
	require.Nil(t, rows[0].NullCol)
	require.Equal(t, "bar", rows[1].Name)
	require.Nil(t, rows[1].NullCol)
}

// TestReadUnknownLogicalType_LooseRead verifies that a malformed parquet file
// whose UNKNOWN column contains a non-null INT32 value is read back as-is
// rather than being forced to nil.
func TestReadUnknownLogicalType_LooseRead(t *testing.T) {
	// Write with a plain OPTIONAL INT32 (no UNKNOWN) so the writer accepts a non-nil value.
	type WriterRow struct {
		Name    string `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING"`
		NullCol *int32 `parquet:"name=null_col, type=INT32, repetitiontype=OPTIONAL"`
	}

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(fw, new(WriterRow), writer.WithNP(1))
	require.NoError(t, err)
	val := int32(42)
	//nolint:staticcheck
	require.NoError(t, pw.Write(WriterRow{Name: "foo", NullCol: &val}))
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop())

	// Patch the footer: mark null_col as UNKNOWN logical type.
	patched, err := patchSchemaElementUnknown(buf.Bytes(), "null_col")
	require.NoError(t, err)

	// Read back via a struct that declares null_col as UNKNOWN — the non-nil value must survive.
	type ReaderRow struct {
		Name    string `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING"`
		NullCol *int32 `parquet:"name=null_col, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL"`
	}

	fr := buffer.NewBufferReaderFromBytesNoAlloc(patched)
	pr, err := NewParquetReader(fr, new(ReaderRow), WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop()) }()

	rows := make([]ReaderRow, 1)
	require.NoError(t, pr.Read(&rows))
	require.Equal(t, "foo", rows[0].Name)
	require.NotNil(t, rows[0].NullCol)
	require.Equal(t, int32(42), *rows[0].NullCol)
}

// patchSchemaElementUnknown rewrites the Thrift footer of a parquet byte slice,
// setting LogicalType.UNKNOWN on the schema element named columnName.
func patchSchemaElementUnknown(data []byte, columnName string) ([]byte, error) {
	if len(data) < 12 {
		return nil, fmt.Errorf("data too short to be a parquet file")
	}
	// Footer length sits at data[len-8:len-4]; trailing magic is data[len-4:].
	footerLen := int(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	footerStart := len(data) - 8 - footerLen
	if footerStart < 4 {
		return nil, fmt.Errorf("computed footer start %d is out of range", footerStart)
	}

	// Decode footer.
	footerBytes := data[footerStart : len(data)-8]
	footer := parquet.NewFileMetaData()
	proto := thrift.NewTCompactProtocolConf(
		thrift.NewTBufferedTransport(thrift.NewStreamTransportR(bytes.NewReader(footerBytes)), len(footerBytes)),
		&thrift.TConfiguration{},
	)
	if err := footer.Read(context.TODO(), proto); err != nil {
		return nil, fmt.Errorf("decode footer: %w", err)
	}

	// Patch the target schema element.
	for _, se := range footer.Schema {
		if se.Name == columnName {
			se.LogicalType = &parquet.LogicalType{UNKNOWN: parquet.NewNullType()}
			break
		}
	}

	// Re-encode footer.
	ts := thrift.NewTSerializer()
	ts.Protocol = thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{}).GetProtocol(ts.Transport)
	newFooter, err := ts.Write(context.TODO(), footer)
	if err != nil {
		return nil, fmt.Errorf("encode footer: %w", err)
	}

	// Reconstruct: original data up to old footer + new footer + length + magic.
	out := make([]byte, 0, footerStart+len(newFooter)+8)
	out = append(out, data[:footerStart]...)
	out = append(out, newFooter...)
	lenBuf := make([]byte, 4)
	binary.LittleEndian.PutUint32(lenBuf, uint32(len(newFooter)))
	out = append(out, lenBuf...)
	out = append(out, []byte("PAR1")...)
	return out, nil
}

func TestParquetReader_Reset_AfterReadAll(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()

	// Read all records
	allRecords := make([]Record, numRecord)
	err = pr.Read(&allRecords)
	require.NoError(t, err)
	require.Len(t, allRecords, int(numRecord))

	// Verify we read all records
	for i := range int(numRecord) {
		require.Equal(t, strconv.FormatInt(int64(i), 10), allRecords[i].Str1)
		require.Equal(t, int64(i), allRecords[i].Int1)
	}

	// Try to read more (should get nothing since we're at EOF)
	moreRecords := make([]Record, 10)
	err = pr.Read(&moreRecords)
	require.NoError(t, err)
	// The slice gets resized to 0 when there's no more data
	require.Len(t, moreRecords, 0)

	// Reset the reader
	err = pr.Reset()
	require.NoError(t, err)

	// Read all records again
	allRecords2 := make([]Record, numRecord)
	err = pr.Read(&allRecords2)
	require.NoError(t, err)
	require.Len(t, allRecords2, int(numRecord))

	// Verify we got the same data
	require.Equal(t, allRecords, allRecords2)
}

// TestNestedListWithEmptyStrings tests that nested lists containing empty strings
// are correctly written and read back. This is a regression test for a bug where
// empty strings at the end of a BYTE_ARRAY column would cause EOF errors during read.
func TestNestedListWithEmptyStrings(t *testing.T) {
	type NestedListRecord struct {
		Matrix [][]string
	}

	jsonSchema := `
{
  "Tag": "name=parquet_go_root, repetitiontype=REQUIRED",
  "Fields": [
    {
      "Tag": "name=matrix, inname=Matrix, type=LIST, repetitiontype=REQUIRED",
      "Fields": [
        {
          "Tag": "name=element, type=LIST, repetitiontype=REQUIRED",
          "Fields": [
            {"Tag": "name=element, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REQUIRED"}
          ]
        }
      ]
    }
  ]
}
`

	testCases := []struct {
		name    string
		records []NestedListRecord
	}{
		{
			name: "empty_string_at_end",
			records: []NestedListRecord{
				{Matrix: [][]string{{"a", "b", ""}}},
			},
		},
		{
			name: "empty_string_at_start",
			records: []NestedListRecord{
				{Matrix: [][]string{{"", "b", "c"}}},
			},
		},
		{
			name: "empty_string_in_middle",
			records: []NestedListRecord{
				{Matrix: [][]string{{"a", "", "c"}}},
			},
		},
		{
			name: "only_empty_string",
			records: []NestedListRecord{
				{Matrix: [][]string{{""}}},
			},
		},
		{
			name: "multiple_rows_with_empty_strings",
			records: []NestedListRecord{
				{Matrix: [][]string{{"a", "b", ""}}},
				{Matrix: [][]string{{"x", "y", "z"}}},
				{Matrix: [][]string{{"", "middle", ""}}},
			},
		},
		{
			name: "multiple_inner_lists_with_empty_strings",
			records: []NestedListRecord{
				{Matrix: [][]string{{"a", ""}, {"b", "c", ""}, {""}}},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Write to buffer
			var buf bytes.Buffer
			fw := writerfile.NewWriterFile(&buf)
			//nolint:staticcheck
			pw, err := writer.NewParquetWriter(fw, jsonSchema, writer.WithNP(1), writer.WithCompressionCodec(parquet.CompressionCodec_UNCOMPRESSED))
			require.NoError(t, err)

			for _, rec := range tc.records {
				//nolint:staticcheck
				err = pw.Write(rec)
				require.NoError(t, err)
			}
			//nolint:staticcheck
			err = pw.WriteStop()
			require.NoError(t, err)

			// Read back from buffer
			fr := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
			pr, err := NewParquetReader(fr, jsonSchema, WithNP(1))
			require.NoError(t, err)

			numRows := pr.GetNumRows()
			require.Equal(t, int64(len(tc.records)), numRows)

			for i, expected := range tc.records {
				result := make([]NestedListRecord, 1)
				err = pr.Read(&result)
				require.NoError(t, err, "Failed to read row %d", i)
				require.Equal(t, expected.Matrix, result[0].Matrix, "Matrix mismatch at row %d", i)
			}

			_ = pr.ReadStop()
		})
	}
}

func TestGeospatialConfigRoundTrip(t *testing.T) {
	type GeoRow struct {
		Geom string `parquet:"name=geom, type=BYTE_ARRAY, logicaltype=GEOMETRY"`
	}

	// WKB Point(1, 2) little-endian
	wkbPoint := string([]byte{
		0x01, 0x01, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x3f, // 1.0
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x40, // 2.0
	})

	// Write
	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	//nolint:staticcheck
	pw, err := writer.NewParquetWriter(fw, new(GeoRow), writer.WithNP(1))
	require.NoError(t, err)
	//nolint:staticcheck
	require.NoError(t, pw.Write(GeoRow{Geom: wkbPoint}))
	//nolint:staticcheck
	require.NoError(t, pw.WriteStop())
	require.NoError(t, fw.Close())

	// Read
	fr := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
	pr, err := NewParquetReader(fr, nil, WithNP(1))
	require.NoError(t, err)
	data, err := pr.ReadByNumber(1)
	require.NoError(t, err)
	require.NoError(t, pr.ReadStop())

	tests := []struct {
		name     string
		cfg      *types.GeospatialConfig
		expected map[string]any
	}{
		{
			name: "default_hex",
			cfg:  nil,
			expected: map[string]any{
				"wkb_hex": "0101000000000000000000f03f0000000000000040",
				"crs":     "OGC:CRS84",
			},
		},
		{
			name: "geojson",
			cfg:  types.NewGeospatialConfig(types.WithGeometryJSONMode(types.GeospatialModeGeoJSON)),
			expected: map[string]any{
				"type":       "Feature",
				"geometry":   map[string]any{"type": "Point", "coordinates": []float64{1, 2}},
				"properties": map[string]any{"crs": "OGC:CRS84"},
			},
		},
		{
			name: "base64",
			cfg:  types.NewGeospatialConfig(types.WithGeometryJSONMode(types.GeospatialModeBase64)),
			expected: map[string]any{
				"wkb_b64": "AQEAAAAAAAAAAADwPwAAAAAAAABA",
				"crs":     "OGC:CRS84",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var opts []marshal.JSONConvertOption
			if tt.cfg != nil {
				opts = append(opts, marshal.WithGeospatialConfig(tt.cfg))
			}
			out, err := marshal.ConvertToJSONFriendly(data, pr.SchemaHandler, opts...)
			require.NoError(t, err)
			slice, ok := out.([]any)
			require.True(t, ok)
			require.Len(t, slice, 1)
			row, ok := slice[0].(map[string]any)
			require.True(t, ok)
			require.Equal(t, tt.expected, row["geom"])
		})
	}
}

// TestNonFiniteFloatJSONRoundTrip verifies that non-finite FLOAT, DOUBLE, and FLOAT16 values
// written through JSONWriter using the Go-style "+Inf"/"-Inf" input tokens come back out of
// marshal.ConvertToJSONFriendly as the portable "Infinity"/"-Infinity" spellings, and that the
// converted result can always be passed to encoding/json.Marshal.
func TestNonFiniteFloatJSONRoundTrip(t *testing.T) {
	jsonSchema := `{
		"Tag": "name=parquet-go-root",
		"Fields": [
			{"Tag": "name=score, type=DOUBLE"},
			{"Tag": "name=score32, type=FLOAT"},
			{"Tag": "name=score16, type=FIXED_LEN_BYTE_ARRAY, length=2, logicaltype=FLOAT16"}
		]
	}`

	ctx := context.Background()
	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	jw, err := writer.NewJSONWriterWithContext(ctx, jsonSchema, fw, writer.WithNP(1))
	require.NoError(t, err)

	rows := []string{
		`{"score": "NaN", "score32": "NaN", "score16": "NaN"}`,
		`{"score": "+Inf", "score32": "+Inf", "score16": "+Inf"}`,
		`{"score": "-Inf", "score32": "-Inf", "score16": "-Inf"}`,
		`{"score": 1.5, "score32": 1.5, "score16": 1.5}`,
	}
	for _, row := range rows {
		require.NoError(t, jw.WriteWithContext(ctx, row))
	}
	require.NoError(t, jw.WriteStopWithContext(ctx))
	require.NoError(t, fw.Close())

	fr := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
	pr, err := NewParquetReader(fr, nil, WithNP(1))
	require.NoError(t, err)
	data, err := pr.ReadByNumber(len(rows))
	require.NoError(t, err)
	require.NoError(t, pr.ReadStop())

	out, err := marshal.ConvertToJSONFriendly(data, pr.SchemaHandler)
	require.NoError(t, err)

	rowsOut, ok := out.([]any)
	require.True(t, ok)
	require.Len(t, rowsOut, len(rows))

	expected := []map[string]any{
		{"score": "NaN", "score32": "NaN", "score16": "NaN"},
		{"score": "Infinity", "score32": "Infinity", "score16": "Infinity"},
		{"score": "-Infinity", "score32": "-Infinity", "score16": "-Infinity"},
		{"score": 1.5, "score32": float32(1.5), "score16": float32(1.5)},
	}
	for i, exp := range expected {
		rowMap, ok := rowsOut[i].(map[string]any)
		require.True(t, ok)
		require.Equal(t, exp["score"], rowMap["score"])
		require.Equal(t, exp["score32"], rowMap["score32"])
		require.Equal(t, exp["score16"], rowMap["score16"])
	}

	marshaled, err := json.Marshal(out)
	require.NoError(t, err)
	require.Contains(t, string(marshaled), `"score":"NaN"`)
	require.Contains(t, string(marshaled), `"score":"Infinity"`)
	require.Contains(t, string(marshaled), `"score":"-Infinity"`)
}

// TestLegacyRepeatedJSONRoundTrip verifies that legacy REPEATED columns, which are repeated in
// place instead of being wrapped in a three-level LIST, still get their logical type conversions
// applied by marshal.ConvertToJSONFriendly.
func TestLegacyRepeatedJSONRoundTrip(t *testing.T) {
	jsonSchema := `{
		"Tag": "name=parquet-go-root",
		"Fields": [
			{"Tag": "name=scores, type=DOUBLE, repetitiontype=REPEATED"},
			{"Tag": "name=days, type=INT32, convertedtype=DATE, repetitiontype=REPEATED"},
			{"Tag": "name=groups, repetitiontype=REPEATED", "Fields": [{"Tag": "name=value, type=DOUBLE"}]}
		]
	}`

	ctx := context.Background()
	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	jw, err := writer.NewJSONWriterWithContext(ctx, jsonSchema, fw, writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, jw.WriteWithContext(ctx, `{"scores": ["NaN", "+Inf", 1.5], "days": [19000], "groups": [{"value": "-Inf"}]}`))
	require.NoError(t, jw.WriteStopWithContext(ctx))
	require.NoError(t, fw.Close())

	fr := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
	pr, err := NewParquetReader(fr, nil, WithNP(1))
	require.NoError(t, err)
	data, err := pr.ReadByNumber(1)
	require.NoError(t, err)
	require.NoError(t, pr.ReadStop())

	out, err := marshal.ConvertToJSONFriendly(data, pr.SchemaHandler)
	require.NoError(t, err)

	rowsOut, ok := out.([]any)
	require.True(t, ok)
	require.Len(t, rowsOut, 1)
	require.Equal(t, map[string]any{
		"scores": []any{"NaN", "Infinity", 1.5},
		"days":   []any{"2022-01-08"},
		"groups": []any{map[string]any{"value": "-Infinity"}},
	}, rowsOut[0])

	marshaled, err := json.Marshal(out)
	require.NoError(t, err)
	require.JSONEq(t, `[{"scores":["NaN","Infinity",1.5],"days":["2022-01-08"],"groups":[{"value":"-Infinity"}]}]`, string(marshaled))
}

func TestReadInferredRowsIgnoreRootRepetition(t *testing.T) {
	type row struct {
		V int32 `parquet:"name=v, type=INT32"`
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriterFromWriterWithContext(context.Background(), &buf, new(row), writer.WithNP(1))
	require.NoError(t, err)
	for _, v := range []int32{1, 2, 3} {
		require.NoError(t, pw.WriteWithContext(context.Background(), row{V: v}))
	}
	require.NoError(t, pw.WriteStopWithContext(context.Background()))

	for _, rt := range []parquet.FieldRepetitionType{parquet.FieldRepetitionType_REPEATED, parquet.FieldRepetitionType_OPTIONAL} {
		t.Run(rt.String(), func(t *testing.T) {
			data := rewriteFooter(t, buf.Bytes(), func(f *parquet.FileMetaData) { f.Schema[0].RepetitionType = &rt })
			pr, err := NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(data), nil, WithNP(1))
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop() }()

			rows, err := pr.ReadByNumberWithContext(context.Background(), 3)
			require.NoError(t, err)
			got, err := json.Marshal(rows)
			require.NoError(t, err)
			require.JSONEq(t, `[{"v":1},{"v":2},{"v":3}]`, string(got))
		})
	}
}

type nestedArrayInner struct {
	Array []int32 `parquet:"name=array, type=INT32, repetitiontype=REPEATED"`
}

type nestedArrayRow struct {
	Array []nestedArrayInner `parquet:"name=array, repetitiontype=REPEATED"`
}

// A repeated group and leaf both named array, with no LIST annotation, are plain nested lists.
func TestRoundTrip_NestedRepeatedNamedArray(t *testing.T) {
	ctx := context.Background()
	src := []nestedArrayRow{
		{Array: []nestedArrayInner{{Array: []int32{1, 2}}, {Array: []int32{3, 4}}}},
		{Array: []nestedArrayInner{{Array: []int32{5}}, {}, {Array: []int32{6, 7, 8}}}},
	}
	fw := buffer.NewBufferWriter()
	pw, err := writer.NewParquetWriterWithContext(ctx, fw, new(nestedArrayRow))
	require.NoError(t, err)
	for _, row := range src {
		require.NoError(t, pw.WriteWithContext(ctx, row))
	}
	require.NoError(t, pw.WriteStopWithContext(ctx))

	t.Run("typed", func(t *testing.T) {
		pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(fw.Bytes()), new(nestedArrayRow))
		require.NoError(t, err)
		got := make([]nestedArrayRow, len(src))
		require.NoError(t, pr.ReadWithContext(ctx, &got))
		require.Equal(t, src, got)
	})

	t.Run("schema-less", func(t *testing.T) {
		pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(fw.Bytes()), nil)
		require.NoError(t, err)
		got, err := pr.ReadByNumberWithContext(ctx, len(src))
		require.NoError(t, err)
		raw, err := json.Marshal(got)
		require.NoError(t, err)
		require.JSONEq(t, `[{"array":[{"array":[1,2]},{"array":[3,4]}]},{"array":[{"array":[5]},{"array":null},{"array":[6,7,8]}]}]`, string(raw))

		friendly, err := marshal.ConvertToJSONFriendly(got, pr.SchemaHandler)
		require.NoError(t, err)
		raw, err = json.Marshal(friendly)
		require.NoError(t, err)
		require.JSONEq(t, `[{"array":[{"array":[1,2]},{"array":[3,4]}]},{"array":[{"array":[5]},{"array":[]},{"array":[6,7,8]}]}]`, string(raw))
	})
}

// A LIST-annotated repeated group of a repeated leaf, both named array, is a parquet-mr two-level list.
func TestRoundTrip_TwoLevelList(t *testing.T) {
	ctx := context.Background()
	src := []nestedArrayRow{
		{Array: []nestedArrayInner{{Array: []int32{1, 2}}, {Array: []int32{3, 4}}}},
		{Array: []nestedArrayInner{{Array: []int32{5}}, {Array: []int32{6, 7, 8}}}},
	}

	testCases := map[string]func(*parquet.SchemaElement){
		"converted-type": func(e *parquet.SchemaElement) { e.ConvertedType = common.ToPtr(parquet.ConvertedType_LIST) },
		"logical-type":   func(e *parquet.SchemaElement) { e.LogicalType = &parquet.LogicalType{LIST: parquet.NewListType()} },
	}

	for name, annotate := range testCases {
		t.Run(name, func(t *testing.T) {
			fw := buffer.NewBufferWriter()
			pw, err := writer.NewParquetWriterWithContext(ctx, fw, new(nestedArrayRow))
			require.NoError(t, err)
			for _, row := range src {
				require.NoError(t, pw.WriteWithContext(ctx, row))
			}
			// Two-level levels match the unannotated nesting, so only the footer needs the annotation.
			group := *pw.Footer.Schema[1]
			annotate(&group)
			pw.Footer.Schema[1] = &group
			require.NoError(t, pw.WriteStopWithContext(ctx))

			pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(fw.Bytes()), nil)
			require.NoError(t, err)
			got, err := pr.ReadByNumberWithContext(ctx, len(src))
			require.NoError(t, err)
			friendly, err := marshal.ConvertToJSONFriendly(got, pr.SchemaHandler)
			require.NoError(t, err)
			raw, err := json.Marshal(friendly)
			require.NoError(t, err)
			require.JSONEq(t, `[{"array":[[1,2],[3,4]]},{"array":[[5],[6,7,8]]}]`, string(raw))
		})
	}
}

// parquet-testing's LIST<LIST<int32>> written by parquet-mr with nested two-level lists.
func TestRead_OldListStructure(t *testing.T) {
	const oldListFile = "../build/testdata/old_list_structure.parquet"
	data, err := os.ReadFile(oldListFile)
	require.NoError(t, err)

	ctx := context.Background()
	pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(data), nil)
	require.NoError(t, err)
	got, err := pr.ReadByNumberWithContext(ctx, int(pr.GetNumRows()))
	require.NoError(t, err)
	friendly, err := marshal.ConvertToJSONFriendly(got, pr.SchemaHandler)
	require.NoError(t, err)
	raw, err := json.Marshal(friendly)
	require.NoError(t, err)
	require.JSONEq(t, `[{"a":[[1,2],[3,4]]}]`, string(raw))
}

// Written by pyarrow 26.0.1 with no dictionary and DELTA_BYTE_ARRAY on every column, page_version "1.0" or "2.0":
//
//	ids = [uuid.UUID(int=0x0123456789abcdef0000000000000000 + i).bytes for i in range(5)]
//	t = pa.table({
//	    "u": pa.array(ids, pa.uuid()),
//	    "f": pa.array([b"abcd", b"abce", None, b"xbcd", b"xbcd"], pa.binary(4)),
//	    "d": pa.array([decimal.Decimal(x) for x in ["1.23", "-4.56", "1.24", "999.99", "0.00"]], pa.decimal128(10, 2)),
//	})
//	pq.write_table(t, path, use_dictionary=False, compression="NONE", data_page_version=page_version,
//	               store_schema=False, column_encoding={c: "DELTA_BYTE_ARRAY" for c in t.column_names})
const pyarrowFLBADeltaByteArrayV1 = "" +
	"UEFSMRUAFZwBFZwBLBUKFQ4VBhUGHDYAKBABI0VniavN7wAAAAAAAAAEGBABI0VniavN7wAAAAAAAAAAEREAAAACAAAACgGAAQQF" +
	"AAAEAAAADwAAAAAAAAAAAAAAAAAAAIABBAUgHQQAAADw/wAAAAAAAAAAAAAAAAAAASNFZ4mrze8AAAAAAAAAAAECAwQVABV2FXYs" +
	"FQoVDhUGFQYcNgIoBHhiY2QYBGFiY2QREQAAAAIAAAADG4ABBAQABQMAAADGAQAAAAAAAAAAAACAAQQECAcDAAAAOQAAAAAAAAAA" +
	"AAAAYWJjZGV4YmNkFQAVfhV+LBUKFQ4VBhUGHBgFAAABhp8YBf////44FgAoBQAAAYafGAX////+OBERAAAAAgAAAAoBgAEEBQAA" +
	"AgAAACAAAAAAAAAAgAEEBQoDAgAAAIoAAAAAAAAAAAAAAHv////+OAAAAAB8AYafAAAAFQQZTDUAGAZzY2hlbWEVBgAVDhUgFQIY" +
	"AXVs7AAAABUOFQgVAhgBZgAVDhUKFQIYAWQlChUEFRQsXBUEFRQAAAAWChkcGTwmABwVDhklBg4ZGAF1FQAWChaWAhaWAiYIPDYA" +
	"KBABI0VniavN7wAAAAAAAAAEGBABI0VniavN7wAAAAAAAAAAEREAGRwVABUOFQIAPCkGGSYACgAAACYAHBUOGSUGDhkYAWYVABYK" +
	"FrwBFrwBJp4CPDYCKAR4YmNkGARhYmNkEREAGRwVABUOFQIAPCkGGSYCCAAAACYAHBUOGSUGDhkYAWQVABYKFuQBFuQBJtoDPBgF" +
	"AAABhp8YBf////44FgAoBQAAAYafGAX////+OBERABkcFQAVDhUCADwpBhkmAAoAAAAWtgUWCiYIFrYFACggcGFycXVldC1jcHAt" +
	"YXJyb3cgdmVyc2lvbiAyNi4wLjEZPBwAABwAABwAAABkAQAAUEFSMQ=="

const pyarrowFLBADeltaByteArrayV2 = "" +
	"UEFSMRUGFZQBFZQBXBUKFQAVChUOFQQVABIcNgAoEAEjRWeJq83vAAAAAAAAAAQYEAEjRWeJq83vAAAAAAAAAAAREQAAAAoBgAEE" +
	"BQAABAAAAA8AAAAAAAAAAAAAAAAAAACAAQQFIB0EAAAA8P8AAAAAAAAAAAAAAAAAAAEjRWeJq83vAAAAAAAAAAABAgMEFQYVbhVu" +
	"XBUKFQIVChUOFQQVABIcNgIoBHhiY2QYBGFiY2QREQAAAAMbgAEEBAAFAwAAAMYBAAAAAAAAAAAAAIABBAQIBwMAAAA5AAAAAAAA" +
	"AAAAAABhYmNkZXhiY2QVBhV2FXZcFQoVABUKFQ4VBBUAEhwYBQAAAYafGAX////+OBYAKAUAAAGGnxgF/////jgREQAAAAoBgAEE" +
	"BQAAAgAAACAAAAAAAAAAgAEEBQoDAgAAAIoAAAAAAAAAAAAAAHv////+OAAAAAB8AYafAAAAFQQZTDUAGAZzY2hlbWEVBgAVDhUg" +
	"FQIYAXVs7AAAABUOFQgVAhgBZgAVDhUKFQIYAWQlChUEFRQsXBUEFRQAAAAWChkcGTwmABwVDhklBg4ZGAF1FQAWChaYAhaYAiYI" +
	"PDYAKBABI0VniavN7wAAAAAAAAAEGBABI0VniavN7wAAAAAAAAAAEREAGRwVABUOFQIAPCkGGSYACgAAACYAHBUOGSUGDhkYAWYV" +
	"ABYKFr4BFr4BJqACPDYCKAR4YmNkGARhYmNkEREAGRwVABUOFQIAPCkGGSYCCAAAACYAHBUOGSUGDhkYAWQVABYKFuYBFuYBJt4D" +
	"PBgFAAABhp8YBf////44FgAoBQAAAYafGAX////+OBERABkcFQAVDhUCADwpBhkmAAoAAAAWvAUWCiYIFrwFACggcGFycXVldC1j" +
	"cHAtYXJyb3cgdmVyc2lvbiAyNi4wLjEZPBwAABwAABwAAABkAQAAUEFSMQ=="

// Files from other writers; parquet-testing has no FIXED_LEN_BYTE_ARRAY column with DELTA_BYTE_ARRAY.
var fixedLenByteArrayDeltaByteArrayFiles = map[string]struct {
	data     string
	pageType parquet.PageType
}{
	"pyarrow-v1": {pyarrowFLBADeltaByteArrayV1, parquet.PageType_DATA_PAGE},
	"pyarrow-v2": {pyarrowFLBADeltaByteArrayV2, parquet.PageType_DATA_PAGE_V2},
}

func TestRead_FixedLenByteArrayDeltaByteArray(t *testing.T) {
	for name, tc := range fixedLenByteArrayDeltaByteArrayFiles {
		t.Run(name, func(t *testing.T) {
			data, err := base64.StdEncoding.DecodeString(tc.data)
			require.NoError(t, err)

			ctx := context.Background()
			pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(data), nil)
			require.NoError(t, err)
			for i, col := range pr.Footer.RowGroups[0].Columns {
				require.Equal(t, parquet.Type_FIXED_LEN_BYTE_ARRAY, col.MetaData.Type)
				require.Contains(t, col.MetaData.Encodings, parquet.Encoding_DELTA_BYTE_ARRAY)
				header, err := pr.GetFirstDataPageHeader(0, i)
				require.NoError(t, err)
				require.Equal(t, tc.pageType, header.PageType)
				require.Equal(t, parquet.Encoding_DELTA_BYTE_ARRAY, header.Encoding)
			}
			got, err := pr.ReadByNumberWithContext(ctx, int(pr.GetNumRows()))
			require.NoError(t, err)
			friendly, err := marshal.ConvertToJSONFriendly(got, pr.SchemaHandler)
			require.NoError(t, err)
			raw, err := json.Marshal(friendly)
			require.NoError(t, err)
			require.JSONEq(t, `[
				{"u":"01234567-89ab-cdef-0000-000000000000","f":"YWJjZA==","d":1.23},
				{"u":"01234567-89ab-cdef-0000-000000000001","f":"YWJjZQ==","d":-4.56},
				{"u":"01234567-89ab-cdef-0000-000000000002","f":null,"d":1.24},
				{"u":"01234567-89ab-cdef-0000-000000000003","f":"eGJjZA==","d":999.99},
				{"u":"01234567-89ab-cdef-0000-000000000004","f":"eGJjZA==","d":0}
			]`, string(raw))
		})
	}
}

func TestRead_FixedLenByteArrayDeltaByteArrayWidthMismatch(t *testing.T) {
	for name, tc := range fixedLenByteArrayDeltaByteArrayFiles {
		t.Run(name, func(t *testing.T) {
			data, err := base64.StdEncoding.DecodeString(tc.data)
			require.NoError(t, err)
			ctx := context.Background()
			pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(data), nil)
			require.NoError(t, err)

			// Declare f as 3 bytes wide while its pages still hold 4-byte values.
			footer := pr.Footer
			for _, se := range footer.Schema {
				if se.Name == "f" {
					se.TypeLength = common.ToPtr(int32(3))
				}
			}
			ts := thrift.NewTSerializer()
			ts.Protocol = thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{}).GetProtocol(ts.Transport)
			footerBytes, err := ts.Write(ctx, footer)
			require.NoError(t, err)
			oldLen := binary.LittleEndian.Uint32(data[len(data)-8:])
			patched := append([]byte{}, data[:len(data)-8-int(oldLen)]...)
			patched = append(patched, footerBytes...)
			patched = binary.LittleEndian.AppendUint32(patched, uint32(len(footerBytes)))
			patched = append(patched, "PAR1"...)

			pr, err = NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(patched), nil)
			require.NoError(t, err)
			_, err = pr.ReadByNumberWithContext(ctx, int(pr.GetNumRows()))
			require.ErrorContains(t, err, "column f:")
			require.NotContains(t, err.Error(), "column [f]")
			require.ErrorContains(t, err, "byte array of length 4 does not match column length 3")

			pr, err = NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(patched), nil)
			require.NoError(t, err)
			path := common.PathToStr([]string{pr.SchemaHandler.GetRootExName(), "f"})
			_, _, _, err = pr.ReadColumnByPathWithContext(ctx, path, pr.GetNumRows())
			require.ErrorContains(t, err, "read rows f:")
			require.NotContains(t, err.Error(), "column [f]")
			require.ErrorContains(t, err, "byte array of length 4 does not match column length 3")
		})
	}
}

func TestDeltaByteArrayRoundTrip(t *testing.T) {
	type record struct {
		Uuid    string   `parquet:"name=uuid, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID, encoding=DELTA_BYTE_ARRAY"`
		Decimal string   `parquet:"name=decimal, type=FIXED_LEN_BYTE_ARRAY, length=5, logicaltype=DECIMAL, logicaltype.precision=10, logicaltype.scale=2, encoding=DELTA_BYTE_ARRAY"`
		Fixed   *string  `parquet:"name=fixed, type=FIXED_LEN_BYTE_ARRAY, length=4, repetitiontype=OPTIONAL, encoding=DELTA_BYTE_ARRAY"`
		Tags    []string `parquet:"name=tags, type=FIXED_LEN_BYTE_ARRAY, length=2, repetitiontype=REPEATED, encoding=DELTA_BYTE_ARRAY"`
		Raw     []byte   `parquet:"name=raw, type=FIXED_LEN_BYTE_ARRAY, length=3, encoding=DELTA_BYTE_ARRAY"`
		Binary  []byte   `parquet:"name=binary, type=BYTE_ARRAY, encoding=DELTA_BYTE_ARRAY"`
	}
	records := make([]record, 300)
	for i := range records {
		// Consecutive rows share values, so pages hold full-prefix entries with empty suffixes.
		r := record{
			Uuid:    string(binary.BigEndian.AppendUint64([]byte("\x01\x23\x45\x67\x89\xab\xcd\xef"), uint64(i/2))),
			Decimal: types.StrIntToBinary(strconv.Itoa(i/3*37-5000), "BigEndian", 5, true),
			Raw:     []byte{0x00, 0xff, byte(i / 4)},
			Binary:  []byte(strings.Repeat("\xfe", i%5)),
		}
		if i%7 != 0 {
			r.Fixed = common.ToPtr(fmt.Sprintf("x%03d", i/3%50))
		}
		for j := range i % 3 {
			r.Tags = append(r.Tags, fmt.Sprintf("t%d", (i+j)%4))
		}
		records[i] = r
	}

	for _, version := range []int32{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			ctx := context.Background()
			var out bytes.Buffer
			pw, err := writer.NewParquetWriterWithContext(ctx, writerfile.NewWriterFile(&out), new(record), writer.WithNP(1), writer.WithDataPageVersion(version), writer.WithPageSize(1024))
			require.NoError(t, err)
			for _, r := range records {
				require.NoError(t, pw.WriteWithContext(ctx, r))
			}
			require.NoError(t, pw.WriteStopWithContext(ctx))

			pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(out.Bytes()), new(record), WithNP(1))
			require.NoError(t, err)
			pageType := map[int32]parquet.PageType{1: parquet.PageType_DATA_PAGE, 2: parquet.PageType_DATA_PAGE_V2}[version]
			for i, col := range pr.Footer.RowGroups[0].Columns {
				require.Equal(t, []parquet.Encoding{parquet.Encoding_RLE, parquet.Encoding_DELTA_BYTE_ARRAY}, col.MetaData.Encodings)
				header, err := pr.GetFirstDataPageHeader(0, i)
				require.NoError(t, err)
				require.Equal(t, pageType, header.PageType)
			}
			got := make([]record, len(records))
			require.NoError(t, pr.ReadWithContext(ctx, &got))
			require.Equal(t, records, got)
			require.NoError(t, pr.ReadStopWithContext(ctx))
		})
	}
}

func TestReadListWithRepeatedElementField(t *testing.T) {
	// v (LIST) > repeated list > repeated element: the spec reads list as the element itself.
	type record struct {
		V struct {
			List []struct {
				Element []int32 `parquet:"name=element, type=INT32, repetitiontype=REPEATED"`
			} `parquet:"name=list, repetitiontype=REPEATED"`
		} `parquet:"name=v"`
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriterFromWriterWithContext(context.Background(), &buf, new(record), writer.WithNP(1))
	require.NoError(t, err)
	var row record
	row.V.List = append(row.V.List, struct {
		Element []int32 `parquet:"name=element, type=INT32, repetitiontype=REPEATED"`
	}{Element: []int32{1, 2}}, struct {
		Element []int32 `parquet:"name=element, type=INT32, repetitiontype=REPEATED"`
	}{Element: []int32{3}})
	require.NoError(t, pw.WriteWithContext(context.Background(), row))
	require.NoError(t, pw.WriteStopWithContext(context.Background()))

	// The writer leaves a struct group unannotated, so mark v as a LIST in the footer.
	data := rewriteFooter(t, buf.Bytes(), func(footer *parquet.FileMetaData) {
		footer.Schema[1].ConvertedType = common.ToPtr(parquet.ConvertedType_LIST)
		footer.Schema[1].LogicalType = &parquet.LogicalType{LIST: parquet.NewListType()}
	})

	pr, err := NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytes(data), nil, WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop()) }()
	got, err := pr.ReadByNumberWithContext(context.Background(), 1)
	require.NoError(t, err)
	friendly, err := marshal.ConvertToJSONFriendly(got, pr.SchemaHandler)
	require.NoError(t, err)
	jsonBytes, err := json.Marshal(friendly)
	require.NoError(t, err)
	require.JSONEq(t, `[{"v":[{"element":[1,2]},{"element":[3]}]}]`, string(jsonBytes))
}

func TestReadMapAnnotatedByLogicalTypeOnly(t *testing.T) {
	type record struct {
		M map[string]int32 `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriterFromWriterWithContext(context.Background(), &buf, new(record), writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.WriteWithContext(context.Background(), record{M: map[string]int32{"a": 1}}))
	require.NoError(t, pw.WriteStopWithContext(context.Background()))

	// converted_type is optional, so a writer may annotate the MAP with only its logical type.
	data := rewriteFooter(t, buf.Bytes(), func(footer *parquet.FileMetaData) {
		for _, element := range footer.Schema {
			if element.GetConvertedType() == parquet.ConvertedType_MAP {
				element.ConvertedType = nil
				element.LogicalType = &parquet.LogicalType{MAP: parquet.NewMapType()}
			}
		}
	})

	pr, err := NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytes(data), nil, WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop()) }()
	got, err := pr.ReadByNumberWithContext(context.Background(), 1)
	require.NoError(t, err)
	jsonBytes, err := json.Marshal(got)
	require.NoError(t, err)
	require.JSONEq(t, `[{"m":{"a":1}}]`, string(jsonBytes))
}

func TestPartialReadRowGrouping(t *testing.T) {
	type group struct {
		Value int32 `parquet:"name=value, type=INT32"`
	}
	type row struct {
		G            *group             `parquet:"name=g"`
		OptionalMap  *map[string]*int32 `parquet:"name=optional_map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
		OptionalList *[]*int32          `parquet:"name=optional_list, type=LIST, valuetype=INT32"`
		Optional     *int32             `parquet:"name=optional, type=INT32"`
		Repeated     []int32            `parquet:"name=repeated, type=INT32, repetitiontype=REPEATED"`
		List         []int32            `parquet:"name=list, type=LIST, valuetype=INT32"`
	}
	rows := []row{
		{List: []int32{}},
		{
			G: &group{}, Optional: common.ToPtr(int32(0)),
			Repeated: []int32{1, 2}, List: []int32{3, 4},
			OptionalMap:  common.ToPtr(map[string]*int32{}),
			OptionalList: common.ToPtr([]*int32{}),
		},
		{
			G: &group{Value: 42}, Optional: common.ToPtr(int32(5)),
			Repeated: []int32{6}, List: []int32{7},
			OptionalMap:  common.ToPtr(map[string]*int32{"a": nil, "b": common.ToPtr(int32(3))}),
			OptionalList: common.ToPtr([]*int32{nil, common.ToPtr(int32(4))}),
		},
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriterWithContext(t.Context(), writerfile.NewWriterFile(&buf), new(row))
	require.NoError(t, err)
	for _, r := range rows {
		require.NoError(t, pw.WriteWithContext(t.Context(), r))
	}
	require.NoError(t, pw.WriteStopWithContext(t.Context()))

	for _, tc := range []struct {
		name string
		want any
	}{
		{"optional_map", []*map[string]*int32{nil, rows[1].OptionalMap, rows[2].OptionalMap}},
		{"optional_list", []*[]*int32{nil, rows[1].OptionalList, rows[2].OptionalList}},
		{"optional", []*int32{nil, rows[1].Optional, rows[2].Optional}},
		{"repeated", [][]int32{nil, rows[1].Repeated, rows[2].Repeated}},
		{"list", [][]int32{rows[0].List, rows[1].List, rows[2].List}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := partialTypePath(tc.name)
			want := reflect.ValueOf(tc.want)
			pr := openPartialTypeFile(t, buf.Bytes())
			dst := reflect.New(want.Type())
			dst.Elem().Set(reflect.MakeSlice(want.Type(), 4, 4))
			require.NoError(t, pr.ReadPartialWithContext(t.Context(), dst.Interface(), path))
			require.Equal(t, tc.want, dst.Elem().Interface())

			pr = openPartialTypeFile(t, buf.Bytes())
			got, err := pr.ReadPartialByNumberWithContext(t.Context(), 3, path)
			require.NoError(t, err)
			require.Len(t, got, want.Len())
			for i := range got {
				require.Equal(t, want.Index(i).Interface(), got[i])
			}
		})
	}

	t.Run("required leaf under optional group", func(t *testing.T) {
		path := common.PathToStr([]string{common.ParGoRootExName, "g", "value"})
		pr := openPartialTypeFile(t, buf.Bytes())
		got, err := pr.ReadPartialByNumberWithContext(t.Context(), 3, path)
		require.NoError(t, err)
		require.Equal(t, []any{int32(0), int32(0), int32(42)}, got)

		pr = openPartialTypeFile(t, buf.Bytes())
		dst := make([]*int32, 3)
		require.NoError(t, pr.ReadPartialWithContext(t.Context(), &dst, path))
		require.Equal(t, []*int32{nil, common.ToPtr(int32(0)), common.ToPtr(int32(42))}, dst)
	})
}

func TestPartialReadBelowRepeatedAncestor(t *testing.T) {
	type item struct {
		X *int32 `parquet:"name=x, type=INT32"`
	}
	type pair struct {
		A int32 `parquet:"name=a, type=INT32"`
	}
	type row struct {
		L []item `parquet:"name=l, type=LIST"`
		R []pair `parquet:"name=r, repetitiontype=REPEATED"`
	}
	rows := []row{
		{L: []item{{X: common.ToPtr(int32(1))}, {X: common.ToPtr(int32(2))}}, R: []pair{{A: 4}, {A: 5}}},
		{L: []item{{X: common.ToPtr(int32(3))}}, R: []pair{{A: 6}}},
		{L: []item{{}}},
	}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriterWithContext(t.Context(), writerfile.NewWriterFile(&buf), new(row))
	require.NoError(t, err)
	for _, r := range rows {
		require.NoError(t, pw.WriteWithContext(t.Context(), r))
	}
	require.NoError(t, pw.WriteStopWithContext(t.Context()))

	for name, tc := range map[string]struct {
		path     []string
		repeated string
	}{
		"list element field":   {[]string{"l", "list", "element", "x"}, "l.list"},
		"list element":         {[]string{"l", "list", "element"}, "l.list"},
		"repeated group field": {[]string{"r", "a"}, "r"},
	} {
		t.Run(name, func(t *testing.T) {
			path := common.PathToStr(append([]string{common.ParGoRootExName}, tc.path...))
			wantErr := strings.Join(tc.path, ".") + " is below repeated field " + tc.repeated + ":"

			// rejected before allocating, or a slice this long would panic
			pr := openPartialTypeFile(t, buf.Bytes())
			_, err := pr.ReadPartialByNumberWithContext(t.Context(), math.MaxInt, path)
			require.ErrorContains(t, err, wantErr)

			dst := make([]*int32, 3)
			err = pr.ReadPartialWithContext(t.Context(), &dst, path)
			require.ErrorContains(t, err, wantErr)

			// the rejected reads must leave every row for the enclosing collection
			got, err := pr.ReadPartialByNumberWithContext(t.Context(), 3, partialTypePath(tc.path[0]))
			require.NoError(t, err)
			require.Len(t, got, 3)
		})
	}

	t.Run("enclosing list", func(t *testing.T) {
		pr := openPartialTypeFile(t, buf.Bytes())
		got := make([][]item, 3)
		require.NoError(t, pr.ReadPartialWithContext(t.Context(), &got, partialTypePath("l")))
		require.Equal(t, [][]item{rows[0].L, rows[1].L, rows[2].L}, got)
	})

	t.Run("inconsistent schema handler", func(t *testing.T) {
		pr := openPartialTypeFile(t, buf.Bytes())
		sh := pr.SchemaHandler
		sh.SchemaElements[sh.MapIndex[common.PathToStr([]string{sh.GetRootInName(), "L"})]] = nil
		path := common.PathToStr([]string{common.ParGoRootExName, "l", "list", "element", "x"})
		err := pr.ReadPartialWithContext(t.Context(), &[]*int32{nil}, path)
		require.ErrorContains(t, err, "get repetition type")
	})

	t.Run("result type cannot be built", func(t *testing.T) {
		pr := openPartialTypeFile(t, buf.Bytes())
		sh := pr.SchemaHandler
		// UNKNOWN must annotate an OPTIONAL column, so this required leaf breaks GetType but not the prefix
		sh.SchemaElements[sh.MapIndex[common.PathToStr([]string{sh.GetRootInName(), "R", "A"})]].LogicalType = &parquet.LogicalType{UNKNOWN: &parquet.NullType{}}
		_, err := pr.ReadPartialByNumberWithContext(t.Context(), 3, partialTypePath("r"))
		require.ErrorContains(t, err, "get type for prefix")
	})

	t.Run("repeated field itself", func(t *testing.T) {
		pr := openPartialTypeFile(t, buf.Bytes())
		got := make([][]pair, 3)
		require.NoError(t, pr.ReadPartialWithContext(t.Context(), &got, partialTypePath("r")))
		require.Equal(t, [][]pair{rows[0].R, rows[1].R, nil}, got)
	})
}

func TestReadOptionalGroupWithVariant(t *testing.T) {
	type inner struct {
		V any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	type group struct {
		Number int32  `parquet:"name=number, type=INT32"`
		Inner  *inner `parquet:"name=inner"`
	}
	type row struct {
		G *group `parquet:"name=g"`
	}
	rows := []row{{}, {G: &group{Number: 7}}, {G: &group{Inner: &inner{}}}, {G: &group{Inner: &inner{V: "hello"}}}}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriterFromWriterWithContext(t.Context(), &buf, new(row))
	require.NoError(t, err)
	for _, r := range rows {
		require.NoError(t, pw.WriteWithContext(t.Context(), r))
	}
	require.NoError(t, pw.WriteStopWithContext(t.Context()))

	t.Run("full", func(t *testing.T) {
		pr := openPartialTypeFile(t, buf.Bytes())
		got := make([]row, len(rows))
		require.NoError(t, pr.ReadWithContext(t.Context(), &got))
		require.Equal(t, rows, got)
	})
	t.Run("partial group", func(t *testing.T) {
		pr := openPartialTypeFile(t, buf.Bytes())
		got := make([]*group, len(rows))
		require.NoError(t, pr.ReadPartialWithContext(t.Context(), &got, partialTypePath("g")))
		require.Equal(t, []*group{nil, rows[1].G, rows[2].G, rows[3].G}, got)
	})
	t.Run("partial group containing only a variant", func(t *testing.T) {
		pr := openPartialTypeFile(t, buf.Bytes())
		got := make([]*inner, len(rows))
		path := common.PathToStr([]string{common.ParGoRootExName, "g", "inner"})
		require.NoError(t, pr.ReadPartialWithContext(t.Context(), &got, path))
		require.Equal(t, []*inner{nil, nil, rows[2].G.Inner, rows[3].G.Inner}, got)
	})
}

type (
	namedBool    bool
	namedInt32   int32
	namedInt64   int64
	namedFloat32 float32
	namedFloat64 float64
	namedString  string
	namedBytes   []byte
)

// namedTypeOf maps each built-in a column can hold to a type defined from it.
var namedTypeOf = map[reflect.Type]reflect.Type{
	reflect.TypeFor[bool]():    reflect.TypeFor[namedBool](),
	reflect.TypeFor[int32]():   reflect.TypeFor[namedInt32](),
	reflect.TypeFor[int64]():   reflect.TypeFor[namedInt64](),
	reflect.TypeFor[float32](): reflect.TypeFor[namedFloat32](),
	reflect.TypeFor[float64](): reflect.TypeFor[namedFloat64](),
	reflect.TypeFor[string]():  reflect.TypeFor[namedString](),
	reflect.TypeFor[[]byte]():  reflect.TypeFor[namedBytes](),
}

// withNamedTypes rebuilds t with every built-in replaced by its named type, keeping the tags.
func withNamedTypes(t reflect.Type) reflect.Type {
	if n, ok := namedTypeOf[t]; ok {
		return n
	}
	switch t.Kind() {
	case reflect.Pointer:
		return reflect.PointerTo(withNamedTypes(t.Elem()))
	case reflect.Slice:
		return reflect.SliceOf(withNamedTypes(t.Elem()))
	case reflect.Map:
		return reflect.MapOf(withNamedTypes(t.Key()), withNamedTypes(t.Elem()))
	case reflect.Struct:
		fields := make([]reflect.StructField, t.NumField())
		for i := range fields {
			fields[i] = t.Field(i)
			fields[i].Type = withNamedTypes(fields[i].Type)
		}
		return reflect.StructOf(fields)
	}
	return t
}

// convertDeep copies src into dt, the type withNamedTypes built from src's.
func convertDeep(src reflect.Value, dt reflect.Type) reflect.Value {
	switch src.Kind() {
	case reflect.Pointer:
		if src.IsNil() {
			return reflect.Zero(dt)
		}
		p := reflect.New(dt.Elem())
		p.Elem().Set(convertDeep(src.Elem(), dt.Elem()))
		return p
	case reflect.Slice:
		if src.Type().Elem().Kind() == reflect.Uint8 {
			return src.Convert(dt)
		}
		if src.IsNil() {
			return reflect.Zero(dt)
		}
		s := reflect.MakeSlice(dt, src.Len(), src.Len())
		for i := range src.Len() {
			s.Index(i).Set(convertDeep(src.Index(i), dt.Elem()))
		}
		return s
	case reflect.Map:
		m := reflect.MakeMap(dt)
		for iter := src.MapRange(); iter.Next(); {
			m.SetMapIndex(convertDeep(iter.Key(), dt.Key()), convertDeep(iter.Value(), dt.Elem()))
		}
		return m
	case reflect.Struct:
		s := reflect.New(dt).Elem()
		for i := range src.NumField() {
			s.Field(i).Set(convertDeep(src.Field(i), dt.Field(i).Type))
		}
		return s
	}
	return src.Convert(dt)
}

type namedParityInner struct {
	Dec int32  `parquet:"name=dec, type=INT32, convertedtype=DECIMAL, precision=9, scale=2"`
	Txt string `parquet:"name=txt, type=BYTE_ARRAY, convertedtype=UTF8"`
}

// namedParityRow has a column per physical type and annotation family, primitives before OptDec.
type namedParityRow struct {
	Bool     bool    `parquet:"name=bool, type=BOOLEAN, bloomfilter=true"`
	I32      int32   `parquet:"name=i32, type=INT32, bloomfilter=true"`
	I32Dec   int32   `parquet:"name=i32dec, type=INT32, convertedtype=DECIMAL, precision=9, scale=2"`
	I32DecL  int32   `parquet:"name=i32decl, type=INT32, logicaltype=DECIMAL, logicaltype.precision=9, logicaltype.scale=2"`
	Date     int32   `parquet:"name=date, type=INT32, convertedtype=DATE"`
	TimeMs   int32   `parquet:"name=timems, type=INT32, convertedtype=TIME_MILLIS"`
	TimeMsL  int32   `parquet:"name=timemsl, type=INT32, logicaltype=TIME, logicaltype.isadjustedtoutc=true, logicaltype.unit=MILLIS"`
	Int8     int32   `parquet:"name=int8, type=INT32, convertedtype=INT_8"`
	Uint16   int32   `parquet:"name=uint16, type=INT32, convertedtype=UINT_16"`
	Uint32   int32   `parquet:"name=uint32, type=INT32, convertedtype=UINT_32"`
	U8L      int32   `parquet:"name=u8l, type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=8, logicaltype.issigned=false"`
	I64      int64   `parquet:"name=i64, type=INT64, bloomfilter=true"`
	I64Dec   int64   `parquet:"name=i64dec, type=INT64, convertedtype=DECIMAL, precision=18, scale=2"`
	TimeUs   int64   `parquet:"name=timeus, type=INT64, convertedtype=TIME_MICROS"`
	TimeNsL  int64   `parquet:"name=timensl, type=INT64, logicaltype=TIME, logicaltype.isadjustedtoutc=false, logicaltype.unit=NANOS"`
	TsMs     int64   `parquet:"name=tsms, type=INT64, convertedtype=TIMESTAMP_MILLIS"`
	TsNsL    int64   `parquet:"name=tsnsl, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=true, logicaltype.unit=NANOS"`
	Uint64   int64   `parquet:"name=uint64, type=INT64, convertedtype=UINT_64"`
	Int96    string  `parquet:"name=int96, type=INT96"`
	F32      float32 `parquet:"name=f32, type=FLOAT, bloomfilter=true"`
	F64      float64 `parquet:"name=f64, type=DOUBLE"`
	F64Inf   float64 `parquet:"name=f64inf, type=DOUBLE"`
	BA       string  `parquet:"name=ba, type=BYTE_ARRAY, bloomfilter=true"`
	BABytes  []byte  `parquet:"name=babytes, type=BYTE_ARRAY"`
	UTF8     string  `parquet:"name=utf8, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Enum     string  `parquet:"name=enum, type=BYTE_ARRAY, convertedtype=ENUM"`
	JSON     string  `parquet:"name=json, type=BYTE_ARRAY, convertedtype=JSON"`
	BADec    string  `parquet:"name=badec, type=BYTE_ARRAY, convertedtype=DECIMAL, precision=20, scale=2"`
	FDec     []byte  `parquet:"name=fdec, type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, precision=10, scale=2, length=12"`
	UUID     string  `parquet:"name=uuid, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID"`
	F16      string  `parquet:"name=f16, type=FIXED_LEN_BYTE_ARRAY, length=2, logicaltype=FLOAT16"`
	Interval []byte  `parquet:"name=interval, type=FIXED_LEN_BYTE_ARRAY, convertedtype=INTERVAL, length=12"`
	Geom     []byte  `parquet:"name=geom, type=BYTE_ARRAY, logicaltype=GEOMETRY"`
	Geog     string  `parquet:"name=geog, type=BYTE_ARRAY, logicaltype=GEOGRAPHY"`
	FLBA     string  `parquet:"name=flba, type=FIXED_LEN_BYTE_ARRAY, length=4"`

	OptDec  *int32             `parquet:"name=optdec, type=INT32, convertedtype=DECIMAL, precision=9, scale=2"`
	OptNil  *int64             `parquet:"name=optnil, type=INT64, convertedtype=TIMESTAMP_MILLIS"`
	ListDec []int32            `parquet:"name=listdec, type=LIST, valuetype=INT32, valueconvertedtype=DECIMAL, valueprecision=9, valuescale=2"`
	ListStr []string           `parquet:"name=liststr, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
	Rep     []int64            `parquet:"name=rep, type=INT64, convertedtype=TIMESTAMP_MICROS, repetitiontype=REPEATED"`
	Map     map[string]int32   `parquet:"name=map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32, valueconvertedtype=DECIMAL, valueprecision=9, valuescale=2"`
	Nested  namedParityInner   `parquet:"name=nested"`
	NestedL []namedParityInner `parquet:"name=nestedl, type=LIST"`
}

// TestRoundTrip_NamedTypesMatchBuiltins checks that types defined from built-ins write, read and render as the built-ins do.
func TestRoundTrip_NamedTypesMatchBuiltins(t *testing.T) {
	pointWKB := []byte{1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f, 0, 0, 0, 0, 0, 0, 0, 0x40}
	int96 := "\x00\x60\xfd\x4b\x32\x29\x00\x00\x59\x68\x25\x00"
	fdec := []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0}
	interval := []byte{1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0}
	dec := int32(256)
	builtinRows := []namedParityRow{
		{
			Bool: true, I32: 7, I32Dec: 256, I32DecL: -256, Date: 19723, TimeMs: 3723004, TimeMsL: 3723004,
			Int8: -5, Uint16: 60000, Uint32: -1, U8L: 255,
			I64: 9, I64Dec: -12345, TimeUs: 3723004005, TimeNsL: 3723004005006,
			TsMs: 1700000000123, TsNsL: 1700000000123456789, Uint64: -1,
			Int96: int96, F32: 1.5, F64: -2.25, F64Inf: math.Inf(1),
			BA: "raw\xff", BABytes: []byte{0, 1, 2}, UTF8: "héllo", Enum: "RED", JSON: `{"a":1}`,
			BADec: "\x01\x00", FDec: fdec, UUID: "0123456789abcdef", F16: "\x00\x3c", Interval: interval,
			Geom: pointWKB, Geog: string(pointWKB), FLBA: "abcd",
			OptDec: &dec, ListDec: []int32{1, 256}, ListStr: []string{"a", "b"}, Rep: []int64{1, 2},
			Map: map[string]int32{"k": 256}, Nested: namedParityInner{Dec: 256, Txt: "in"},
			NestedL: []namedParityInner{{Dec: 1, Txt: "x"}},
		},
		// Distinct values make the statistics and bloom filters depend on more than one row.
		{I32: 8, I64: 10, F32: 2.5, BA: "b", Int96: int96, FDec: fdec, UUID: "fedcba9876543210", F16: "\x00\xbc", Interval: interval, FLBA: "wxyz"},
	}
	namedRowType := withNamedTypes(reflect.TypeFor[namedParityRow]())
	builtinAny := make([]any, len(builtinRows))
	namedRows := make([]any, len(builtinRows))
	for i, row := range builtinRows {
		builtinAny[i] = row
		namedRows[i] = convertDeep(reflect.ValueOf(row), namedRowType).Interface()
	}

	writeRows := func(obj any, rows []any) []byte {
		fw := buffer.NewBufferWriter()
		pw, err := writer.NewParquetWriterWithContext(t.Context(), fw, obj)
		require.NoError(t, err)
		for _, row := range rows {
			require.NoError(t, pw.WriteWithContext(t.Context(), row))
		}
		require.NoError(t, pw.WriteStopWithContext(t.Context()))
		return fw.Bytes()
	}
	builtinFile := writeRows(new(namedParityRow), builtinAny)
	namedFile := writeRows(reflect.New(namedRowType).Interface(), namedRows)

	t.Run("write", func(t *testing.T) {
		// Byte equality covers values, statistics, dictionaries and bloom filters at once.
		require.Equal(t, builtinFile, namedFile)
	})

	t.Run("read", func(t *testing.T) {
		readRows := func(file []byte, obj any, rowType reflect.Type) reflect.Value {
			pr, err := NewParquetReaderWithContext(t.Context(), buffer.NewBufferReaderFromBytes(file), obj)
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop() }()
			rows := reflect.New(reflect.SliceOf(rowType))
			rows.Elem().Set(reflect.MakeSlice(reflect.SliceOf(rowType), len(namedRows), len(namedRows)))
			require.NoError(t, pr.ReadWithContext(t.Context(), rows.Interface()))
			return rows.Elem()
		}
		// The built-in read is the reference: an absent list reads back empty for both.
		want := readRows(builtinFile, new(namedParityRow), reflect.TypeFor[namedParityRow]())
		got := readRows(namedFile, reflect.New(namedRowType).Interface(), namedRowType)
		for i := range namedRows {
			require.Equal(t, convertDeep(want.Index(i), namedRowType).Interface(), got.Index(i).Interface())
		}
	})

	sh, err := schema.NewSchemaHandlerFromStruct(new(namedParityRow))
	require.NoError(t, err)
	requireSameRendering := func(t *testing.T, want, got any, wantErr, gotErr error, msg string) {
		t.Helper()
		require.Equal(t, fmt.Sprint(wantErr), fmt.Sprint(gotErr), msg)
		wantJSON, err := json.Marshal(want)
		require.NoError(t, err)
		gotJSON, err := json.Marshal(got)
		require.NoError(t, err)
		require.JSONEq(t, string(wantJSON), string(gotJSON), msg)
	}

	t.Run("convert to JSON friendly", func(t *testing.T) {
		for _, enforceUTF8 := range []bool{false, true} {
			for i := range builtinRows {
				want, wantErr := marshal.ConvertToJSONFriendly(builtinAny[i], sh, marshal.WithEnforceUTF8(enforceUTF8))
				got, gotErr := marshal.ConvertToJSONFriendly(namedRows[i], sh, marshal.WithEnforceUTF8(enforceUTF8))
				requireSameRendering(t, want, got, wantErr, gotErr, fmt.Sprintf("row %d, enforceUTF8=%v", i, enforceUTF8))
			}
		}
	})

	t.Run("convert value", func(t *testing.T) {
		builtin, named := reflect.ValueOf(builtinRows[0]), reflect.ValueOf(namedRows[0])
		for i := range builtin.NumField() {
			field := builtin.Type().Field(i)
			if field.Name == "OptDec" {
				break
			}
			index, ok := sh.MapIndex[common.ParGoRootInName+common.ParGoPathDelimiter+field.Name]
			require.True(t, ok, field.Name)
			for _, mode := range []types.ValueMode{types.ValueModeInterpreted, types.ValueModeRaw} {
				opt := types.WithValueMode(mode)
				want, wantErr := types.ConvertValue(builtin.Field(i).Interface(), sh.SchemaElements[index], opt)
				got, gotErr := types.ConvertValue(named.Field(i).Interface(), sh.SchemaElements[index], opt)
				requireSameRendering(t, want, got, wantErr, gotErr, fmt.Sprintf("%s, %v", field.Name, mode))
			}
		}
	})
}

// integerKindRow holds each column in its physical type; TestRoundTrip_IntegerKindsMatchColumnTypes rebuilds it with other kinds.
type integerKindRow struct {
	I8   int32 `parquet:"name=i8, type=INT32, convertedtype=INT_8"`
	I16  int32 `parquet:"name=i16, type=INT32, convertedtype=DECIMAL, precision=4, scale=2"`
	U8   int32 `parquet:"name=u8, type=INT32, convertedtype=UINT_8"`
	U16  int32 `parquet:"name=u16, type=INT32, logicaltype=DATE"`
	U32  int32 `parquet:"name=u32, type=INT32, convertedtype=UINT_32"`
	I64  int32 `parquet:"name=i64, type=INT32, convertedtype=TIME_MILLIS"`
	I32  int64 `parquet:"name=i32, type=INT64, convertedtype=TIMESTAMP_MILLIS"`
	U64  int64 `parquet:"name=u64, type=INT64, convertedtype=UINT_64"`
	U32W int64 `parquet:"name=u32w, type=INT64, convertedtype=DECIMAL, precision=18, scale=2"`
}

// TestRoundTrip_IntegerKindsMatchColumnTypes checks that fixed-size integers of other kinds write, read and render as the column's own type.
func TestRoundTrip_IntegerKindsMatchColumnTypes(t *testing.T) {
	kinds := []reflect.Type{
		reflect.TypeFor[int8](), reflect.TypeFor[int16](), reflect.TypeFor[uint8](), reflect.TypeFor[uint16](), reflect.TypeFor[uint32](),
		reflect.TypeFor[int64](), reflect.TypeFor[int32](), reflect.TypeFor[uint64](), reflect.TypeFor[uint32](),
	}
	columnType := reflect.TypeFor[integerKindRow]()
	fields := make([]reflect.StructField, columnType.NumField())
	for i := range fields {
		fields[i] = columnType.Field(i)
		fields[i].Type = kinds[i]
	}
	kindType := reflect.StructOf(fields)

	columnRows := []integerKindRow{
		{I8: -5, I16: -1234, U8: 200, U16: 19723, U32: -1, I64: 3723004, I32: 7, U64: -1, U32W: 256},
		{I8: 127, I16: 9999, U8: 0, U16: 0, U32: 1 << 30, I64: 0, I32: -7, U64: 1 << 40, U32W: 0},
	}
	columnAny := make([]any, len(columnRows))
	kindAny := make([]any, len(columnRows))
	for i, row := range columnRows {
		columnAny[i] = row
		src, dst := reflect.ValueOf(row), reflect.New(kindType).Elem()
		for f := range fields {
			// Convert keeps the bit pattern, so -1 at UINT_32 becomes the uint32 it stands for.
			dst.Field(f).Set(src.Field(f).Convert(kinds[f]))
		}
		kindAny[i] = dst.Interface()
	}

	writeRows := func(obj any, rows []any) []byte {
		fw := buffer.NewBufferWriter()
		pw, err := writer.NewParquetWriterWithContext(t.Context(), fw, obj)
		require.NoError(t, err)
		for _, row := range rows {
			require.NoError(t, pw.WriteWithContext(t.Context(), row))
		}
		require.NoError(t, pw.WriteStopWithContext(t.Context()))
		return fw.Bytes()
	}
	columnFile := writeRows(new(integerKindRow), columnAny)
	kindFile := writeRows(reflect.New(kindType).Interface(), kindAny)

	t.Run("write", func(t *testing.T) {
		require.Equal(t, columnFile, kindFile)
	})

	t.Run("read", func(t *testing.T) {
		pr, err := NewParquetReaderWithContext(t.Context(), buffer.NewBufferReaderFromBytes(kindFile), reflect.New(kindType).Interface())
		require.NoError(t, err)
		defer func() { _ = pr.ReadStop() }()
		got := reflect.New(reflect.SliceOf(kindType))
		got.Elem().Set(reflect.MakeSlice(reflect.SliceOf(kindType), len(kindAny), len(kindAny)))
		require.NoError(t, pr.ReadWithContext(t.Context(), got.Interface()))
		for i, want := range kindAny {
			require.Equal(t, want, got.Elem().Index(i).Interface())
		}
	})

	t.Run("convert to JSON friendly", func(t *testing.T) {
		sh, err := schema.NewSchemaHandlerFromStruct(new(integerKindRow))
		require.NoError(t, err)
		for i := range columnAny {
			want, err := marshal.ConvertToJSONFriendly(columnAny[i], sh)
			require.NoError(t, err)
			got, err := marshal.ConvertToJSONFriendly(kindAny[i], sh)
			require.NoError(t, err)
			wantJSON, err := json.Marshal(want)
			require.NoError(t, err)
			gotJSON, err := json.Marshal(got)
			require.NoError(t, err)
			require.JSONEq(t, string(wantJSON), string(gotJSON))
		}
	})
}

// TestRoundTrip_UINT32IntoWiderField pins that a UINT_32 read into a wider field is the number written, not its sign extension.
func TestRoundTrip_UINT32IntoWiderField(t *testing.T) {
	type row struct {
		U64 uint64 `parquet:"name=u64, type=INT32, convertedtype=UINT_32"`
		I64 int64  `parquet:"name=i64, type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=32, logicaltype.issigned=false"`
		I32 int32  `parquet:"name=i32, type=INT32, convertedtype=UINT_32"`
		Any any    `parquet:"name=any, type=INT32, convertedtype=UINT_32"`
	}
	fw := buffer.NewBufferWriter()
	pw, err := writer.NewParquetWriterWithContext(t.Context(), fw, new(row))
	require.NoError(t, err)
	written := row{U64: math.MaxUint32, I64: math.MaxUint32, I32: -1, Any: int32(-1)}
	require.NoError(t, pw.WriteWithContext(t.Context(), written))
	require.NoError(t, pw.WriteStopWithContext(t.Context()))

	pr, err := NewParquetReaderWithContext(t.Context(), buffer.NewBufferReaderFromBytes(fw.Bytes()), new(row))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()
	got := make([]row, 1)
	require.NoError(t, pr.ReadWithContext(t.Context(), &got))
	// An int32 field and an any keep the stored bit pattern, as they always have.
	require.Equal(t, written, got[0])
}

func TestReadIntegerOutOfRange(t *testing.T) {
	type sourceRow struct {
		Count int32 `parquet:"name=count, type=INT32"`
	}
	type destRow struct {
		Count int8 `parquet:"name=count, type=INT32"`
	}
	fw := buffer.NewBufferWriter()
	pw, err := writer.NewParquetWriterWithContext(t.Context(), fw, new(sourceRow))
	require.NoError(t, err)
	require.NoError(t, pw.WriteWithContext(t.Context(), sourceRow{Count: 1000}))
	require.NoError(t, pw.WriteWithContext(t.Context(), sourceRow{Count: 42}))
	require.NoError(t, pw.WriteStopWithContext(t.Context()))

	pr, err := NewParquetReaderWithContext(t.Context(), buffer.NewBufferReaderFromBytes(fw.Bytes()), new(destRow))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()
	rows := make([]destRow, 1)
	require.ErrorContains(t, pr.ReadWithContext(t.Context(), &rows), "integer value 1000 out of range for int8")
	// The failed row is consumed, so a caller that logs the error and reads on gets the next one.
	require.NoError(t, pr.ReadWithContext(t.Context(), &rows))
	require.Equal(t, []destRow{{Count: 42}}, rows)
}

func TestReadUint64Destinations(t *testing.T) {
	type row struct {
		Value uint64 `parquet:"name=value, type=INT64, convertedtype=UINT_64"`
	}
	fw := buffer.NewBufferWriter()
	pw, err := writer.NewParquetWriterWithContext(t.Context(), fw, new(row))
	require.NoError(t, err)
	require.NoError(t, pw.WriteWithContext(t.Context(), row{Value: math.MaxUint64}))
	require.NoError(t, pw.WriteStopWithContext(t.Context()))

	for _, tc := range []struct {
		destination reflect.Type
		want        any
		overflow    bool
	}{
		{reflect.TypeFor[float32](), float32(math.MaxUint64), false},
		{reflect.TypeFor[float64](), float64(math.MaxUint64), false},
		{reflect.TypeFor[uint64](), uint64(math.MaxUint64), false},
		{reflect.TypeFor[int64](), int64(-1), false},
		{reflect.TypeFor[any](), int64(-1), false},
		{reflect.TypeFor[int32](), int32(0), true},
		{reflect.TypeFor[uint32](), uint32(0), true},
	} {
		field := reflect.TypeFor[row]().Field(0)
		field.Type = tc.destination
		t.Run(field.Type.String(), func(t *testing.T) {
			dest := reflect.StructOf([]reflect.StructField{field})
			pr, err := NewParquetReaderWithContext(t.Context(), buffer.NewBufferReaderFromBytes(fw.Bytes()), reflect.New(dest).Interface())
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop() }()
			rows := reflect.New(reflect.SliceOf(dest))
			rows.Elem().Set(reflect.MakeSlice(rows.Elem().Type(), 1, 1))
			err = pr.ReadWithContext(t.Context(), rows.Interface())
			if tc.overflow {
				require.ErrorContains(t, err, "18446744073709551615 out of range for "+field.Type.String())
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, rows.Elem().Index(0).Field(0).Interface())
		})
	}
}

func TestReadOptionalVariantPointers(t *testing.T) {
	type group[T any] struct {
		V T `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	type row[T any] struct {
		V T         `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
		G *group[T] `parquet:"name=g"`
	}
	null := types.Variant{Metadata: types.EncodeVariantMetadata(nil), Value: types.EncodeVariantNull()}
	input := []row[any]{{G: &group[any]{}}, {V: null, G: &group[any]{V: null}}}
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriterFromWriterWithContext(t.Context(), &buf, new(row[any]))
	require.NoError(t, err)
	for _, r := range input {
		require.NoError(t, pw.WriteWithContext(t.Context(), r))
	}
	require.NoError(t, pw.WriteStopWithContext(t.Context()))

	var decoded any
	decodedRows := make([]row[*any], len(input))
	rawRows := make([]row[*types.Variant], len(input))
	for _, tc := range []struct {
		name      string
		dst, want any
	}{
		{"decoded", &decodedRows, &[]row[*any]{{G: &group[*any]{}}, {V: &decoded, G: &group[*any]{V: &decoded}}}},
		{"raw", &rawRows, &[]row[*types.Variant]{{G: &group[*types.Variant]{}}, {V: &null, G: &group[*types.Variant]{V: &null}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pr := openPartialTypeFile(t, buf.Bytes())
			require.NoError(t, pr.ReadWithContext(t.Context(), tc.dst))
			require.Equal(t, tc.want, tc.dst)
		})
	}
	decodedValues := make([]*any, len(input))
	rawValues := make([]*types.Variant, len(input))
	for _, tc := range []struct {
		name      string
		dst, want any
	}{
		{"partial column decoded", &decodedValues, &[]*any{nil, &decoded}},
		{"partial column raw", &rawValues, &[]*types.Variant{nil, &null}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pr := openPartialTypeFile(t, buf.Bytes())
			require.NoError(t, pr.ReadPartialWithContext(t.Context(), tc.dst, partialTypePath("v")))
			require.Equal(t, tc.want, tc.dst)
		})
	}
	t.Run("inferred partial group", func(t *testing.T) {
		pr := openPartialTypeFile(t, buf.Bytes())
		got, err := pr.ReadPartialByNumberWithContext(t.Context(), 2, partialTypePath("g"))
		require.NoError(t, err)
		require.Len(t, got, 2)
		for i, r := range got {
			g := reflect.Indirect(reflect.ValueOf(r))
			require.True(t, g.IsValid())
			v, ok := g.FieldByName("V").Interface().(*any)
			require.True(t, ok)
			if i == 0 {
				require.Nil(t, v)
			} else {
				require.NotNil(t, v)
				require.Nil(t, *v)
			}
		}
	})
}

func TestReadRejectsInvalidDestination(t *testing.T) {
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop()) }()
	for name, dst := range map[string]any{
		"struct_pointer":    new(Record),
		"slice_value":       []Record{{}},
		"nil_slice_pointer": (*[]Record)(nil),
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, pr.Read(dst), "non-nil pointer to a slice")
		})
	}
	var empty []Record
	require.NoError(t, pr.Read(&empty))
	got := make([]Record, 1)
	require.NoError(t, pr.Read(&got))
	require.Equal(t, "0", got[0].Str1)
}

// TestReadErrorConsumesBatch pins that a read failing to unmarshal consumes its batch, as in v3.13.2, and leaves the destination unchanged.
func TestReadErrorConsumesBatch(t *testing.T) {
	type row struct {
		Name   string  `parquet:"name=name, type=BYTE_ARRAY"`
		Values []int32 `parquet:"name=values, type=INT32, repetitiontype=REPEATED"`
	}
	want := []row{{"first", []int32{1, 2}}, {"second", []int32{3}}, {"third", []int32{4, 5, 6}}}
	ctx := t.Context()
	f := buffer.NewBufferWriter()
	pw, err := writer.NewParquetWriterWithContext(ctx, f, new(row))
	require.NoError(t, err)
	for _, r := range want {
		require.NoError(t, pw.WriteWithContext(ctx, r))
	}
	require.NoError(t, pw.WriteStopWithContext(ctx))
	for _, tc := range []struct {
		name  string
		batch int
	}{
		{"one", 1},
		{"two", 2},
		{"past_end", len(want) + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(f.Bytes()), new(row))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStopWithContext(ctx)) }()
			bad := make([]int32, tc.batch)
			require.ErrorContains(t, pr.ReadWithContext(ctx, &bad), "cannot convert")
			require.Equal(t, make([]int32, tc.batch), bad)
			for _, r := range want[min(tc.batch, len(want)):] {
				got := make([]row, 1)
				require.NoError(t, pr.ReadWithContext(ctx, &got))
				require.Equal(t, []row{r}, got)
			}
			got := make([]row, 1)
			require.NoError(t, pr.ReadWithContext(ctx, &got))
			require.Empty(t, got)
		})
	}

	t.Run("partial", func(t *testing.T) {
		pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(f.Bytes()), new(row))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStopWithContext(ctx)) }()
		path := common.PathToStr([]string{pr.SchemaHandler.GetRootInName(), "Name"})
		bad := make([]int32, 2)
		require.ErrorContains(t, pr.ReadPartialWithContext(ctx, &bad, path), "cannot convert")
		names := make([]string, 2)
		require.NoError(t, pr.ReadPartialWithContext(ctx, &names, path))
		require.Equal(t, []string{"third"}, names)
	})
}

type cancelDuringRead struct {
	source.ParquetFileReader
	cancel  context.CancelFunc
	partial bool
}

func (r cancelDuringRead) ReadContext(ctx context.Context, p []byte) (int, error) {
	if r.partial {
		p = p[:1]
	}
	n, err := r.Read(p)
	r.cancel()
	if r.partial {
		return n, ctx.Err()
	}
	return n, err
}

type cancellationRow struct {
	A int32 `parquet:"name=a, type=INT32"`
	B int32 `parquet:"name=b, type=INT32"`
	C int32 `parquet:"name=c, type=INT32"`
}

func newCancellationReader(t *testing.T) *ParquetReader {
	t.Helper()
	ctx := t.Context()
	f := buffer.NewBufferWriter()
	pw, err := writer.NewParquetWriterWithContext(ctx, f, new(cancellationRow), writer.WithNP(1))
	require.NoError(t, err)
	for i := range int32(8) {
		require.NoError(t, pw.WriteWithContext(ctx, cancellationRow{i, i, i}))
		if i == 3 {
			require.NoError(t, pw.FlushWithContext(ctx, true))
		}
	}
	require.NoError(t, pw.WriteStopWithContext(ctx))
	pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(f.Bytes()), new(cancellationRow), WithNP(1))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pr.ReadStopWithContext(context.Background())) })
	return pr
}

func TestReadRetriesAfterCancellation(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial_page_%t", partial), func(t *testing.T) {
			ctx := t.Context()
			pr := newCancellationReader(t)
			got := make([]cancellationRow, 1)
			require.NoError(t, pr.ReadWithContext(ctx, &got))
			readCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			for _, cb := range pr.ColumnBuffers {
				cb.PFile = cancelDuringRead{cb.PFile, cancel, partial}
			}
			batch := make([]cancellationRow, 4)
			err := pr.ReadWithContext(readCtx, &batch)
			require.ErrorIs(t, err, context.Canceled)
			next := int32(1)
			if partial {
				require.ErrorIs(t, err, ErrResetRequired)
				requireResetForCursorOperations(t, pr)
				require.NoError(t, pr.ResetWithContext(ctx))
				next = 0
			} else {
				require.NotErrorIs(t, err, ErrResetRequired)
			}
			for i := next; i < 8; i++ {
				require.NoError(t, pr.ReadWithContext(ctx, &got))
				require.Equal(t, []cancellationRow{{i, i, i}}, got)
			}
		})
	}
}

func TestReadNumericConversions(t *testing.T) {
	const invalidFloat = "out of range"
	type smallInt int8
	type smallFloat float32
	type textField string
	for _, tc := range []struct {
		name, physical     string
		value, destination any
		wantError          string
	}{
		{"signed min", "DOUBLE", -128.0, smallInt(-128), ""},
		{"signed max", "DOUBLE", 127.0, smallInt(127), ""},
		{"below signed min", "DOUBLE", -129.0, int8(0), invalidFloat},
		{"above signed max", "DOUBLE", 1e10, int8(0), invalidFloat},
		{"fraction truncates", "DOUBLE", 1.9, int8(1), ""},
		{"negative fraction truncates", "DOUBLE", -1.9, int8(-1), ""},
		{"fraction truncating into range", "DOUBLE", 255.9, uint8(255), ""},
		{"negative fraction to unsigned zero", "DOUBLE", -0.5, uint8(0), ""},
		{"negative fraction below unsigned", "DOUBLE", -1.5, uint8(0), invalidFloat},
		{"NaN", "DOUBLE", math.NaN(), int32(0), invalidFloat},
		{"positive infinity", "FLOAT", float32(math.Inf(1)), int16(0), invalidFloat},
		{"negative infinity", "DOUBLE", math.Inf(-1), uint64(0), invalidFloat},
		{"negative unsigned", "FLOAT", float32(-1), uint16(0), invalidFloat},
		{"negative zero", "DOUBLE", math.Copysign(0, -1), uint32(0), ""},
		{"unsigned max", "FLOAT", float32(255), uint8(255), ""},
		{"signed 64 min", "DOUBLE", -0x1p63, int64(math.MinInt64), ""},
		{"signed 64 overflow", "DOUBLE", 0x1p63, int64(0), invalidFloat},
		{"unsigned 64 near max", "DOUBLE", math.Nextafter(0x1p64, 0), uint64(0xfffffffffffff800), ""},
		{"unsigned 64 overflow", "DOUBLE", 0x1p64, uint64(0), invalidFloat},
		{"double rounds into float32", "DOUBLE", 1.9, smallFloat(1.9), ""},
		{"double at float32 max", "DOUBLE", float64(math.MaxFloat32), float32(math.MaxFloat32), ""},
		{"double rounding down to float32 max", "DOUBLE", math.Nextafter(math.MaxFloat32, math.Inf(1)), float32(math.MaxFloat32), ""},
		{"double rounding up to float32 infinity", "DOUBLE", math.MaxFloat32 + 0x1p103, float32(0), invalidFloat},
		{"double above float32", "DOUBLE", 1e300, float32(0), invalidFloat},
		{"double below float32", "DOUBLE", -1e300, smallFloat(0), invalidFloat},
		{"infinity into float32", "DOUBLE", math.Inf(-1), float32(math.Inf(-1)), ""},
		{"integer to string", "INT32", int32(65), "", "cannot convert value of type int32 to type string"},
		{"integer to named string", "INT64", int64(65), textField(""), "cannot convert value of type int64 to type reader.textField"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field := reflect.StructField{Name: "Value", Type: reflect.TypeOf(tc.value), Tag: reflect.StructTag(fmt.Sprintf(`parquet:"name=value, type=%s"`, tc.physical))}
			src := reflect.New(reflect.StructOf([]reflect.StructField{field}))
			src.Elem().Field(0).Set(reflect.ValueOf(tc.value))
			var buf bytes.Buffer
			pw, err := writer.NewParquetWriterFromWriterWithContext(t.Context(), &buf, src.Interface())
			require.NoError(t, err)
			require.NoError(t, pw.WriteWithContext(t.Context(), src.Interface()))
			require.NoError(t, pw.WriteStopWithContext(t.Context()))

			field.Type = reflect.TypeOf(tc.destination)
			dst := reflect.StructOf([]reflect.StructField{field})
			pr, err := NewParquetReaderWithContext(t.Context(), buffer.NewBufferReaderFromBytes(buf.Bytes()), reflect.New(dst).Interface())
			require.NoError(t, err)
			defer func() { _ = pr.ReadStop() }()
			rows := reflect.New(reflect.SliceOf(dst))
			rows.Elem().Set(reflect.MakeSlice(rows.Elem().Type(), 1, 1))
			err = pr.ReadWithContext(t.Context(), rows.Interface())
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.destination, rows.Elem().Index(0).Field(0).Interface())
		})
	}
}

func TestReadNamesTruncatedColumn(t *testing.T) {
	type field struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	type customer struct {
		Literal int32 `parquet:"name=field.id, type=INT32"`
		Nested  field `parquet:"name=field"`
	}
	type row struct {
		Customer customer `parquet:"name=customer"`
	}

	ctx := t.Context()
	f := buffer.NewBufferWriter()
	pw, err := writer.NewParquetWriterWithContext(ctx, f, new(row))
	require.NoError(t, err)
	require.NoError(t, pw.WriteWithContext(ctx, row{}))
	require.NoError(t, pw.WriteStopWithContext(ctx))

	for column, name := range []string{`customer."field.id"`, "customer.field.id"} {
		t.Run(name, func(t *testing.T) {
			// The chunk declares a second value after its only page.
			data := rewriteFooter(t, f.Bytes(), func(footer *parquet.FileMetaData) {
				footer.RowGroups[0].Columns[column].MetaData.NumValues++
			})
			pr, err := NewParquetReaderWithContext(ctx, buffer.NewBufferReaderFromBytes(data), new(row))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStopWithContext(ctx)) }()
			rows := make([]row, 1)
			err = pr.ReadWithContext(ctx, &rows)
			require.ErrorIs(t, err, io.EOF)
			require.ErrorIs(t, err, ErrResetRequired)
			require.ErrorContains(t, err, "column "+name+": read rows: read page: truncated column chunk")
		})
	}
}
