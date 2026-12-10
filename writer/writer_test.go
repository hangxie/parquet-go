package writer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/reader"
	"github.com/hangxie/parquet-go/v3/source"
	"github.com/hangxie/parquet-go/v3/source/buffer"
	"github.com/hangxie/parquet-go/v3/source/writerfile"
)

func TestParquetWriterContextCancellation(t *testing.T) {
	type row struct {
		Value int64 `parquet:"name=value, type=INT64"`
	}

	tests := []struct {
		name string
		run  func(context.Context, source.ParquetFileWriter) error
	}{
		{
			name: "constructor",
			run: func(ctx context.Context, file source.ParquetFileWriter) error {
				_, err := NewParquetWriterWithContext(ctx, file, new(row), WithNP(1))
				return err
			},
		},
		{
			name: "write",
			run: func(ctx context.Context, file source.ParquetFileWriter) error {
				pw, err := NewParquetWriter(file, new(row), WithNP(1))
				require.NoError(t, err)
				return pw.WriteWithContext(ctx, row{Value: 1})
			},
		},
		{
			name: "flush",
			run: func(ctx context.Context, file source.ParquetFileWriter) error {
				pw, err := NewParquetWriter(file, new(row), WithNP(1))
				require.NoError(t, err)
				return pw.FlushWithContext(ctx, true)
			},
		},
		{
			name: "stop",
			run: func(ctx context.Context, file source.ParquetFileWriter) error {
				pw, err := NewParquetWriter(file, new(row), WithNP(1))
				require.NoError(t, err)
				return pw.WriteStopWithContext(ctx)
			},
		},
		{
			name: "CSV constructor",
			run: func(ctx context.Context, file source.ParquetFileWriter) error {
				_, err := NewCSVWriterWithContext(ctx, nil, file)
				return err
			},
		},
		{
			name: "JSON constructor",
			run: func(ctx context.Context, file source.ParquetFileWriter) error {
				_, err := NewJSONWriterWithContext(ctx, "", file)
				return err
			},
		},
		{
			name: "Arrow constructor",
			run: func(ctx context.Context, file source.ParquetFileWriter) error {
				_, err := NewArrowWriterWithContext(ctx, nil, file)
				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			err := tt.run(ctx, writerfile.NewWriterFile(new(bytes.Buffer)))
			require.ErrorIs(t, err, context.Canceled)
		})
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := NewParquetWriterFromWriterWithContext(ctx, new(bytes.Buffer), new(row))
	require.ErrorIs(t, err, context.Canceled)
	_, err = NewCSVWriterFromWriterWithContext(ctx, nil, new(bytes.Buffer))
	require.ErrorIs(t, err, context.Canceled)
	_, err = NewJSONWriterFromWriterWithContext(ctx, "", new(bytes.Buffer))
	require.ErrorIs(t, err, context.Canceled)
	_, err = NewArrowWriterFromWriterWithContext(ctx, nil, new(bytes.Buffer))
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, new(CSVWriter).WriteStringWithContext(ctx, nil), context.Canceled)
	require.ErrorIs(t, new(ArrowWriter).WriteArrowWithContext(ctx, nil), context.Canceled)
	nilCtx := map[string]context.Context{}["missing"]
	_, err = NewParquetWriterWithContext(nilCtx, writerfile.NewWriterFile(new(bytes.Buffer)), new(row))
	require.ErrorContains(t, err, "context is nil")
}

func TestWriteStopWithContextCanceledFinalizesFile(t *testing.T) {
	type row struct {
		Value int64 `parquet:"name=value, type=INT64"`
	}

	file := buffer.NewBufferWriter()
	pw, err := NewParquetWriter(file, new(row), WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.Write(row{Value: 42}))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, pw.WriteStopWithContext(ctx), context.Canceled)
	require.NoError(t, pw.WriteStop())

	//nolint:staticcheck
	pr, err := reader.NewParquetReader(buffer.NewBufferReaderFromBytes(file.Bytes()), new(row), reader.WithNP(1))
	require.NoError(t, err)
	//nolint:staticcheck
	defer func() { require.NoError(t, pr.ReadStopWithContext(t.Context())) }()
	rows := make([]row, 1)
	//nolint:staticcheck
	require.NoError(t, pr.Read(&rows))
	require.Equal(t, int64(42), rows[0].Value)
}

type contextTrackingWriter struct {
	bytes.Buffer
	contexts []context.Context
}

func (w *contextTrackingWriter) WriteContext(ctx context.Context, p []byte) (int, error) {
	w.contexts = append(w.contexts, ctx)
	return w.Write(p)
}

func (w *contextTrackingWriter) Close() error { return nil }

func (w *contextTrackingWriter) Create(string) (source.ParquetFileWriter, error) { return w, nil }

func TestParquetWriterWithContext(t *testing.T) {
	type row struct {
		Value int64 `parquet:"name=value, type=INT64"`
	}
	type contextKey struct{}

	file := new(contextTrackingWriter)
	constructorCtx := context.WithValue(context.Background(), contextKey{}, "constructor")
	pw, err := NewParquetWriterWithContext(constructorCtx, file, new(row), WithNP(1))
	require.NoError(t, err)
	require.NotEmpty(t, file.contexts)
	require.Equal(t, "constructor", file.contexts[0].Value(contextKey{}))

	file.contexts = nil
	require.NoError(t, pw.Write(row{Value: 1}))
	require.Equal(t, "constructor", pw.context().Value(contextKey{}))

	file.contexts = nil
	stopCtx := context.WithValue(context.Background(), contextKey{}, "stop")
	require.NoError(t, pw.WriteStopWithContext(stopCtx))
	require.NotEmpty(t, file.contexts)
	for _, got := range file.contexts {
		require.Equal(t, "stop", got.Value(contextKey{}))
	}
}

func readColumnIndex(pf source.ParquetFileReader, offset int64) (*parquet.ColumnIndex, error) {
	colIdx := parquet.NewColumnIndex()
	tpf := thrift.NewTCompactProtocolFactoryConf(nil)
	triftReader, err := source.ConvertToThriftReaderWithContext(context.Background(), pf, offset)
	if err != nil {
		return nil, err
	}
	protocol := tpf.GetProtocol(triftReader)
	err = colIdx.Read(context.Background(), protocol)
	if err != nil {
		return nil, err
	}
	return colIdx, nil
}

// Helper function to create a parquet writer with buffer for testing
func createTestParquetWriter(schema any, opts ...WriterOption) (*ParquetWriter, *bytes.Buffer, error) {
	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	pw, err := NewParquetWriter(fw, schema, opts...)
	return pw, &buf, err
}

// Helper function to create a parquet reader from buffer
func createTestParquetReader(buf []byte, schema any, opts ...reader.ReaderOption) (*reader.ParquetReader, source.ParquetFileReader, error) {
	pf := buffer.NewBufferReaderFromBytesNoAlloc(buf)
	//nolint:staticcheck
	pr, err := reader.NewParquetReader(pf, schema, opts...)
	return pr, pf, err
}

type test struct {
	ColA string `parquet:"name=col_a, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	ColB string `parquet:"name=col_b, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
}

var errWrite = errors.New("test error")

type invalidFileWriter struct {
	source.ParquetFileWriter
}

func (m *invalidFileWriter) Write(data []byte) (n int, err error) {
	return 0, errWrite
}

// firstSuccessThenFail writes succeed once (PAR1 magic) then always fail.
type firstSuccessThenFail struct {
	written bool
}

func (w *firstSuccessThenFail) Write(data []byte) (int, error) {
	if w.written {
		return 0, errWrite
	}
	w.written = true
	return len(data), nil
}

func (w *firstSuccessThenFail) Close() error { return nil }
func (w *firstSuccessThenFail) Create(_ string) (source.ParquetFileWriter, error) {
	return w, nil
}

func TestParquetWriter(t *testing.T) {
	t.Run("double_write_stop", func(t *testing.T) {
		pw, buf, err := createTestParquetWriter(new(test), WithNP(1))
		require.NoError(t, err)

		testData := []test{
			{ColA: "cola_0", ColB: "colb_0"},
			{ColA: "cola_1", ColB: "colb_1"},
			{ColA: "cola_2", ColB: "colb_2"},
		}

		for _, record := range testData {
			err = pw.Write(record)
			require.NoError(t, err)
		}

		err = pw.WriteStop()
		require.NoError(t, err)

		err = pw.WriteStop()
		require.NoError(t, err)

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(test), reader.WithNP(1))
		require.NoError(t, err)
		defer func() {
			require.NoError(t, pf.Close())
		}()

		numRows := int(pr.GetNumRows())
		require.Equal(t, len(testData), numRows)

		actualRows := make([]test, numRows)
		//nolint:staticcheck
		err = pr.Read(&actualRows)
		require.NoError(t, err)

		//nolint:staticcheck
		_ = pr.ReadStop()
	})

	t.Run("set_schema_handler_from_json_valid", func(t *testing.T) {
		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		pw, err := NewParquetWriter(fw, new(struct{}), WithNP(1))
		require.NoError(t, err)

		jsonSchema := `{
			"Tag": "name=parquet-go-root",
			"Fields": [
				{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"},
				{"Tag": "name=age, type=INT32"}
			]
		}`

		err = pw.SetSchemaHandlerFromJSON(jsonSchema)
		require.NoError(t, err)

		require.NotNil(t, pw.SchemaHandler)
		require.Greater(t, len(pw.Footer.Schema), 0)
	})

	t.Run("set_schema_handler_from_json_resets_state", func(t *testing.T) {
		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		pw, err := NewParquetWriter(fw, new(struct{}), WithNP(1))
		require.NoError(t, err)

		// Simulate that encoding validation has already run
		pw.encodingsValidated = true

		jsonSchema := `{
			"Tag": "name=parquet-go-root",
			"Fields": [
				{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"}
			]
		}`
		err = pw.SetSchemaHandlerFromJSON(jsonSchema)
		require.NoError(t, err)

		// encodingsValidated must be reset so the new schema gets validated on next Write
		require.False(t, pw.encodingsValidated)
	})

	t.Run("set_schema_handler_from_json_invalid", func(t *testing.T) {
		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		pw, err := NewParquetWriter(fw, new(struct{}), WithNP(1))
		require.NoError(t, err)

		invalidJSON := `{"invalid": json}`
		err = pw.SetSchemaHandlerFromJSON(invalidJSON)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unmarshal json schema")
	})

	t.Run("set_schema_handler_from_json_empty", func(t *testing.T) {
		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		pw, err := NewParquetWriter(fw, new(struct{}), WithNP(1))
		require.NoError(t, err)

		err = pw.SetSchemaHandlerFromJSON("")
		require.Error(t, err)
		require.Contains(t, err.Error(), "unmarshal json schema")
	})

	t.Run("set_schema_handler_from_json_invalid_compression", func(t *testing.T) {
		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		pw, err := NewParquetWriter(fw, new(struct{}), WithNP(1))
		require.NoError(t, err)

		jsonSchema := `{
			"Tag": "name=parquet-go-root",
			"Fields": [
				{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8, compression=GZIP:99"}
			]
		}`
		err = pw.SetSchemaHandlerFromJSON(jsonSchema)
		require.Error(t, err)
		require.Contains(t, err.Error(), "build column compressors")
	})

	t.Run("write_stop_race_condition_on_error", func(t *testing.T) {
		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		pw, err := NewJSONWriter(`{"Tag":"name=parquet-go-root","Fields":[{"Tag":"name=x, type=INT64"}]}`, fw)
		require.NoError(t, err)

		for i := range 10 {
			entry := fmt.Sprintf(`{"not-x":%d}`, i)
			require.NoError(t, pw.Write(entry))
		}
		stopErr := pw.WriteStop()
		require.Error(t, stopErr)
		require.ErrorContains(t, stopErr, "column [x]")
		require.Contains(t, stopErr.Error(), "nil value encountered for REQUIRED field")

		stopErr = pw.WriteStop()
		require.Error(t, stopErr)
		require.Contains(t, stopErr.Error(), "previous WriteStop failed; file is incomplete")
	})

	t.Run("zero_rows", func(t *testing.T) {
		type TestSchema struct {
			ColA string `parquet:"name=col_a, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
			ColB string `parquet:"name=col_b, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
		}

		pw, buf, err := createTestParquetWriter(new(TestSchema), WithNP(1))
		require.NoError(t, err)

		err = pw.WriteStop()
		require.NoError(t, err)

		pr, pf, err := createTestParquetReader(buf.Bytes(), new(TestSchema), reader.WithNP(1))
		require.NoError(t, err)
		defer func() {
			require.NoError(t, pf.Close())
		}()

		require.Equal(t, int64(0), pr.GetNumRows())
		require.Equal(t, int32(1), pr.Footer.Version)
		require.Equal(t, "github.com/hangxie/parquet-go/v3", *pr.Footer.CreatedBy)
	})

	t.Run("invalid_file", func(t *testing.T) {
		pw, err := NewParquetWriter(&invalidFileWriter{}, new(test), WithNP(1))
		require.Nil(t, pw)
		require.ErrorIs(t, err, errWrite)
	})
}

func TestSetSchemaHandlerFromJSONLeavesWriterOnError(t *testing.T) {
	const kept = `{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=x, type=INT64, bloomfilter=true"}]}`
	for name, tc := range map[string]struct {
		schema  string
		wantErr string
	}{
		"boolean dictionary":    {`{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=flag, type=BOOLEAN, encoding=PLAIN_DICTIONARY"}]}`, "dictionary encoding is not supported for BOOLEAN"},
		"bad compression level": {`{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=s, type=BYTE_ARRAY, compression=GZIP:99"}]}`, "build column compressors"},
		"bad bloom filter size": {`{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=other, type=INT64, bloomfilter=true, bloomfiltersize=1"}]}`, "bloomfiltersize 1 is out of valid range"},
	} {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			pw, err := NewJSONWriterFromWriter(kept, &buf, WithNP(1))
			require.NoError(t, err)
			handler, footerSchema, filters := pw.SchemaHandler, append([]*parquet.SchemaElement(nil), pw.Footer.Schema...), pw.bloomFilters
			// A caller may hold the footer schema, so a rejected schema must not be written into its array.
			held := pw.Footer.Schema

			require.ErrorContains(t, pw.SetSchemaHandlerFromJSON(tc.schema), tc.wantErr)
			require.Same(t, handler, pw.SchemaHandler)
			require.Equal(t, footerSchema, pw.Footer.Schema)
			require.Equal(t, footerSchema, held)
			require.Equal(t, filters, pw.bloomFilters)

			require.NoError(t, pw.Write(`{"x": 7}`))
			require.NoError(t, pw.WriteStop())
			pr, err := reader.NewParquetReaderWithContext(t.Context(), buffer.NewBufferReaderFromBytes(buf.Bytes()), nil, reader.WithNP(1))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStopWithContext(t.Context())) }()
			require.Equal(t, "x", pr.Footer.Schema[1].Name)
			require.Equal(t, parquet.Type_INT64, pr.Footer.Schema[1].GetType())
			require.NotNil(t, pr.Footer.RowGroups[0].Columns[0].MetaData.BloomFilterOffset)
			rows, err := pr.ReadByNumberWithContext(t.Context(), 1)
			require.NoError(t, err)
			require.Len(t, rows, 1)
		})
	}

	t.Run("after rows were written", func(t *testing.T) {
		var buf bytes.Buffer
		pw, err := NewJSONWriterFromWriter(kept, &buf, WithNP(1))
		require.NoError(t, err)
		require.NoError(t, pw.Write(`{"x": 7}`))
		require.ErrorContains(t, pw.SetSchemaHandlerFromJSON(`{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=y, type=INT32"}]}`), "after rows were written")
		require.NoError(t, pw.WriteStop())
		pr, err := reader.NewParquetReaderWithContext(t.Context(), buffer.NewBufferReaderFromBytes(buf.Bytes()), nil, reader.WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStopWithContext(t.Context())) }()
		require.Equal(t, parquet.Type_INT64, pr.Footer.Schema[1].GetType())
		require.Equal(t, int64(1), pr.GetNumRows())
	})
}

func TestOptionValidation(t *testing.T) {
	type S struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}

	tests := map[string]struct {
		opts   []WriterOption
		errMsg string
	}{
		"np_zero":              {[]WriterOption{WithNP(0)}, "WithNP: value must be positive"},
		"np_negative":          {[]WriterOption{WithNP(-1)}, "WithNP: value must be positive"},
		"page_size_zero":       {[]WriterOption{WithPageSize(0)}, "WithPageSize: value must be positive"},
		"page_size_negative":   {[]WriterOption{WithPageSize(-100)}, "WithPageSize: value must be positive"},
		"page_size_over_int32": {[]WriterOption{WithPageSize(math.MaxInt32 + 1)}, "WithPageSize: value must not exceed 2147483647"},
		"truncate_length_zero": {[]WriterOption{WithBinaryMinMaxTruncateLength(0)}, "WithBinaryMinMaxTruncateLength: value must be positive"},
		"truncate_length_negative": {
			[]WriterOption{WithBinaryMinMaxTruncateLength(-1)},
			"WithBinaryMinMaxTruncateLength: value must be positive",
		},
		"row_group_size_zero":  {[]WriterOption{WithRowGroupSize(0)}, "WithRowGroupSize: value must be positive"},
		"dictionary_size_zero": {[]WriterOption{WithMaxDictionarySize(0)}, "WithMaxDictionarySize: value must be positive"},
		"dictionary_size_negative": {
			[]WriterOption{WithMaxDictionarySize(-1)},
			"WithMaxDictionarySize: value must be positive",
		},
		"data_page_version_0":  {[]WriterOption{WithDataPageVersion(0)}, "WithDataPageVersion: value must be 1 or 2"},
		"data_page_version_3":  {[]WriterOption{WithDataPageVersion(3)}, "WithDataPageVersion: value must be 1 or 2"},
		"data_page_version_-1": {[]WriterOption{WithDataPageVersion(-1)}, "WithDataPageVersion: value must be 1 or 2"},
		"compression_level_unsupported": {[]WriterOption{
			WithCompressionLevel(parquet.CompressionCodec_SNAPPY, 5),
		}, "WithCompressionLevel: codec SNAPPY does not support compression levels"},
		"compression_level_invalid": {[]WriterOption{
			WithCompressionLevel(parquet.CompressionCodec_GZIP, 100),
		}, "WithCompressionLevel: set compression level for GZIP"},
		"valid_defaults": {nil, ""},
		"valid_custom": {
			[]WriterOption{WithNP(2), WithPageSize(4096), WithRowGroupSize(1024), WithMaxDictionarySize(512), WithBinaryMinMaxTruncateLength(32), WithDataPageVersion(2)},
			"",
		},
		"valid_compression_level": {[]WriterOption{
			WithCompressionCodec(parquet.CompressionCodec_GZIP),
			WithCompressionLevel(parquet.CompressionCodec_GZIP, 1),
		}, ""},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			fw := writerfile.NewWriterFile(&buf)
			pw, err := NewParquetWriter(fw, new(S), tt.opts...)
			if tt.errMsg != "" {
				require.Nil(t, pw)
				require.ErrorContains(t, err, tt.errMsg)
			} else {
				require.NoError(t, err)
				require.NotNil(t, pw)
			}
		})
	}
}

func TestPageSizeInt32Limit(t *testing.T) {
	type S struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	write := func(pageSize int64) ([]byte, error) {
		var buf bytes.Buffer
		pw, err := NewParquetWriterWithContext(context.Background(), writerfile.NewWriterFile(&buf), new(S), WithNP(1), WithPageSize(pageSize))
		if err != nil {
			return nil, err
		}
		for i := range 1000 {
			require.NoError(t, pw.WriteWithContext(context.Background(), S{ID: int32(i)}))
		}
		require.NoError(t, pw.WriteStopWithContext(context.Background()))
		return buf.Bytes(), nil
	}

	// The largest page size keeps every value in one page rather than wrapping to one page per value.
	data, err := write(math.MaxInt32)
	require.NoError(t, err)
	pr, err := reader.NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(data), new(S))
	require.NoError(t, err)
	headers, err := pr.GetAllPageHeadersWithContext(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Len(t, headers, 1)
	require.Equal(t, int32(1000), headers[0].NumValues)

	_, err = write(math.MaxInt32 + 1)
	require.ErrorContains(t, err, "WithPageSize: value must not exceed 2147483647")
}

func TestOptionValidation_NoPartialOutput(t *testing.T) {
	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	_, err := NewParquetWriter(fw, new(test), WithNP(0))
	require.Error(t, err)
	require.Contains(t, err.Error(), "value must be positive")
	// Invalid option must not produce any output (no PAR1 header written)
	require.Equal(t, 0, buf.Len())
}

// TestWrite_PointerInput covers the reflect pointer-dereference branch in Write.

func TestWriterCompressionLevel(t *testing.T) {
	type Entry struct {
		ID   int32  `parquet:"name=id, type=INT32"`
		Text string `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8"`
	}

	pw, buf, err := createTestParquetWriter(
		new(Entry),
		WithNP(1),
		WithCompressionCodec(parquet.CompressionCodec_GZIP),
		WithCompressionLevel(parquet.CompressionCodec_GZIP, 1),
	)
	require.NoError(t, err)
	require.NotNil(t, pw.compressor)

	want := make([]Entry, 0, 128)
	for i := range 128 {
		row := Entry{
			ID:   int32(i),
			Text: fmt.Sprintf("compressible row %03d with repeated repeated repeated payload", i%8),
		}
		want = append(want, row)
		require.NoError(t, pw.Write(row))
	}
	require.NoError(t, pw.WriteStop())

	pr, pf, err := createTestParquetReader(buf.Bytes(), new(Entry), reader.WithNP(1))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, pf.Close())
	}()

	got := make([]Entry, len(want))
	//nolint:staticcheck
	require.NoError(t, pr.Read(&got))
	require.Equal(t, want, got)
	require.Equal(t, parquet.CompressionCodec_GZIP, pr.Footer.RowGroups[0].Columns[0].MetaData.GetCodec())
}

func TestParquetWriter_PerColumnCompressionLevel(t *testing.T) {
	t.Parallel()

	type Row struct {
		Name  string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, compression=GZIP:5"`
		Value int32  `parquet:"name=value, type=INT32, compression=ZSTD:3"`
	}

	pw, buf, err := createTestParquetWriter(new(Row), WithNP(1))
	require.NoError(t, err)

	// Column compressors should be populated for columns with explicit levels
	require.NotNil(t, pw.columnCompressors, "columnCompressors should be built")
	require.Len(t, pw.columnCompressors, 2)

	want := []Row{
		{Name: "alice", Value: 1},
		{Name: "bob", Value: 2},
	}
	for _, r := range want {
		require.NoError(t, pw.Write(r))
	}
	require.NoError(t, pw.WriteStop())

	pr, pf, err := createTestParquetReader(buf.Bytes(), new(Row), reader.WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pf.Close()) }()

	// Verify correct codecs are recorded in the footer
	require.Equal(t, parquet.CompressionCodec_GZIP, pr.Footer.RowGroups[0].Columns[0].MetaData.GetCodec())
	require.Equal(t, parquet.CompressionCodec_ZSTD, pr.Footer.RowGroups[0].Columns[1].MetaData.GetCodec())

	// Round-trip validation
	got := make([]Row, len(want))
	//nolint:staticcheck
	require.NoError(t, pr.Read(&got))
	require.Equal(t, want, got)
}

func TestParquetWriter_PerColumnCompressionLevelInvalidLevel(t *testing.T) {
	t.Parallel()

	// An invalid compression level (e.g., GZIP level 99) should fail at writer creation
	type Row struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, compression=GZIP:99"`
	}

	_, _, err := createTestParquetWriter(new(Row), WithNP(1))
	require.Error(t, err)
	require.Contains(t, err.Error(), "build column compressor")
}

func TestParquetWriter_UnknownLogicalType(t *testing.T) {
	type Row struct {
		ID      int32  `parquet:"name=id, type=INT32"`
		NullCol *int32 `parquet:"name=null_col, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL"`
	}

	pw, buf, err := createTestParquetWriter(new(Row), WithNP(1))
	require.NoError(t, err)

	require.NoError(t, pw.Write(Row{ID: 1, NullCol: nil}))
	require.NoError(t, pw.Write(Row{ID: 2, NullCol: nil}))
	require.NoError(t, pw.WriteStop())

	pr, pf, err := createTestParquetReader(buf.Bytes(), new(Row), reader.WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pf.Close()) }()

	// The footer schema must preserve the UNKNOWN logical type annotation.
	// Reader footers expose the external Parquet field name.
	var unknownElem *parquet.SchemaElement
	for _, se := range pr.Footer.Schema {
		if se.Name == "null_col" {
			unknownElem = se
			break
		}
	}
	require.NotNil(t, unknownElem, "null_col schema element not found in footer")
	require.NotNil(t, unknownElem.LogicalType, "null_col must have a LogicalType in the footer")
	require.NotNil(t, unknownElem.LogicalType.UNKNOWN, "null_col LogicalType must be UNKNOWN")

	// Round-trip: read rows back and confirm all values are nil.
	rows := make([]Row, int(pr.GetNumRows()))
	//nolint:staticcheck
	require.NoError(t, pr.Read(&rows))
	for _, row := range rows {
		require.Nil(t, row.NullCol)
	}
}

// TestDeprecatedMinMaxBySortOrder verifies that the deprecated Statistics
// Min/Max fields (PARQUET-251) are only written for columns whose sort order is
// signed. The current MinValue/MaxValue fields are written for every column.
func TestDeprecatedMinMaxBySortOrder(t *testing.T) {
	type Row struct {
		Signed   int64  `parquet:"name=signed, type=INT64"`
		Unsigned uint64 `parquet:"name=unsigned, type=INT64, convertedtype=UINT_64"`
		Str      string `parquet:"name=str, type=BYTE_ARRAY, convertedtype=UTF8"`
	}

	pw, buf, err := createTestParquetWriter(new(Row), WithNP(1))
	require.NoError(t, err)
	for i := range 3 {
		require.NoError(t, pw.Write(Row{
			Signed:   int64(i) - 1, // includes a negative value
			Unsigned: uint64(i),
			Str:      fmt.Sprintf("v%d", i),
		}))
	}
	require.NoError(t, pw.WriteStop())

	pr, pf, err := createTestParquetReader(buf.Bytes(), new(Row), reader.WithNP(1))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, pf.Close())
	}()

	require.Len(t, pr.Footer.RowGroups, 1)
	columns := pr.Footer.RowGroups[0].Columns

	byName := func(name string) *parquet.Statistics {
		for _, c := range columns {
			if c.MetaData != nil && len(c.MetaData.PathInSchema) > 0 &&
				c.MetaData.PathInSchema[len(c.MetaData.PathInSchema)-1] == name {
				return c.MetaData.Statistics
			}
		}
		t.Fatalf("column %q not found", name)
		return nil
	}

	// Signed column: both current and deprecated fields are populated.
	signed := byName("signed")
	require.NotNil(t, signed)
	require.NotNil(t, signed.MinValue)
	require.NotNil(t, signed.MaxValue)
	require.NotNil(t, signed.Min)
	require.NotNil(t, signed.Max)
	require.Equal(t, signed.MinValue, signed.Min)
	require.Equal(t, signed.MaxValue, signed.Max)

	// Unsigned integer and UTF8 columns: only the current fields are populated;
	// the deprecated signed Min/Max are omitted.
	for _, name := range []string{"unsigned", "str"} {
		stats := byName(name)
		require.NotNil(t, stats, name)
		require.NotNil(t, stats.MinValue, name)
		require.NotNil(t, stats.MaxValue, name)
		require.Nil(t, stats.Min, name)
		require.Nil(t, stats.Max, name)
	}
}

func TestWriteFixedLenByteArrayValueWidth(t *testing.T) {
	type uuidRow struct {
		ID string `parquet:"name=ID, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID"`
	}
	type dictRow struct {
		ID string `parquet:"name=ID, type=FIXED_LEN_BYTE_ARRAY, length=16, encoding=RLE_DICTIONARY"`
	}

	testCases := map[string]struct {
		obj    any
		value  string
		opts   []WriterOption
		errMsg string
	}{
		"exact":              {new(uuidRow), "0123456789abcdef", nil, ""},
		"too-long":           {new(uuidRow), "0123456789abcdefGHIJ", nil, "value of length 20 does not match column length 16"},
		"too-short":          {new(uuidRow), "abc", nil, "value of length 3 does not match column length 16"},
		"empty":              {new(uuidRow), "", nil, "value of length 0 does not match column length 16"},
		"page-v2-exact":      {new(uuidRow), "0123456789abcdef", []WriterOption{WithDataPageVersion(2)}, ""},
		"page-v2-too-short":  {new(uuidRow), "abc", []WriterOption{WithDataPageVersion(2)}, "value of length 3 does not match column length 16"},
		"dictionary-exact":   {new(dictRow), "0123456789abcdef", nil, ""},
		"dictionary-short":   {new(dictRow), "abc", nil, "value of length 3 does not match column length 16"},
		"dictionary-v2-long": {new(dictRow), "0123456789abcdefGHIJ", []WriterOption{WithDataPageVersion(2)}, "value of length 20 does not match column length 16"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pw, buf, err := createTestParquetWriter(tc.obj, append([]WriterOption{WithNP(1)}, tc.opts...)...)
			require.NoError(t, err)

			// Pages are built at flush time, so a wrong-width value is reported by
			// Write or WriteStop depending on when the row group is flushed.
			err = errors.Join(pw.Write(rowWithValue(tc.obj, tc.value)), pw.WriteStop())
			if tc.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
				return
			}
			require.NoError(t, err)

			pr, pf, err := createTestParquetReader(buf.Bytes(), tc.obj, reader.WithNP(1))
			require.NoError(t, err)
			defer func() {
				require.NoError(t, pf.Close())
			}()
			require.Equal(t, int64(1), pr.GetNumRows())
			rows := reflect.New(reflect.SliceOf(reflect.TypeOf(tc.obj).Elem()))
			rows.Elem().Set(reflect.MakeSlice(rows.Type().Elem(), 1, 1))
			require.NoError(t, pr.ReadWithContext(context.Background(), rows.Interface()))
			require.Equal(t, tc.value, rows.Elem().Index(0).Field(0).String())
		})
	}
}

// rowWithValue returns a row of obj's element type with its single string field set to value.
func rowWithValue(obj any, value string) any {
	row := reflect.New(reflect.TypeOf(obj).Elem()).Elem()
	row.Field(0).SetString(value)
	return row.Interface()
}

func TestWriteInt96ByteSlice(t *testing.T) {
	type bytesRow struct {
		Req  []byte            `parquet:"name=req, type=INT96"`
		Opt  *[]byte           `parquet:"name=opt, type=INT96, repetitiontype=OPTIONAL"`
		Rep  [][]byte          `parquet:"name=rep, type=INT96, repetitiontype=REPEATED"`
		List [][]byte          `parquet:"name=list, type=LIST, valuetype=INT96"`
		Map  map[string][]byte `parquet:"name=map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT96"`
	}
	type stringRow struct {
		Req  string            `parquet:"name=req, type=INT96"`
		Opt  *string           `parquet:"name=opt, type=INT96, repetitiontype=OPTIONAL"`
		Rep  []string          `parquet:"name=rep, type=INT96, repetitiontype=REPEATED"`
		List []string          `parquet:"name=list, type=LIST, valuetype=INT96"`
		Map  map[string]string `parquet:"name=map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT96"`
	}
	int96 := func(i int) []byte { return fmt.Appendf(nil, "%012d", i) }
	const numRows = 4
	wantBytes := make([]bytesRow, numRows)
	wantStrings := make([]stringRow, numRows)
	for i := range numRows {
		v, s := int96(i), string(int96(i))
		wantBytes[i] = bytesRow{
			Req: v, Rep: [][]byte{v, int96(i + 10)}, List: [][]byte{v}, Map: map[string][]byte{"k": v},
		}
		wantStrings[i] = stringRow{
			Req: s, Rep: []string{s, string(int96(i + 10))}, List: []string{s}, Map: map[string]string{"k": s},
		}
		if i%2 == 0 {
			wantBytes[i].Opt = &v
			wantStrings[i].Opt = &s
		}
	}

	type shape struct {
		obj  any
		rows any
	}
	shapes := map[string]shape{
		"bytes":   {new(bytesRow), wantBytes},
		"strings": {new(stringRow), wantStrings},
	}
	for _, version := range []int32{1, 2} {
		for from, src := range shapes {
			t.Run(fmt.Sprintf("v%d/from-%s", version, from), func(t *testing.T) {
				pw, buf, err := createTestParquetWriter(src.obj, WithNP(1), WithDataPageVersion(version))
				require.NoError(t, err)
				rows := reflect.ValueOf(src.rows)
				for i := range rows.Len() {
					require.NoError(t, pw.Write(rows.Index(i).Interface()))
				}
				require.NoError(t, pw.WriteStop())

				for to, dst := range shapes {
					t.Run("to-"+to, func(t *testing.T) {
						testInt96ReadBack(t, buf.Bytes(), dst.obj, dst.rows)
					})
				}
			})
		}
	}
}

// TestWriteInt96ValueWidth rejects values that are not 12 bytes. The rows below sum to two
// full values, so writing them verbatim would read back as two different, valid rows.
func TestWriteInt96ValueWidth(t *testing.T) {
	type bytesRow struct {
		Ts []byte `parquet:"name=ts, type=INT96"`
	}
	type stringRow struct {
		Ts string `parquet:"name=ts, type=INT96"`
	}
	type dictRow struct {
		Ts []byte `parquet:"name=ts, type=INT96, encoding=RLE_DICTIONARY"`
	}
	short, long := "abcdefghijk", "ABCDEFGHIJKLM"
	for name, tc := range map[string]struct {
		obj  any
		rows []any
	}{
		"bytes":      {new(bytesRow), []any{bytesRow{[]byte(short)}, bytesRow{[]byte(long)}}},
		"strings":    {new(stringRow), []any{stringRow{short}, stringRow{long}}},
		"dictionary": {new(dictRow), []any{dictRow{[]byte(short)}, dictRow{[]byte(long)}}},
	} {
		for _, version := range []int32{1, 2} {
			t.Run(fmt.Sprintf("%s/v%d", name, version), func(t *testing.T) {
				pw, _, err := createTestParquetWriter(tc.obj, WithNP(1), WithDataPageVersion(version))
				require.NoError(t, err)
				for _, row := range tc.rows {
					err = errors.Join(err, pw.Write(row))
				}
				err = errors.Join(err, pw.WriteStop())
				require.ErrorContains(t, err, "INT96 value of length 11 does not match column length 12")
				require.ErrorContains(t, err, "column [ts]")
			})
		}
	}
}

// TestWriteByteSliceMatchesString pins that a []byte field is sized like the string it
// replaces, so both flush pages at the same rows and write the same file.
func TestWriteByteSliceMatchesString(t *testing.T) {
	type bytesRow struct {
		Bin   []byte `parquet:"name=bin, type=BYTE_ARRAY"`
		Fixed []byte `parquet:"name=fixed, type=FIXED_LEN_BYTE_ARRAY, length=12"`
		Ts    []byte `parquet:"name=ts, type=INT96"`
	}
	type stringRow struct {
		Bin   string `parquet:"name=bin, type=BYTE_ARRAY"`
		Fixed string `parquet:"name=fixed, type=FIXED_LEN_BYTE_ARRAY, length=12"`
		Ts    string `parquet:"name=ts, type=INT96"`
	}
	write := func(obj any, row func(i int) any) []byte {
		pw, buf, err := createTestParquetWriter(obj, WithNP(1), WithPageSize(256))
		require.NoError(t, err)
		for i := range 200 {
			require.NoError(t, pw.Write(row(i)))
		}
		require.NoError(t, pw.WriteStop())
		return buf.Bytes()
	}
	value := func(i int) []byte { return fmt.Appendf(nil, "%012d", i) }

	fromBytes := write(new(bytesRow), func(i int) any { return bytesRow{value(i), value(i), value(i)} })
	fromStrings := write(new(stringRow), func(i int) any {
		return stringRow{string(value(i)), string(value(i)), string(value(i))}
	})
	require.Equal(t, fromStrings, fromBytes)
}

// testInt96ReadBack reads buf into rows of obj's type and requires them to equal want.
func testInt96ReadBack(t *testing.T, buf []byte, obj, want any) {
	t.Helper()
	pr, pf, err := createTestParquetReader(buf, obj, reader.WithNP(1))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, pf.Close())
	}()
	n := reflect.ValueOf(want).Len()
	rows := reflect.New(reflect.SliceOf(reflect.TypeOf(obj).Elem()))
	rows.Elem().Set(reflect.MakeSlice(rows.Type().Elem(), n, n))
	require.NoError(t, pr.ReadWithContext(context.Background(), rows.Interface()))
	require.Equal(t, want, rows.Elem().Interface())
}

// TestWriteIsDeterministic requires identical input to produce identical bytes. It guards
// the file rather than any one map-ordered field, so the next such field fails here too.
func TestWriteIsDeterministic(t *testing.T) {
	type GeometryEntry struct {
		Geom string `parquet:"name=geom, type=BYTE_ARRAY, logicaltype=GEOMETRY"`
	}

	le := binary.LittleEndian
	point := func(x, y float64) string {
		b := le.AppendUint32([]byte{1}, 1)
		b = le.AppendUint64(b, math.Float64bits(x))
		return string(le.AppendUint64(b, math.Float64bits(y)))
	}
	lineString := func(pts ...[2]float64) string {
		b := le.AppendUint32([]byte{1}, 2)
		b = le.AppendUint32(b, uint32(len(pts)))
		for _, p := range pts {
			b = le.AppendUint64(b, math.Float64bits(p[0]))
			b = le.AppendUint64(b, math.Float64bits(p[1]))
		}
		return string(b)
	}
	polygon := func(ring ...[2]float64) string {
		b := le.AppendUint32([]byte{1}, 3)
		b = le.AppendUint32(b, 1)
		b = le.AppendUint32(b, uint32(len(ring)))
		for _, p := range ring {
			b = le.AppendUint64(b, math.Float64bits(p[0]))
			b = le.AppendUint64(b, math.Float64bits(p[1]))
		}
		return string(b)
	}

	// Three geometry types, so the chunk's type list has more than one possible order.
	entries := []GeometryEntry{
		{Geom: polygon([2]float64{0, 0}, [2]float64{1, 0}, [2]float64{1, 1}, [2]float64{0, 0})},
		{Geom: point(10.5, 20.3)},
		{Geom: lineString([2]float64{-170, -80}, [2]float64{30, 40})},
		{Geom: point(-1, -2)},
	}

	write := func() []byte {
		pw, buf, err := createTestParquetWriter(new(GeometryEntry), WithNP(1))
		require.NoError(t, err)
		for _, e := range entries {
			require.NoError(t, pw.Write(e))
		}
		require.NoError(t, pw.WriteStop())
		return buf.Bytes()
	}

	first := write()
	require.NotEmpty(t, first)
	// One comparison catches a varying list; several make it near-certain.
	for i := 1; i < 8; i++ {
		require.Equal(t, first, write(), "run %d differs from the first", i)
	}
}

func TestWriteSchemaWithoutColumns(t *testing.T) {
	type empty struct{}
	testCases := map[string]struct {
		numRows      int
		flushEvery   int
		np           int64
		opts         []WriterOption
		rowGroupRows []int64
	}{
		"no-rows":           {numRows: 0, np: 1, rowGroupRows: []int64{}},
		"single-row-group":  {numRows: 5, np: 2, rowGroupRows: []int64{5}},
		"explicit-flushes":  {numRows: 5, np: 1, flushEvery: 2, rowGroupRows: []int64{2, 2, 1}},
		"flush-on-boundary": {numRows: 4, np: 3, flushEvery: 2, rowGroupRows: []int64{2, 2}},
		// Each empty row is estimated at one byte, so 4-byte pages flush every 4 rows
		// and an 8-byte row group takes two of those flushes
		"row-group-size": {numRows: 20, np: 1, opts: []WriterOption{WithPageSize(4), WithRowGroupSize(8)}, rowGroupRows: []int64{8, 8, 4}},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			pw, err := NewParquetWriter(writerfile.NewWriterFile(&buf), new(empty), append(tc.opts, WithNP(tc.np))...)
			require.NoError(t, err)
			for i := range tc.numRows {
				require.NoError(t, pw.WriteWithContext(context.Background(), empty{}))
				if tc.flushEvery > 0 && (i+1)%tc.flushEvery == 0 {
					require.NoError(t, pw.FlushWithContext(context.Background(), true))
				}
			}
			require.NoError(t, pw.WriteStopWithContext(context.Background()))

			pr, err := reader.NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes()), nil, reader.WithNP(1))
			require.NoError(t, err)
			defer func() { _ = pr.ReadStopWithContext(context.Background()) }()
			require.Equal(t, int64(tc.numRows), pr.GetNumRows())
			rowGroupRows := []int64{}
			for _, rg := range pr.Footer.RowGroups {
				require.Empty(t, rg.Columns)
				rowGroupRows = append(rowGroupRows, rg.NumRows)
			}
			require.Equal(t, tc.rowGroupRows, rowGroupRows)
			rows, err := pr.ReadByNumberWithContext(context.Background(), tc.numRows+1)
			require.NoError(t, err)
			require.Len(t, rows, tc.numRows)
		})
	}

	// Meta has no tag, so it is not a column; it refers back to itself, which must not be
	// walked since nothing in it is written.
	t.Run("ignored-field", func(t *testing.T) {
		type withMeta struct{ Meta any }
		cyclic := map[string]any{}
		cyclic["self"] = cyclic
		var buf bytes.Buffer
		pw, err := NewParquetWriter(writerfile.NewWriterFile(&buf), new(withMeta), WithNP(1))
		require.NoError(t, err)
		for range 3 {
			require.NoError(t, pw.WriteWithContext(context.Background(), withMeta{Meta: cyclic}))
		}
		require.NoError(t, pw.WriteStopWithContext(context.Background()))

		pr, err := reader.NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes()), nil, reader.WithNP(1))
		require.NoError(t, err)
		defer func() { _ = pr.ReadStopWithContext(context.Background()) }()
		require.Equal(t, int64(3), pr.GetNumRows())
	})
}

func BenchmarkPlainByteArrayWriter(b *testing.B) {
	type text struct {
		Value string `parquet:"name=value, type=BYTE_ARRAY, encoding=PLAIN"`
	}
	const count = 16384
	for _, size := range []int{16, 128} {
		rows := make([]text, count)
		for i := range rows {
			rows[i].Value = fmt.Sprintf("%0*d", size, i)
		}
		for _, codec := range []parquet.CompressionCodec{parquet.CompressionCodec_UNCOMPRESSED, parquet.CompressionCodec_SNAPPY} {
			b.Run(fmt.Sprintf("text-%d/%s", size, codec), func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					benchmarkWriteRows(b, new(text), rows, codec)
				}
			})
		}
	}
}

func benchmarkWriteRows[T any](b *testing.B, schema any, rows []T, codec parquet.CompressionCodec) {
	var out bytes.Buffer
	pw, err := NewParquetWriterWithContext(context.Background(), writerfile.NewWriterFile(&out), schema,
		WithNP(1), WithPageSize(64<<10), WithRowGroupSize(1<<30), WithDataPageVersion(2), WithCompressionCodec(codec))
	if err != nil {
		b.Fatal(err)
	}
	for _, row := range rows {
		if err := pw.WriteWithContext(context.Background(), row); err != nil {
			b.Fatal(err)
		}
	}
	if err := pw.WriteStopWithContext(context.Background()); err != nil {
		b.Fatal(err)
	}
	if out.Len() == 0 {
		b.Fatal("empty output")
	}
}

// BenchmarkWriteRowCopy compares Write with copying on and off (WithRowCopy(false), which
// buffers rows by reference as writers did before), for rows the caller keeps alive and rows
// it drops after each Write. sampled-peak-heap-MB is the largest HeapAlloc seen at 1,024-row
// intervals in one extra, untimed run; it compares runs but is not the exact peak.
func BenchmarkWriteRowCopy(b *testing.B) {
	const count = 32768
	for _, rowCase := range rowCopyBenchCases() {
		for _, mode := range []string{"kept", "dropped"} {
			for _, copyRows := range []bool{true, false} {
				b.Run(fmt.Sprintf("%s/%s/copy=%t", rowCase.name, mode, copyRows), func(b *testing.B) {
					// Only the kept mode holds every row, so the dropped mode's heap holds none of them.
					row := rowCase.newRow
					if mode == "kept" {
						kept := make([]any, count)
						for i := range kept {
							kept[i] = rowCase.newRow(i)
						}
						row = func(i int) any { return kept[i] }
					}
					opt := WithRowCopy(copyRows)
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						writeRowCopyRows(b, rowCase.schema, count, row, opt, nil)
					}
					b.StopTimer()
					var peak uint64
					var ms runtime.MemStats
					runtime.GC()
					writeRowCopyRows(b, rowCase.schema, count, row, opt, func() {
						runtime.ReadMemStats(&ms)
						peak = max(peak, ms.HeapAlloc)
					})
					b.ReportMetric(float64(peak)/(1<<20), "sampled-peak-heap-MB")
				})
			}
		}
	}
}

type rowCopyBenchCase struct {
	name   string
	schema any
	newRow func(int) any
}

// rowCopyBenchCases covers scalar columns held as strings, []byte and pointers, a 4 KiB
// payload, a list and a map of strings, and chains of optional structs 1 to 20 levels deep.
func rowCopyBenchCases() []rowCopyBenchCase {
	type scalarString struct {
		I32  int32   `parquet:"name=i32, type=INT32"`
		I64  int64   `parquet:"name=i64, type=INT64"`
		F64  float64 `parquet:"name=f64, type=DOUBLE"`
		Str  string  `parquet:"name=str, type=BYTE_ARRAY, convertedtype=UTF8"`
		Dec  string  `parquet:"name=dec, type=BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=20"`
		UUID string  `parquet:"name=uuid, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID"`
	}
	type scalarBytes struct {
		I32  int32   `parquet:"name=i32, type=INT32"`
		I64  int64   `parquet:"name=i64, type=INT64"`
		F64  float64 `parquet:"name=f64, type=DOUBLE"`
		Str  []byte  `parquet:"name=str, type=BYTE_ARRAY, convertedtype=UTF8"`
		Dec  []byte  `parquet:"name=dec, type=BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=20"`
		UUID []byte  `parquet:"name=uuid, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID"`
	}
	type scalarOptional struct {
		I32  *int32   `parquet:"name=i32, type=INT32, repetitiontype=OPTIONAL"`
		I64  *int64   `parquet:"name=i64, type=INT64, repetitiontype=OPTIONAL"`
		F64  *float64 `parquet:"name=f64, type=DOUBLE, repetitiontype=OPTIONAL"`
		Str  *string  `parquet:"name=str, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
		Dec  *string  `parquet:"name=dec, type=BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=20, repetitiontype=OPTIONAL"`
		UUID *string  `parquet:"name=uuid, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID, repetitiontype=OPTIONAL"`
	}
	type largeBytes struct {
		ID      int64  `parquet:"name=id, type=INT64"`
		Payload []byte `parquet:"name=payload, type=BYTE_ARRAY"`
	}
	type listOfString struct {
		ID   int64    `parquet:"name=id, type=INT64"`
		Tags []string `parquet:"name=tags, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
	}
	type mapOfKV struct {
		ID    int64             `parquet:"name=id, type=INT64"`
		Attrs map[string]string `parquet:"name=attrs, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
	}
	text := func(i, width int) string { return fmt.Sprintf("%0*d", width, i) }
	dec := func(i int) string { return string(binary.BigEndian.AppendUint64(nil, uint64(i)*100)) }
	cases := []rowCopyBenchCase{
		{"scalar/string", new(scalarString), func(i int) any {
			return scalarString{int32(i), int64(i), float64(i), text(i, 16), dec(i), text(i, 16)}
		}},
		{"scalar/bytes", new(scalarBytes), func(i int) any {
			return scalarBytes{int32(i), int64(i), float64(i), []byte(text(i, 16)), []byte(dec(i)), []byte(text(i, 16))}
		}},
		{"scalar/optional", new(scalarOptional), func(i int) any {
			i32, i64, f64, s, d, u := int32(i), int64(i), float64(i), text(i, 16), dec(i), text(i, 16)
			return scalarOptional{&i32, &i64, &f64, &s, &d, &u}
		}},
		{"scalar/bytes-4KiB", new(largeBytes), func(i int) any {
			return largeBytes{int64(i), bytes.Repeat([]byte{byte(i)}, 4096)}
		}},
		{"nested/list-of-8-strings", new(listOfString), func(i int) any {
			tags := make([]string, 8)
			for j := range tags {
				tags[j] = text(i+j, 8)
			}
			return listOfString{int64(i), tags}
		}},
		{"nested/map-of-8-kv", new(mapOfKV), func(i int) any {
			attrs := make(map[string]string, 8)
			for j := range 8 {
				attrs[text(j, 4)] = text(i+j, 8)
			}
			return mapOfKV{int64(i), attrs}
		}},
	}
	for _, levels := range []int{1, 5, 10, 20} {
		typ := deepRowType(levels)
		cases = append(cases, rowCopyBenchCase{
			fmt.Sprintf("deep/%d-levels", levels), reflect.New(typ).Interface(),
			func(i int) any { return newDeepRow(typ, i).Interface() },
		})
	}
	return cases
}

// deepRowType has an id and a name at every level, nested levels optional structs deep.
func deepRowType(levels int) reflect.Type {
	fields := []reflect.StructField{
		{Name: "ID", Type: reflect.TypeFor[int64](), Tag: `parquet:"name=id, type=INT64"`},
		{Name: "Name", Type: reflect.TypeFor[string](), Tag: `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`},
	}
	typ := reflect.StructOf(fields)
	for range levels {
		next := reflect.StructField{Name: "Next", Type: reflect.PointerTo(typ), Tag: `parquet:"name=next, repetitiontype=OPTIONAL"`}
		typ = reflect.StructOf(append(fields[:2:2], next))
	}
	return typ
}

func newDeepRow(typ reflect.Type, i int) reflect.Value {
	v := reflect.New(typ).Elem()
	v.Field(0).SetInt(int64(i))
	v.Field(1).SetString(fmt.Sprintf("name-%d", i))
	if typ.NumField() > 2 {
		v.Field(2).Set(newDeepRow(typ.Field(2).Type.Elem(), i).Addr())
	}
	return v
}

// writeRowCopyRows writes count rows; sample, when set, runs every 1,024 rows.
func writeRowCopyRows(b *testing.B, schema any, count int, row func(int) any, opt WriterOption, sample func()) {
	var out bytes.Buffer
	pw, err := NewParquetWriterWithContext(context.Background(), writerfile.NewWriterFile(&out), schema,
		WithNP(1), WithPageSize(64<<10), WithRowGroupSize(1<<30), WithDataPageVersion(2), opt)
	if err != nil {
		b.Fatal(err)
	}
	for i := range count {
		if err := pw.WriteWithContext(context.Background(), row(i)); err != nil {
			b.Fatal(err)
		}
		if sample != nil && i%1024 == 0 {
			sample()
		}
	}
	if err := pw.WriteStopWithContext(context.Background()); err != nil {
		b.Fatal(err)
	}
}
