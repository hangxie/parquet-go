package writer

import (
	"bytes"
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/source/writerfile"
)

func TestNewParquetWriter_SchemaVariants(t *testing.T) {
	tests := map[string]struct {
		obj     any
		wantErr bool
	}{
		"invalid_json_schema_string": {
			obj:     `{"invalid": json}`,
			wantErr: true,
		},
		"valid_json_schema_string": {
			obj: `{
				"Tag": "name=parquet-go-root",
				"Fields": [
					{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"},
					{"Tag": "name=age, type=INT32"}
				]
			}`,
			wantErr: false,
		},
		"nil_object": {
			obj:     nil,
			wantErr: false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			fw := writerfile.NewWriterFile(&buf)
			pw, err := NewParquetWriter(fw, tt.obj, WithNP(1))
			if tt.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), "unmarshal json schema")
			} else {
				require.NoError(t, err)
				require.NotNil(t, pw)
			}
		})
	}
}

func TestNewParquetWriterFromWriter(t *testing.T) {
	type TestStruct struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		Age  int32  `parquet:"name=age, type=INT32"`
	}

	t.Run("successful_creation", func(t *testing.T) {
		var buf bytes.Buffer
		pw, err := NewParquetWriterFromWriter(&buf, new(TestStruct), WithNP(1))
		require.NoError(t, err)
		require.NotNil(t, pw)

		data := TestStruct{Name: "Alice", Age: 30}
		err = pw.Write(data)
		require.NoError(t, err)

		err = pw.WriteStop()
		require.NoError(t, err)

		require.Greater(t, buf.Len(), 0)
	})

	t.Run("invalid_object", func(t *testing.T) {
		var buf bytes.Buffer
		pw, err := NewParquetWriterFromWriter(&buf, nil, WithNP(1))
		if err != nil {
			require.Error(t, err)
			require.Nil(t, pw)
		} else {
			require.NotNil(t, pw)
		}
	})
}

func TestNewParquetWriter_SchemaHandlerInput(t *testing.T) {
	type S struct {
		ID   int32  `parquet:"name=id, type=INT32"`
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(S))
	require.NoError(t, err)

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	pw, err := NewParquetWriter(fw, sh, WithNP(1))
	require.NoError(t, err)
	require.NotNil(t, pw)
	require.NoError(t, pw.WriteStop())
}

// TestNewParquetWriter_SchemaElementsInput covers the []*parquet.SchemaElement branch.
func TestNewParquetWriter_SchemaElementsInput(t *testing.T) {
	type S struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(S))
	require.NoError(t, err)

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	pw, err := NewParquetWriter(fw, sh.SchemaElements, WithNP(1))
	require.NoError(t, err)
	require.NotNil(t, pw)
	require.NoError(t, pw.WriteStop())
}

// TestNewParquetWriter_InvalidStructInput covers the NewSchemaHandlerFromStruct error branch.
func TestNewParquetWriter_InvalidStructInput(t *testing.T) {
	type BadStruct struct {
		ID int32 `parquet:"name=id, type=INVALID_TYPE"`
	}
	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	_, err := NewParquetWriter(fw, new(BadStruct), WithNP(1))
	require.Error(t, err)
	require.Contains(t, err.Error(), "build schema handler")
}

// recursiveRow contains itself through a tagged field, so its schema would never end.
type recursiveRow struct {
	Value int32         `parquet:"name=value, type=INT32"`
	Next  *recursiveRow `parquet:"name=next"`
}

func TestNewParquetWriter_RecursiveStruct(t *testing.T) {
	_, err := NewParquetWriterWithContext(t.Context(), writerfile.NewWriterFile(new(bytes.Buffer)), new(recursiveRow), WithNP(1))
	require.ErrorContains(t, err, "recursive type writer.recursiveRow")
}

func TestNewParquetWriterMalformedSchemaList(t *testing.T) {
	tests := []struct {
		name     string
		elements []*parquet.SchemaElement
	}{
		{name: "nil"},
		{name: "nil-element", elements: []*parquet.SchemaElement{nil}},
		{name: "missing-child", elements: []*parquet.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}}},
		{name: "trailing-element", elements: []*parquet.SchemaElement{{Name: "root"}, {Name: "extra"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			pw, err := NewParquetWriter(writerfile.NewWriterFile(&buf), tt.elements)
			require.ErrorContains(t, err, "build schema handler: malformed schema")
			require.Nil(t, pw)
		})
	}
}

func TestNewParquetWriterMalformedSchemaHandler(t *testing.T) {
	tests := []struct {
		name    string
		handler *schema.SchemaHandler
	}{
		{name: "nil"},
		{name: "empty", handler: &schema.SchemaHandler{}},
		{name: "missing-child", handler: &schema.SchemaHandler{SchemaElements: []*parquet.SchemaElement{{Name: "root", NumChildren: common.ToPtr(int32(1))}}}},
		{name: "missing-info", handler: &schema.SchemaHandler{SchemaElements: []*parquet.SchemaElement{{Name: "root"}}}},
		{name: "empty-names", handler: &schema.SchemaHandler{SchemaElements: []*parquet.SchemaElement{{Name: "root"}}, Infos: []*common.Tag{{}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			pw, err := NewParquetWriter(writerfile.NewWriterFile(&buf), tt.handler)
			require.ErrorContains(t, err, "build schema handler")
			require.Nil(t, pw)
		})
	}
}

type compressionTestWriter interface {
	WriteWithContext(context.Context, any) error
	WriteStopWithContext(context.Context) error
}

func testColumnCompressionLevels(t *testing.T, open func(*bytes.Buffer, []string, ...WriterOption) (compressionTestWriter, error), row any, value string) {
	t.Helper()
	type record struct {
		Stored     string `parquet:"name=stored, type=BYTE_ARRAY, convertedtype=UTF8"`
		Compressed string `parquet:"name=compressed, type=BYTE_ARRAY, convertedtype=UTF8"`
		Inherited  string `parquet:"name=inherited, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	const tag = ", type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN, compression=GZIP"
	tags := []string{"name=stored" + tag + ":0", "name=compressed" + tag + ":9", "name=inherited" + tag}
	for _, level := range []int{0, 9} {
		t.Run("codec-level-"+strconv.Itoa(level), func(t *testing.T) {
			var buf bytes.Buffer
			w, err := open(&buf, tags, WithCompressionLevel(parquet.CompressionCodec_GZIP, level))
			require.NoError(t, err)
			require.NoError(t, w.WriteWithContext(t.Context(), row))
			require.NoError(t, w.WriteStopWithContext(t.Context()))

			pr, pf, err := createTestParquetReader(buf.Bytes(), new(record))
			require.NoError(t, err)
			defer func() { require.NoError(t, pf.Close()) }()
			got := make([]record, pr.GetNumRows())
			require.NoError(t, pr.ReadWithContext(t.Context(), &got))
			require.Equal(t, []record{{value, value, value}}, got)

			// Each chunk encodes the same value, so matching levels produce equal sizes.
			columns := pr.Footer.RowGroups[0].Columns
			stored := columns[0].MetaData.TotalCompressedSize
			compressed := columns[1].MetaData.TotalCompressedSize
			require.Less(t, compressed, stored)
			want := stored
			if level == 9 {
				want = compressed
			}
			require.Equal(t, want, columns[2].MetaData.TotalCompressedSize)
		})
	}
	var buf bytes.Buffer
	_, err := open(&buf, []string{"name=invalid" + tag + ":99"})
	require.ErrorContains(t, err, "GZIP level 99")
	require.Zero(t, buf.Len())
}
