package common

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/parquet"
)

func TestDeepCopy(t *testing.T) {
	testCases := map[string]struct {
		src      Tag
		expected Tag
	}{
		"empty": {Tag{}, Tag{}},
		"with-logicaltype": {
			Tag{
				InName: "inname",
				ExName: "exname",
				fieldAttr: fieldAttr{
					Type:              "BOOLEAN",
					logicalTypeFields: map[string]string{"logicaltype.foo": "bar"},
				},
				Key: fieldAttr{
					Type:              "BYTE_ARRAY",
					logicalTypeFields: map[string]string{"logicaltype.foo": "bar"},
				},
				Value: fieldAttr{
					Type:              "INT32",
					logicalTypeFields: map[string]string{"logicaltype.foo": "bar"},
				},
			},
			Tag{
				InName: "inname",
				ExName: "exname",
				fieldAttr: fieldAttr{
					Type:              "BOOLEAN",
					logicalTypeFields: map[string]string{"logicaltype.foo": "bar"},
				},
				Key: fieldAttr{
					Type:              "BYTE_ARRAY",
					logicalTypeFields: map[string]string{"logicaltype.foo": "bar"},
				},
				Value: fieldAttr{
					Type:              "INT32",
					logicalTypeFields: map[string]string{"logicaltype.foo": "bar"},
				},
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dst := &Tag{}
			DeepCopy(&tc.src, dst)
			require.Equal(t, tc.expected, *dst)
		})
	}
}

func TestFieldAttr_Update(t *testing.T) {
	testCases := map[string]struct {
		key, val string
		expected fieldAttr
		errMsg   string
	}{
		"type":                          {"type", "BOOLEAN", fieldAttr{Type: "BOOLEAN"}, ""},
		"convertedtype":                 {"convertedtype", "UTF8", fieldAttr{convertedType: "UTF8"}, ""},
		"length-good":                   {"length", "123", fieldAttr{Length: 123, lengthSet: true}, ""},
		"length-bad":                    {"length", "abc", fieldAttr{}, "parse length value"},
		"scale-good":                    {"scale", "123", fieldAttr{Scale: 123}, ""},
		"scale-bad":                     {"scale", "abc", fieldAttr{}, "parse scale value"},
		"precision-good":                {"precision", "123", fieldAttr{Precision: 123}, ""},
		"precision-bad":                 {"precision", "abc", fieldAttr{}, "parse precision value"},
		"fieldid-good":                  {"fieldid", "123", fieldAttr{fieldID: 123}, ""},
		"fieldid-bad":                   {"fieldid", "abc", fieldAttr{}, "parse fieldid value"},
		"isadjustedtoutc-good":          {"isadjustedtoutc", "true", fieldAttr{isAdjustedToUTC: true, isAdjustedToUTCSet: true}, ""},
		"isadjustedtoutc-false":         {"isadjustedtoutc", "false", fieldAttr{isAdjustedToUTCSet: true}, ""},
		"isadjustedtoutc-bad":           {"isadjustedtoutc", "abc", fieldAttr{}, "parse isadjustedtoutc value"},
		"omitstats-good":                {"omitstats", "true", fieldAttr{OmitStats: true}, ""},
		"omitstats-bad":                 {"omitstats", "abc", fieldAttr{}, "parse omitstats value"},
		"repetitiontype-good":           {"repetitiontype", "repeated", fieldAttr{RepetitionType: parquet.FieldRepetitionType_REPEATED}, ""},
		"repetitiontype-bad":            {"repetitiontype", "foobar", fieldAttr{}, "parse repetitiontype:"},
		"encoding-good":                 {"encoding", "plain", fieldAttr{Encoding: parquet.Encoding_PLAIN}, ""},
		"encoding-bad":                  {"encoding", "foobar", fieldAttr{}, "parse encoding:"},
		"compression-snappy":            {"compression", "snappy", fieldAttr{CompressionCodec: ToPtr(parquet.CompressionCodec_SNAPPY)}, ""},
		"compression-gzip":              {"compression", "GZIP", fieldAttr{CompressionCodec: ToPtr(parquet.CompressionCodec_GZIP)}, ""},
		"compression-zstd":              {"compression", "zstd", fieldAttr{CompressionCodec: ToPtr(parquet.CompressionCodec_ZSTD)}, ""},
		"compression-lz4":               {"compression", "LZ4_RAW", fieldAttr{CompressionCodec: ToPtr(parquet.CompressionCodec_LZ4_RAW)}, ""},
		"compression-uncompressed":      {"compression", "UNCOMPRESSED", fieldAttr{CompressionCodec: ToPtr(parquet.CompressionCodec_UNCOMPRESSED)}, ""},
		"compression-bad":               {"compression", "foobar", fieldAttr{}, "parse compression:"},
		"compression-with-level":        {"compression", "ZSTD:3", fieldAttr{CompressionCodec: ToPtr(parquet.CompressionCodec_ZSTD), CompressionLevel: ToPtr(3)}, ""},
		"compression-with-level-neg":    {"compression", "GZIP:-1", fieldAttr{CompressionCodec: ToPtr(parquet.CompressionCodec_GZIP), CompressionLevel: ToPtr(-1)}, ""},
		"compression-level-bad-codec":   {"compression", "INVALID:3", fieldAttr{}, "parse compression:"},
		"compression-level-non-integer": {"compression", "ZSTD:abc", fieldAttr{}, "parse compression level"},
		"bloomfilter-good":              {"bloomfilter", "true", fieldAttr{bloomFilter: true}, ""},
		"bloomfilter-bad":               {"bloomfilter", "abc", fieldAttr{}, "parse bloomfilter value"},
		"bloomfiltersize-good":          {"bloomfiltersize", "2048", fieldAttr{bloomFilterSize: 2048}, ""},
		"bloomfiltersize-bad":           {"bloomfiltersize", "abc", fieldAttr{}, "parse bloomfiltersize value"},
		"logicaltype":                   {"logicaltype.foo", "bar", fieldAttr{logicalTypeFields: map[string]string{"logicaltype.foo": "bar"}}, ""},
		"unknown-tag":                   {"unknown-tag.foo", "foobar", fieldAttr{}, "unrecognized tag"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			actual := fieldAttr{}
			err := actual.update(tc.key, tc.val)
			if tc.errMsg == "" {
				require.NoError(t, err)
				require.Equal(t, tc.expected, actual)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestGetKeyTagMap(t *testing.T) {
	testCases := map[string]struct {
		src      Tag
		expected Tag
	}{
		"empty": {Tag{}, Tag{InName: "Key", ExName: "key"}},
		"with-logicaltype": {
			Tag{
				Key: fieldAttr{
					Type:              "UNT32",
					logicalTypeFields: map[string]string{"logicaltype.foo": "bar"},
				},
			},
			Tag{
				InName: "Key",
				ExName: "key",
				fieldAttr: fieldAttr{
					Type:              "UNT32",
					logicalTypeFields: map[string]string{"logicaltype.foo": "bar"},
				},
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dst := GetKeyTagMap(&tc.src)
			require.Equal(t, tc.expected, *dst)
		})
	}
}

func TestGetValueTagMap(t *testing.T) {
	testCases := map[string]struct {
		src      Tag
		expected Tag
	}{
		"empty": {Tag{}, Tag{InName: "Value", ExName: "value"}},
		"with-logicaltype": {
			Tag{
				Value: fieldAttr{
					Type:              "UNT32",
					logicalTypeFields: map[string]string{"logicaltype.foo": "bar"},
				},
			},
			Tag{
				InName: "Value",
				ExName: "value",
				fieldAttr: fieldAttr{
					Type:              "UNT32",
					logicalTypeFields: map[string]string{"logicaltype.foo": "bar"},
				},
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dst := GetValueTagMap(&tc.src)
			require.Equal(t, tc.expected, *dst)
		})
	}
}

func TestNewSchemaElementFromTagMap(t *testing.T) {
	testCases := map[string]struct {
		tag      Tag
		expected parquet.SchemaElement
		errMsg   string
	}{
		"missing-type": {Tag{}, parquet.SchemaElement{}, "not a valid Type string"},
		"logicaltype-bad": {
			Tag{
				fieldAttr: fieldAttr{
					Type:              "BYTE_ARRAY",
					logicalTypeFields: map[string]string{"logicaltype.foo": "bar"},
				},
			},
			parquet.SchemaElement{},
			"create logicaltype from field map",
		},
		"all-good": {
			Tag{
				fieldAttr: fieldAttr{
					Type:           "BYTE_ARRAY",
					convertedType:  "UTF8",
					RepetitionType: parquet.FieldRepetitionType_REQUIRED,
					Length:         10,
					Scale:          9,
					Precision:      8,
					fieldID:        7,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_BYTE_ARRAY),
				TypeLength:     ToPtr(int32(10)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(9)),
				Precision:      ToPtr(int32(8)),
				FieldID:        ToPtr(int32(7)),
				ConvertedType:  ToPtr(parquet.ConvertedType_UTF8),
				LogicalType:    ToPtr(parquet.LogicalType{STRING: &parquet.StringType{}}),
			},
			"",
		},
		"rle-byte-array-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "BYTE_ARRAY",
					Encoding: parquet.Encoding_RLE,
				},
			},
			parquet.SchemaElement{},
			"RLE encoding is only supported for BOOLEAN",
		},
		"rle-fixed-len-byte-array-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "FIXED_LEN_BYTE_ARRAY",
					Encoding: parquet.Encoding_RLE,
				},
			},
			parquet.SchemaElement{},
			"RLE encoding is only supported for BOOLEAN",
		},
		"rle-boolean-valid": {
			Tag{
				fieldAttr: fieldAttr{
					Type:     "BOOLEAN",
					Encoding: parquet.Encoding_RLE,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_BOOLEAN),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
			},
			"",
		},
		"rle-int32-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "INT32",
					Encoding: parquet.Encoding_RLE,
				},
			},
			parquet.SchemaElement{},
			"RLE encoding is only supported for BOOLEAN",
		},
		"rle-int64-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "INT64",
					Encoding: parquet.Encoding_RLE,
				},
			},
			parquet.SchemaElement{},
			"RLE encoding is only supported for BOOLEAN",
		},
		"rle-float-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "FLOAT",
					Encoding: parquet.Encoding_RLE,
				},
			},
			parquet.SchemaElement{},
			"RLE encoding is only supported for BOOLEAN",
		},
		"rle-double-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "DOUBLE",
					Encoding: parquet.Encoding_RLE,
				},
			},
			parquet.SchemaElement{},
			"RLE encoding is only supported for BOOLEAN",
		},
		"bit-packed-boolean-valid": {
			Tag{
				fieldAttr: fieldAttr{
					Type:     "BOOLEAN",
					Encoding: parquet.Encoding_BIT_PACKED,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_BOOLEAN),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
			},
			"",
		},
		"bit-packed-int32-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "INT32",
					Encoding: parquet.Encoding_BIT_PACKED,
				},
			},
			parquet.SchemaElement{},
			"BIT_PACKED encoding is deprecated and only supported for BOOLEAN",
		},
		"delta-binary-packed-int32-valid": {
			Tag{
				fieldAttr: fieldAttr{
					Type:     "INT32",
					Encoding: parquet.Encoding_DELTA_BINARY_PACKED,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT32),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
			},
			"",
		},
		"delta-binary-packed-int64-valid": {
			Tag{
				fieldAttr: fieldAttr{
					Type:     "INT64",
					Encoding: parquet.Encoding_DELTA_BINARY_PACKED,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT64),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
			},
			"",
		},
		"delta-binary-packed-byte-array-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "BYTE_ARRAY",
					Encoding: parquet.Encoding_DELTA_BINARY_PACKED,
				},
			},
			parquet.SchemaElement{},
			"DELTA_BINARY_PACKED encoding is only supported for INT32 and INT64",
		},
		"delta-binary-packed-float-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "FLOAT",
					Encoding: parquet.Encoding_DELTA_BINARY_PACKED,
				},
			},
			parquet.SchemaElement{},
			"DELTA_BINARY_PACKED encoding is only supported for INT32 and INT64",
		},
		"delta-byte-array-byte-array-valid": {
			Tag{
				fieldAttr: fieldAttr{
					Type:     "BYTE_ARRAY",
					Encoding: parquet.Encoding_DELTA_BYTE_ARRAY,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_BYTE_ARRAY),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
			},
			"",
		},
		"delta-byte-array-fixed-len-valid": {
			Tag{
				fieldAttr: fieldAttr{
					Type:     "FIXED_LEN_BYTE_ARRAY",
					Length:   16,
					Encoding: parquet.Encoding_DELTA_BYTE_ARRAY,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:     ToPtr(int32(16)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
			},
			"",
		},
		"delta-byte-array-int32-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "INT32",
					Encoding: parquet.Encoding_DELTA_BYTE_ARRAY,
				},
			},
			parquet.SchemaElement{},
			"DELTA_BYTE_ARRAY encoding is only supported for BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY",
		},
		"delta-length-byte-array-byte-array-valid": {
			Tag{
				fieldAttr: fieldAttr{
					Type:     "BYTE_ARRAY",
					Encoding: parquet.Encoding_DELTA_LENGTH_BYTE_ARRAY,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_BYTE_ARRAY),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
			},
			"",
		},
		"delta-length-byte-array-fixed-len-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "FIXED_LEN_BYTE_ARRAY",
					Length:   8,
					Encoding: parquet.Encoding_DELTA_LENGTH_BYTE_ARRAY,
				},
			},
			parquet.SchemaElement{},
			"DELTA_LENGTH_BYTE_ARRAY encoding is only supported for BYTE_ARRAY",
		},
		"delta-length-byte-array-int64-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "INT64",
					Encoding: parquet.Encoding_DELTA_LENGTH_BYTE_ARRAY,
				},
			},
			parquet.SchemaElement{},
			"DELTA_LENGTH_BYTE_ARRAY encoding is only supported for BYTE_ARRAY",
		},
		"byte-stream-split-float-valid": {
			Tag{
				fieldAttr: fieldAttr{
					Type:     "FLOAT",
					Encoding: parquet.Encoding_BYTE_STREAM_SPLIT,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_FLOAT),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
			},
			"",
		},
		"byte-stream-split-double-valid": {
			Tag{
				fieldAttr: fieldAttr{
					Type:     "DOUBLE",
					Encoding: parquet.Encoding_BYTE_STREAM_SPLIT,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_DOUBLE),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
			},
			"",
		},
		"byte-stream-split-int32-valid": {
			Tag{
				fieldAttr: fieldAttr{
					Type:     "INT32",
					Encoding: parquet.Encoding_BYTE_STREAM_SPLIT,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT32),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
			},
			"",
		},
		"byte-stream-split-fixed-len-valid": {
			Tag{
				fieldAttr: fieldAttr{
					Type:     "FIXED_LEN_BYTE_ARRAY",
					Length:   4,
					Encoding: parquet.Encoding_BYTE_STREAM_SPLIT,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:     ToPtr(int32(4)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
			},
			"",
		},
		"byte-stream-split-byte-array-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "BYTE_ARRAY",
					Encoding: parquet.Encoding_BYTE_STREAM_SPLIT,
				},
			},
			parquet.SchemaElement{},
			"BYTE_STREAM_SPLIT encoding is only supported for FLOAT, DOUBLE, INT32, INT64, FIXED_LEN_BYTE_ARRAY",
		},
		"byte-stream-split-boolean-invalid": {
			Tag{
				InName: "TestField",
				fieldAttr: fieldAttr{
					Type:     "BOOLEAN",
					Encoding: parquet.Encoding_BYTE_STREAM_SPLIT,
				},
			},
			parquet.SchemaElement{},
			"BYTE_STREAM_SPLIT encoding is only supported for FLOAT, DOUBLE, INT32, INT64, FIXED_LEN_BYTE_ARRAY",
		},
		"decimal-logicaltype-sets-schema-scale-precision": {
			Tag{
				fieldAttr: fieldAttr{
					Type: "INT32",
					logicalTypeFields: map[string]string{
						"logicaltype":           "DECIMAL",
						"logicaltype.precision": "9",
						"logicaltype.scale":     "2",
					},
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT32),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(2)),
				Precision:      ToPtr(int32(9)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  ToPtr(parquet.ConvertedType_DECIMAL),
				LogicalType:    ToPtr(parquet.LogicalType{DECIMAL: &parquet.DecimalType{Scale: 2, Precision: 9}}),
			},
			"",
		},
		"decimal-convertedtype-sets-schema-scale-precision": {
			Tag{
				fieldAttr: fieldAttr{
					Type:          "INT64",
					convertedType: "DECIMAL",
					Scale:         4,
					Precision:     18,
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT64),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(4)),
				Precision:      ToPtr(int32(18)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  ToPtr(parquet.ConvertedType_DECIMAL),
				LogicalType:    ToPtr(parquet.LogicalType{DECIMAL: &parquet.DecimalType{Scale: 4, Precision: 18}}),
			},
			"",
		},
		"string-logicaltype-sets-convertedtype": {
			Tag{
				fieldAttr: fieldAttr{
					Type:              "BYTE_ARRAY",
					logicalTypeFields: map[string]string{"logicaltype": "STRING"},
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_BYTE_ARRAY),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  ToPtr(parquet.ConvertedType_UTF8),
				LogicalType:    ToPtr(parquet.LogicalType{STRING: &parquet.StringType{}}),
			},
			"",
		},
		"date-logicaltype-sets-convertedtype": {
			Tag{
				fieldAttr: fieldAttr{
					Type:              "INT32",
					logicalTypeFields: map[string]string{"logicaltype": "DATE"},
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT32),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  ToPtr(parquet.ConvertedType_DATE),
				LogicalType:    ToPtr(parquet.LogicalType{DATE: &parquet.DateType{}}),
			},
			"",
		},
		"time-millis-logicaltype-sets-convertedtype": {
			Tag{
				fieldAttr: fieldAttr{
					Type: "INT32",
					logicalTypeFields: map[string]string{
						"logicaltype":                 "TIME",
						"logicaltype.isadjustedtoutc": "true",
						"logicaltype.unit":            "MILLIS",
					},
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT32),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  ToPtr(parquet.ConvertedType_TIME_MILLIS),
				LogicalType:    ToPtr(parquet.LogicalType{TIME: &parquet.TimeType{IsAdjustedToUTC: true, Unit: &parquet.TimeUnit{MILLIS: parquet.NewMilliSeconds()}}}),
			},
			"",
		},
		"timestamp-micros-local-logicaltype-sets-convertedtype": {
			Tag{
				fieldAttr: fieldAttr{
					Type: "INT64",
					logicalTypeFields: map[string]string{
						"logicaltype":                 "TIMESTAMP",
						"logicaltype.isadjustedtoutc": "false",
						"logicaltype.unit":            "MICROS",
					},
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT64),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  ToPtr(parquet.ConvertedType_TIMESTAMP_MICROS),
				LogicalType:    ToPtr(parquet.LogicalType{TIMESTAMP: &parquet.TimestampType{IsAdjustedToUTC: false, Unit: &parquet.TimeUnit{MICROS: parquet.NewMicroSeconds()}}}),
			},
			"",
		},
		"timestamp-millis-convertedtype-is-utc": {
			Tag{fieldAttr: fieldAttr{Type: "INT64", convertedType: "TIMESTAMP_MILLIS"}},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT64),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  ToPtr(parquet.ConvertedType_TIMESTAMP_MILLIS),
				LogicalType:    ToPtr(parquet.LogicalType{TIMESTAMP: &parquet.TimestampType{IsAdjustedToUTC: true, Unit: &parquet.TimeUnit{MILLIS: parquet.NewMilliSeconds()}}}),
			},
			"",
		},
		"timestamp-millis-convertedtype-explicitly-local": {
			Tag{fieldAttr: fieldAttr{Type: "INT64", convertedType: "TIMESTAMP_MILLIS", isAdjustedToUTCSet: true}},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT64),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  ToPtr(parquet.ConvertedType_TIMESTAMP_MILLIS),
				LogicalType:    ToPtr(parquet.LogicalType{TIMESTAMP: &parquet.TimestampType{IsAdjustedToUTC: false, Unit: &parquet.TimeUnit{MILLIS: parquet.NewMilliSeconds()}}}),
			},
			"",
		},
		"time-millis-convertedtype-with-local-logicaltype": {
			Tag{
				fieldAttr: fieldAttr{
					Type:          "INT32",
					convertedType: "TIME_MILLIS",
					logicalTypeFields: map[string]string{
						"logicaltype":                 "TIME",
						"logicaltype.isadjustedtoutc": "false",
						"logicaltype.unit":            "MILLIS",
					},
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT32),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  ToPtr(parquet.ConvertedType_TIME_MILLIS),
				LogicalType:    ToPtr(parquet.LogicalType{TIME: &parquet.TimeType{IsAdjustedToUTC: false, Unit: &parquet.TimeUnit{MILLIS: parquet.NewMilliSeconds()}}}),
			},
			"",
		},
		"integer-logicaltype-sets-convertedtype": {
			Tag{
				fieldAttr: fieldAttr{
					Type: "INT32",
					logicalTypeFields: map[string]string{
						"logicaltype":          "INTEGER",
						"logicaltype.bitwidth": "16",
						"logicaltype.issigned": "false",
					},
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT32),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  ToPtr(parquet.ConvertedType_UINT_16),
				LogicalType:    ToPtr(parquet.LogicalType{INTEGER: &parquet.IntType{BitWidth: 16, IsSigned: false}}),
			},
			"",
		},
		"json-logicaltype-sets-convertedtype": {
			Tag{
				fieldAttr: fieldAttr{
					Type:              "BYTE_ARRAY",
					logicalTypeFields: map[string]string{"logicaltype": "JSON"},
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_BYTE_ARRAY),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  ToPtr(parquet.ConvertedType_JSON),
				LogicalType:    ToPtr(parquet.LogicalType{JSON: &parquet.JsonType{}}),
			},
			"",
		},
		"uuid-logicaltype-no-convertedtype": {
			Tag{
				fieldAttr: fieldAttr{
					Type:              "FIXED_LEN_BYTE_ARRAY",
					Length:            16,
					logicalTypeFields: map[string]string{"logicaltype": "UUID"},
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:     ToPtr(int32(16)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  nil,
				LogicalType:    ToPtr(parquet.LogicalType{UUID: &parquet.UUIDType{}}),
			},
			"",
		},
		"uuid-logicaltype-wrong-length": {
			Tag{
				fieldAttr: fieldAttr{
					Type:              "FIXED_LEN_BYTE_ARRAY",
					Length:            8,
					logicalTypeFields: map[string]string{"logicaltype": "UUID"},
				},
			},
			parquet.SchemaElement{},
			"LogicalType UUID requires FIXED_LEN_BYTE_ARRAY with length 16",
		},
		"float16-logicaltype-wrong-length": {
			Tag{
				fieldAttr: fieldAttr{
					Type:              "FIXED_LEN_BYTE_ARRAY",
					Length:            8,
					logicalTypeFields: map[string]string{"logicaltype": "FLOAT16"},
				},
			},
			parquet.SchemaElement{},
			"LogicalType FLOAT16 requires FIXED_LEN_BYTE_ARRAY with length 2",
		},
		"timestamp-nanos-logicaltype-no-convertedtype": {
			Tag{
				fieldAttr: fieldAttr{
					Type: "INT64",
					logicalTypeFields: map[string]string{
						"logicaltype":                 "TIMESTAMP",
						"logicaltype.isadjustedtoutc": "true",
						"logicaltype.unit":            "NANOS",
					},
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_INT64),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  nil,
				LogicalType:    ToPtr(parquet.LogicalType{TIMESTAMP: &parquet.TimestampType{IsAdjustedToUTC: true, Unit: &parquet.TimeUnit{NANOS: parquet.NewNanoSeconds()}}}),
			},
			"",
		},
		"explicit-convertedtype-preserved": {
			Tag{
				fieldAttr: fieldAttr{
					Type:              "BYTE_ARRAY",
					convertedType:     "UTF8",
					logicalTypeFields: map[string]string{"logicaltype": "JSON"},
				},
			},
			parquet.SchemaElement{
				Type:           ToPtr(parquet.Type_BYTE_ARRAY),
				TypeLength:     ToPtr(int32(0)),
				RepetitionType: ToPtr(parquet.FieldRepetitionType_REQUIRED),
				Scale:          ToPtr(int32(0)),
				Precision:      ToPtr(int32(0)),
				FieldID:        ToPtr(int32(0)),
				ConvertedType:  ToPtr(parquet.ConvertedType_UTF8), // User's explicit value preserved
				LogicalType:    ToPtr(parquet.LogicalType{JSON: &parquet.JsonType{}}),
			},
			"",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			actual, err := NewSchemaElementFromTagMap(&tc.tag)
			if tc.errMsg == "" {
				require.NoError(t, err)
				require.Equal(t, tc.expected, *actual)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestNewSchemaElementFromTagMap_FixedWidthDefaults(t *testing.T) {
	testCases := map[string]struct {
		tag      string
		expected int32
		errMsg   string
	}{
		"uuid-length-omitted": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, logicaltype=UUID", 16, "",
		},
		"uuid-length-given": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID", 16, "",
		},
		"float16-length-omitted": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, logicaltype=FLOAT16", 2, "",
		},
		"float16-length-given": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, length=2, logicaltype=FLOAT16", 2, "",
		},
		"interval-length-omitted": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, convertedtype=INTERVAL", 12, "",
		},
		"interval-length-given": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, length=12, convertedtype=INTERVAL", 12, "",
		},
		"unannotated-flba-given": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, length=4", 4, "",
		},
		"unannotated-flba-omitted": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY", 0,
			"FIXED_LEN_BYTE_ARRAY requires a positive length, got 0",
		},
		"unannotated-flba-length-zero": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, length=0", 0,
			"FIXED_LEN_BYTE_ARRAY requires a positive length, got 0",
		},
		"unannotated-flba-length-negative": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, length=-1", 0,
			"FIXED_LEN_BYTE_ARRAY requires a positive length, got -1",
		},
		"uuid-on-byte-array": {
			"name=v, type=BYTE_ARRAY, logicaltype=UUID", 0,
			"LogicalType UUID can only be used with FIXED_LEN_BYTE_ARRAY",
		},
		"uuid-length-zero": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, length=0, logicaltype=UUID", 0,
			"LogicalType UUID requires FIXED_LEN_BYTE_ARRAY with length 16",
		},
		"uuid-length-wrong": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, length=8, logicaltype=UUID", 0,
			"LogicalType UUID requires FIXED_LEN_BYTE_ARRAY with length 16",
		},
		"float16-length-zero": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, length=0, logicaltype=FLOAT16", 0,
			"LogicalType FLOAT16 requires FIXED_LEN_BYTE_ARRAY with length 2",
		},
		"interval-length-zero": {
			"name=v, type=FIXED_LEN_BYTE_ARRAY, length=0, convertedtype=INTERVAL", 0,
			"ConvertedType INTERVAL requires FIXED_LEN_BYTE_ARRAY with length 12",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			tag, err := StringToTag(tc.tag)
			require.NoError(t, err)
			declared := tag.Length

			schema, err := NewSchemaElementFromTagMap(tag)
			if tc.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expected, *schema.TypeLength)
			// The filled-in width must not leak back into the caller's tag.
			require.Equal(t, declared, tag.Length, "tag mutated")
		})
	}
}

func TestStringToTag(t *testing.T) {
	testCases := map[string]struct {
		tag      string
		expected Tag
		errMsg   string
	}{
		"missing=":         {" name ", Tag{}, "expect 'key=value' but got"},
		"name-only":        {"NAME = John", Tag{InName: "John", ExName: "John"}, ""},
		"inname-only":      {" inname = John ", Tag{InName: "John"}, ""},
		"name-then-inname": {" name=John,inname = Jane ", Tag{InName: "Jane", ExName: "John"}, ""},
		"inname-then-name": {" inname=John,name = Jane ", Tag{InName: "John", ExName: "Jane"}, ""},
		"tag-good":         {"type=BYTE_ARRAY,convertedtype=UTF8", Tag{fieldAttr: fieldAttr{Type: "BYTE_ARRAY", convertedType: "UTF8"}}, ""},
		"tag-bad":          {"foo=bar", Tag{}, "parse tag"},
		"key-good":         {"keytype=INT32,KeyConvertedtype=TIME", Tag{Key: fieldAttr{Type: "INT32", convertedType: "TIME"}}, ""},
		"key-bad":          {"keyfoo=bar", Tag{}, "parse tag"},
		"value-good":       {"valuetype=INT32, valuerepetitiontype=REPEATED", Tag{Value: fieldAttr{Type: "INT32", RepetitionType: parquet.FieldRepetitionType_REPEATED}}, ""},
		"value-bad":        {"valuefoo=bar", Tag{}, "parse tag"},
		"compression-nil":  {"type=INT32", Tag{fieldAttr: fieldAttr{Type: "INT32", CompressionCodec: nil}}, ""}, // CompressionCodec is nil when not specified
		"compression-set":  {"type=INT32,compression=GZIP", Tag{fieldAttr: fieldAttr{Type: "INT32", CompressionCodec: ToPtr(parquet.CompressionCodec_GZIP)}}, ""},
		"bloomfilter":      {"type=INT64,bloomfilter=true", Tag{fieldAttr: fieldAttr{Type: "INT64", bloomFilter: true}}, ""},
		"bloomfilter-size": {"type=INT64,bloomfilter=true,bloomfiltersize=2048", Tag{fieldAttr: fieldAttr{Type: "INT64", bloomFilter: true, bloomFilterSize: 2048}}, ""},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			actual, err := StringToTag(tc.tag)
			if tc.errMsg == "" {
				require.NoError(t, err)
				require.Equal(t, tc.expected, *actual)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestValidateSchemaElement(t *testing.T) {
	testCases := map[string]struct {
		schema parquet.SchemaElement
		errMsg string
	}{
		"nil-type": {
			parquet.SchemaElement{Type: nil},
			"",
		},
		// LogicalType STRING/JSON/BSON/ENUM require BYTE_ARRAY
		"string-logicaltype-byte-array-valid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_BYTE_ARRAY),
				LogicalType: &parquet.LogicalType{STRING: &parquet.StringType{}},
			},
			"",
		},
		"string-logicaltype-int32-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT32),
				LogicalType: &parquet.LogicalType{STRING: &parquet.StringType{}},
			},
			"LogicalType STRING/JSON/BSON/ENUM can only be used with BYTE_ARRAY",
		},
		"json-logicaltype-int64-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT64),
				LogicalType: &parquet.LogicalType{JSON: &parquet.JsonType{}},
			},
			"LogicalType STRING/JSON/BSON/ENUM can only be used with BYTE_ARRAY",
		},
		"bson-logicaltype-fixed-len-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_FIXED_LEN_BYTE_ARRAY),
				LogicalType: &parquet.LogicalType{BSON: &parquet.BsonType{}},
			},
			"LogicalType STRING/JSON/BSON/ENUM can only be used with BYTE_ARRAY",
		},
		"enum-logicaltype-float-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_FLOAT),
				LogicalType: &parquet.LogicalType{ENUM: &parquet.EnumType{}},
			},
			"LogicalType STRING/JSON/BSON/ENUM can only be used with BYTE_ARRAY",
		},
		// LogicalType UUID requires FIXED_LEN_BYTE_ARRAY with length 16
		"uuid-logicaltype-fixed-len-16-valid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:  ToPtr(int32(16)),
				LogicalType: &parquet.LogicalType{UUID: &parquet.UUIDType{}},
			},
			"",
		},
		"uuid-logicaltype-fixed-len-wrong-length-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:  ToPtr(int32(8)),
				LogicalType: &parquet.LogicalType{UUID: &parquet.UUIDType{}},
			},
			"LogicalType UUID requires FIXED_LEN_BYTE_ARRAY with length 16",
		},
		"uuid-logicaltype-fixed-len-nil-length-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:  nil,
				LogicalType: &parquet.LogicalType{UUID: &parquet.UUIDType{}},
			},
			"LogicalType UUID requires FIXED_LEN_BYTE_ARRAY with length 16",
		},
		"uuid-logicaltype-byte-array-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_BYTE_ARRAY),
				LogicalType: &parquet.LogicalType{UUID: &parquet.UUIDType{}},
			},
			"LogicalType UUID can only be used with FIXED_LEN_BYTE_ARRAY",
		},
		// LogicalType DATE requires INT32
		"date-logicaltype-int32-valid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT32),
				LogicalType: &parquet.LogicalType{DATE: &parquet.DateType{}},
			},
			"",
		},
		"date-logicaltype-int64-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT64),
				LogicalType: &parquet.LogicalType{DATE: &parquet.DateType{}},
			},
			"LogicalType DATE can only be used with INT32",
		},
		// LogicalType TIME(MILLIS) requires INT32
		"time-millis-logicaltype-int32-valid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT32),
				LogicalType: &parquet.LogicalType{TIME: &parquet.TimeType{Unit: &parquet.TimeUnit{MILLIS: parquet.NewMilliSeconds()}}},
			},
			"",
		},
		"time-millis-logicaltype-int64-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT64),
				LogicalType: &parquet.LogicalType{TIME: &parquet.TimeType{Unit: &parquet.TimeUnit{MILLIS: parquet.NewMilliSeconds()}}},
			},
			"LogicalType TIME(MILLIS) can only be used with INT32",
		},
		// LogicalType TIME(MICROS/NANOS) requires INT64
		"time-micros-logicaltype-int64-valid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT64),
				LogicalType: &parquet.LogicalType{TIME: &parquet.TimeType{Unit: &parquet.TimeUnit{MICROS: parquet.NewMicroSeconds()}}},
			},
			"",
		},
		"time-nanos-logicaltype-int64-valid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT64),
				LogicalType: &parquet.LogicalType{TIME: &parquet.TimeType{Unit: &parquet.TimeUnit{NANOS: parquet.NewNanoSeconds()}}},
			},
			"",
		},
		"time-micros-logicaltype-int32-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT32),
				LogicalType: &parquet.LogicalType{TIME: &parquet.TimeType{Unit: &parquet.TimeUnit{MICROS: parquet.NewMicroSeconds()}}},
			},
			"LogicalType TIME(MICROS/NANOS) can only be used with INT64",
		},
		// LogicalType TIMESTAMP requires INT64
		"timestamp-logicaltype-int64-valid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT64),
				LogicalType: &parquet.LogicalType{TIMESTAMP: &parquet.TimestampType{Unit: &parquet.TimeUnit{MILLIS: parquet.NewMilliSeconds()}}},
			},
			"",
		},
		"timestamp-logicaltype-int32-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT32),
				LogicalType: &parquet.LogicalType{TIMESTAMP: &parquet.TimestampType{Unit: &parquet.TimeUnit{MILLIS: parquet.NewMilliSeconds()}}},
			},
			"LogicalType TIMESTAMP can only be used with INT64",
		},
		// LogicalType INTEGER bitwidth validation
		"integer-8bit-int32-valid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT32),
				LogicalType: &parquet.LogicalType{INTEGER: &parquet.IntType{BitWidth: 8, IsSigned: true}},
			},
			"",
		},
		"integer-16bit-int32-valid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT32),
				LogicalType: &parquet.LogicalType{INTEGER: &parquet.IntType{BitWidth: 16, IsSigned: false}},
			},
			"",
		},
		"integer-32bit-int32-valid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT32),
				LogicalType: &parquet.LogicalType{INTEGER: &parquet.IntType{BitWidth: 32, IsSigned: true}},
			},
			"",
		},
		"integer-64bit-int64-valid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT64),
				LogicalType: &parquet.LogicalType{INTEGER: &parquet.IntType{BitWidth: 64, IsSigned: true}},
			},
			"",
		},
		"integer-8bit-int64-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT64),
				LogicalType: &parquet.LogicalType{INTEGER: &parquet.IntType{BitWidth: 8, IsSigned: true}},
			},
			"LogicalType INTEGER(bitwidth<=32) can only be used with INT32",
		},
		"integer-64bit-int32-invalid": {
			parquet.SchemaElement{
				Type:        ToPtr(parquet.Type_INT32),
				LogicalType: &parquet.LogicalType{INTEGER: &parquet.IntType{BitWidth: 64, IsSigned: true}},
			},
			"LogicalType INTEGER(bitwidth=64) can only be used with INT64",
		},
		// ConvertedType UTF8/JSON/BSON/ENUM require BYTE_ARRAY
		"utf8-convertedtype-byte-array-valid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_BYTE_ARRAY),
				ConvertedType: ToPtr(parquet.ConvertedType_UTF8),
			},
			"",
		},
		"utf8-convertedtype-int32-invalid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_INT32),
				ConvertedType: ToPtr(parquet.ConvertedType_UTF8),
			},
			"ConvertedType UTF8 can only be used with BYTE_ARRAY",
		},
		"json-convertedtype-float-invalid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_FLOAT),
				ConvertedType: ToPtr(parquet.ConvertedType_JSON),
			},
			"ConvertedType JSON can only be used with BYTE_ARRAY",
		},
		// ConvertedType DATE/TIME_MILLIS/INT_* require INT32
		"date-convertedtype-int32-valid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_INT32),
				ConvertedType: ToPtr(parquet.ConvertedType_DATE),
			},
			"",
		},
		"date-convertedtype-int64-invalid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_INT64),
				ConvertedType: ToPtr(parquet.ConvertedType_DATE),
			},
			"ConvertedType DATE can only be used with INT32",
		},
		"time-millis-convertedtype-int64-invalid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_INT64),
				ConvertedType: ToPtr(parquet.ConvertedType_TIME_MILLIS),
			},
			"ConvertedType TIME_MILLIS can only be used with INT32",
		},
		"int8-convertedtype-int64-invalid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_INT64),
				ConvertedType: ToPtr(parquet.ConvertedType_INT_8),
			},
			"ConvertedType INT_8 can only be used with INT32",
		},
		// ConvertedType INT_64/UINT_64/TIME_MICROS/TIMESTAMP_* require INT64
		"int64-convertedtype-int64-valid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_INT64),
				ConvertedType: ToPtr(parquet.ConvertedType_INT_64),
			},
			"",
		},
		"int64-convertedtype-int32-invalid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_INT32),
				ConvertedType: ToPtr(parquet.ConvertedType_INT_64),
			},
			"ConvertedType INT_64 can only be used with INT64",
		},
		"time-micros-convertedtype-int32-invalid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_INT32),
				ConvertedType: ToPtr(parquet.ConvertedType_TIME_MICROS),
			},
			"ConvertedType TIME_MICROS can only be used with INT64",
		},
		"timestamp-millis-convertedtype-int32-invalid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_INT32),
				ConvertedType: ToPtr(parquet.ConvertedType_TIMESTAMP_MILLIS),
			},
			"ConvertedType TIMESTAMP_MILLIS can only be used with INT64",
		},
		// ConvertedType INTERVAL requires FIXED_LEN_BYTE_ARRAY with length 12
		"interval-convertedtype-fixed-len-12-valid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:    ToPtr(int32(12)),
				ConvertedType: ToPtr(parquet.ConvertedType_INTERVAL),
			},
			"",
		},
		"interval-convertedtype-byte-array-invalid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_BYTE_ARRAY),
				ConvertedType: ToPtr(parquet.ConvertedType_INTERVAL),
			},
			"ConvertedType INTERVAL can only be used with FIXED_LEN_BYTE_ARRAY",
		},
		"interval-convertedtype-fixed-len-wrong-length-invalid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:    ToPtr(int32(16)),
				ConvertedType: ToPtr(parquet.ConvertedType_INTERVAL),
			},
			"ConvertedType INTERVAL requires FIXED_LEN_BYTE_ARRAY with length 12",
		},
		"interval-convertedtype-fixed-len-nil-length-invalid": {
			parquet.SchemaElement{
				Type:          ToPtr(parquet.Type_FIXED_LEN_BYTE_ARRAY),
				TypeLength:    nil,
				ConvertedType: ToPtr(parquet.ConvertedType_INTERVAL),
			},
			"ConvertedType INTERVAL requires FIXED_LEN_BYTE_ARRAY with length 12",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := ValidateSchemaElement(&tc.schema)
			if tc.errMsg == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestValidateEncodingForDataPageVersion(t *testing.T) {
	testCases := map[string]struct {
		encoding parquet.Encoding
		version  int32
		errMsg   string
	}{
		// PLAIN_DICTIONARY is v1 only
		"plain-dictionary-v1-valid": {
			parquet.Encoding_PLAIN_DICTIONARY,
			1,
			"",
		},
		"plain-dictionary-v2-invalid": {
			parquet.Encoding_PLAIN_DICTIONARY,
			2,
			"PLAIN_DICTIONARY encoding is deprecated and only valid for data page v1",
		},
		// Delta encodings are v2 only
		"delta-binary-packed-v2-valid": {
			parquet.Encoding_DELTA_BINARY_PACKED,
			2,
			"",
		},
		"delta-binary-packed-v1-invalid": {
			parquet.Encoding_DELTA_BINARY_PACKED,
			1,
			"DELTA_BINARY_PACKED encoding is only supported for data page v2",
		},
		"delta-byte-array-v2-valid": {
			parquet.Encoding_DELTA_BYTE_ARRAY,
			2,
			"",
		},
		"delta-byte-array-v1-valid": {
			parquet.Encoding_DELTA_BYTE_ARRAY,
			1,
			"",
		},
		"delta-length-byte-array-v2-valid": {
			parquet.Encoding_DELTA_LENGTH_BYTE_ARRAY,
			2,
			"",
		},
		"delta-length-byte-array-v1-invalid": {
			parquet.Encoding_DELTA_LENGTH_BYTE_ARRAY,
			1,
			"DELTA_LENGTH_BYTE_ARRAY encoding is only supported for data page v2",
		},
		// Other encodings work with both versions
		"plain-v1-valid": {
			parquet.Encoding_PLAIN,
			1,
			"",
		},
		"plain-v2-valid": {
			parquet.Encoding_PLAIN,
			2,
			"",
		},
		"rle-dictionary-v1-valid": {
			parquet.Encoding_RLE_DICTIONARY,
			1,
			"",
		},
		"rle-dictionary-v2-valid": {
			parquet.Encoding_RLE_DICTIONARY,
			2,
			"",
		},
		"rle-v1-valid": {
			parquet.Encoding_RLE,
			1,
			"",
		},
		"rle-v2-valid": {
			parquet.Encoding_RLE,
			2,
			"",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := ValidateEncodingForDataPageVersion("TestField", tc.encoding, tc.version)
			if tc.errMsg == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}
}

func TestStringToVariableName(t *testing.T) {
	testCases := map[string]struct {
		str      string
		expected string
	}{
		"empty":        {"", ""},
		"invalid-char": {"!@#", "PARGO_PREFIX_336435"},
		"no-change":    {"Name", "Name"},
		"title":        {"name", "Name"},
		"prefix":       {"12", "PARGO_PREFIX_12"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			varName := StringToVariableName(tc.str)
			require.Equal(t, tc.expected, varName)
		})
	}
}

func TestNewSchemaElementFromTagMap_Errors(t *testing.T) {
	t.Run("invalid convertedtype returns error", func(t *testing.T) {
		tag := &Tag{
			fieldAttr: fieldAttr{
				Type:          "INT32",
				convertedType: "INVALID_CONVERTED_TYPE",
			},
		}
		schema, err := NewSchemaElementFromTagMap(tag)
		require.Error(t, err)
		require.Contains(t, err.Error(), "with convertedtype [INVALID_CONVERTED_TYPE]")
		require.Nil(t, schema)
	})
}

func TestGetLogicalTypeFromTag_Errors(t *testing.T) {
	t.Run("invalid logicaltype returns error", func(t *testing.T) {
		tag := &Tag{
			fieldAttr: fieldAttr{
				logicalTypeFields: map[string]string{
					"logicaltype":           "DECIMAL",
					"logicaltype.precision": "abc",
				},
			},
		}
		lt, err := GetLogicalTypeFromTag(tag)
		require.Error(t, err)
		require.Contains(t, err.Error(), "parse logicaltype.precision")
		require.Nil(t, lt)
	})
}

func TestValidateTagAnnotations(t *testing.T) {
	tests := []struct {
		name        string
		tag         *Tag
		errContains string
	}{
		{
			name: "valid_empty_annotations",
			tag:  &Tag{InName: "Group"},
		},
		{
			name: "valid_convertedtype",
			tag: &Tag{
				InName: "Group",
				fieldAttr: fieldAttr{
					convertedType: "MAP",
				},
			},
		},
		{
			name: "invalid_convertedtype",
			tag: &Tag{
				InName: "Group",
				fieldAttr: fieldAttr{
					convertedType: "INVALID_CONVERTED_TYPE",
				},
			},
			errContains: "with convertedtype [INVALID_CONVERTED_TYPE]",
		},
		{
			name: "invalid_logicaltype",
			tag: &Tag{
				InName: "Group",
				fieldAttr: fieldAttr{
					logicalTypeFields: map[string]string{
						"logicaltype":           "DECIMAL",
						"logicaltype.precision": "bad",
					},
				},
			},
			errContains: "parse logicaltype.precision",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateTagAnnotations(tc.tag)
			if tc.errContains != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errContains)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestHeadToUpper(t *testing.T) {
	testCases := map[string]struct {
		str      string
		expected string
	}{
		"empty":          {"", ""},
		"lowercase":      {"hello", "Hello"},
		"uppercase":      {"HeHH", "HeHH"},
		"not-alphabetic": {"123", "PARGO_PREFIX_123"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			actual := headToUpper(tc.str)
			require.Equal(t, tc.expected, actual)
		})
	}
}

func TestBloomFilterConfig(t *testing.T) {
	testCases := map[string]struct {
		tag             string
		expectedEnabled bool
		expectedSize    int32
	}{
		"untagged":     {"name=col, type=INT64", false, 0},
		"default-size": {"name=col, type=INT64, bloomfilter=true", true, 0},
		"sized":        {"name=col, type=INT64, bloomfilter=true, bloomfiltersize=2048", true, 2048},
		"disabled":     {"name=col, type=INT64, bloomfilter=false, bloomfiltersize=2048", false, 2048},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			tag, err := StringToTag(tc.tag)
			require.NoError(t, err)

			enabled, size := tag.BloomFilterConfig()
			require.Equal(t, tc.expectedEnabled, enabled)
			require.Equal(t, tc.expectedSize, size)
		})
	}

	t.Run("set-matches-tag", func(t *testing.T) {
		tagged, err := StringToTag("name=col, type=INT64, bloomfilter=true, bloomfiltersize=4096")
		require.NoError(t, err)

		built := &Tag{}
		built.SetBloomFilter(true, 4096)

		enabled, size := built.BloomFilterConfig()
		taggedEnabled, taggedSize := tagged.BloomFilterConfig()
		require.Equal(t, taggedEnabled, enabled)
		require.Equal(t, taggedSize, size)

		built.SetBloomFilter(false, 0)
		enabled, size = built.BloomFilterConfig()
		require.False(t, enabled)
		require.Zero(t, size)
	})

	t.Run("key-and-value-tags", func(t *testing.T) {
		tag, err := StringToTag("name=m, type=MAP, keytype=BYTE_ARRAY, keybloomfilter=true, keybloomfiltersize=2048, valuetype=INT64, valuebloomfilter=true")
		require.NoError(t, err)

		enabled, size := tag.Key.BloomFilterConfig()
		require.True(t, enabled)
		require.Equal(t, int32(2048), size)

		enabled, size = tag.Value.BloomFilterConfig()
		require.True(t, enabled)
		require.Zero(t, size)

		// the embedded attributes describe the map itself, which carries no filter
		enabled, _ = tag.BloomFilterConfig()
		require.False(t, enabled)
	})

	// Key and Value attributes become the physical child columns, so a programmatic setting has to
	// survive that copy to reach the writer.
	t.Run("set-on-key-and-value", func(t *testing.T) {
		built := &Tag{}
		built.Key.SetBloomFilter(true, 2048)
		built.Value.SetBloomFilter(true, 0)

		enabled, size := GetKeyTagMap(built).BloomFilterConfig()
		require.True(t, enabled)
		require.Equal(t, int32(2048), size)

		enabled, size = GetValueTagMap(built).BloomFilterConfig()
		require.True(t, enabled)
		require.Zero(t, size)
	})
}
