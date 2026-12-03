package writer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/marshal"
	"github.com/hangxie/parquet-go/v3/reader"
	"github.com/hangxie/parquet-go/v3/source/buffer"
	"github.com/hangxie/parquet-go/v3/source/writerfile"
	"github.com/hangxie/parquet-go/v3/types"
)

func TestJSONWriter(t *testing.T) {
	t.Run("new_json_writer/valid_schema", func(t *testing.T) {
		jsonSchema := `{
			"Tag": "name=parquet-go-root",
			"Fields": [
				{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"},
				{"Tag": "name=age, type=INT32"}
			]
		}`

		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		jw, err := NewJSONWriter(jsonSchema, fw, WithNP(1))

		require.NoError(t, err)
		require.NotNil(t, jw)
		require.NotNil(t, jw.SchemaHandler)
		require.Equal(t, int64(1), jw.np)

		// Clean up
		err = jw.WriteStop()
		require.NoError(t, err)
	})

	t.Run("new_json_writer/invalid_json_schema", func(t *testing.T) {
		invalidSchema := `{"invalid": json syntax}`

		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		jw, err := NewJSONWriter(invalidSchema, fw, WithNP(1))

		require.Error(t, err)
		require.Contains(t, err.Error(), "unmarshal json schema")
		require.Nil(t, jw)
	})

	t.Run("new_json_writer/empty_schema", func(t *testing.T) {
		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		jw, err := NewJSONWriter("", fw, WithNP(1))

		require.Error(t, err)
		require.Contains(t, err.Error(), "unmarshal json schema")
		require.Nil(t, jw)
	})

	t.Run("new_json_writer/malformed_schema", func(t *testing.T) {
		malformedSchema := `{
			"Tag": "name=parquet-go-root",
			"Fields": [
				{"Tag": "name=name, type=INVALID_TYPE"}
			]
		}`

		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		jw, err := NewJSONWriter(malformedSchema, fw, WithNP(1))

		require.Error(t, err)
		require.Contains(t, err.Error(), "not a valid Type")
		require.Nil(t, jw)
	})

	t.Run("new_json_writer_from_writer/successful_creation", func(t *testing.T) {
		jsonSchema := `{
			"Tag": "name=parquet-go-root",
			"Fields": [
				{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"},
				{"Tag": "name=age, type=INT32"}
			]
		}`

		var buf bytes.Buffer
		jw, err := NewJSONWriterFromWriter(jsonSchema, &buf, WithNP(2))

		require.NoError(t, err)
		require.NotNil(t, jw)
		require.Equal(t, int64(2), jw.np)

		// Clean up
		err = jw.WriteStop()
		require.NoError(t, err)
	})

	t.Run("new_json_writer_from_writer/invalid_schema", func(t *testing.T) {
		invalidSchema := `not valid json`

		var buf bytes.Buffer
		jw, err := NewJSONWriterFromWriter(invalidSchema, &buf, WithNP(1))

		require.Error(t, err)
		require.Contains(t, err.Error(), "unmarshal json schema")
		require.Nil(t, jw)
	})

	t.Run("new_json_writer_with_options", func(t *testing.T) {
		jsonSchema := `{
			"Tag": "name=parquet-go-root",
			"Fields": [
				{"Tag": "name=id, type=INT32"}
			]
		}`

		var buf bytes.Buffer
		fw := writerfile.NewWriterFile(&buf)
		jw, err := NewJSONWriter(
			jsonSchema, fw,
			WithNP(8),
			WithPageSize(16384),
			WithRowGroupSize(256*1024*1024),
		)
		require.NoError(t, err)
		require.Equal(t, int64(8), jw.np)
		require.Equal(t, int64(16384), jw.pageSize)
		require.Equal(t, int64(256*1024*1024), jw.rowGroupSize)

		err = jw.WriteStop()
		require.NoError(t, err)
	})

	t.Run("write", func(t *testing.T) {
		tests := []struct {
			name           string
			jsonSchema     string
			writeData      []any // Can be string or []byte
			expectWriteErr bool
			expectStopErr  bool
			stopErrMsg     string
			expectRows     *int64                                                // nil means don't check rows
			minBufSize     int                                                   // minimum buffer size after write
			customTest     func(t *testing.T, jw *JSONWriter, buf *bytes.Buffer) // For special test cases
		}{
			{
				name: "simple_data",
				jsonSchema: `{
					"Tag": "name=parquet-go-root",
					"Fields": [
						{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"},
						{"Tag": "name=age, type=INT32"},
						{"Tag": "name=active, type=BOOLEAN"}
					]
				}`,
				writeData: []any{
					`{"name": "Alice", "age": 25, "active": true}`,
					`{"name": "Bob", "age": 30, "active": false}`,
					`{"name": "Charlie", "age": 35, "active": true}`,
				},
				expectWriteErr: false,
				expectStopErr:  false,
				expectRows:     func() *int64 { r := int64(3); return &r }(),
				minBufSize:     4,
			},
			{
				name: "byte_slice_input",
				jsonSchema: `{
					"Tag": "name=parquet-go-root",
					"Fields": [
						{"Tag": "name=id, type=INT32"}
					]
				}`,
				writeData: []any{
					[]byte(`{"id": 42}`),
				},
				expectWriteErr: false,
				expectStopErr:  false,
				minBufSize:     4,
			},
			{
				name: "invalid_json_data",
				jsonSchema: `{
					"Tag": "name=parquet-go-root",
					"Fields": [
						{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"}
					]
				}`,
				writeData: []any{
					`{"name": "Alice"`, // Missing closing brace
				},
				expectWriteErr: false, // Write doesn't validate immediately
				expectStopErr:  true,  // Error occurs during marshaling
				stopErrMsg:     "unexpected EOF",
				minBufSize:     4,
			},
			{
				name: "empty_data",
				jsonSchema: `{
					"Tag": "name=parquet-go-root",
					"Fields": [
						{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"}
					]
				}`,
				writeData:      []any{}, // No data
				expectWriteErr: false,
				expectStopErr:  false,
				minBufSize:     4,
			},
			{
				name: "nested_structure",
				jsonSchema: `{
					"Tag": "name=parquet-go-root",
					"Fields": [
						{"Tag": "name=user_id, type=INT64"},
						{"Tag": "name=metadata, type=BYTE_ARRAY, convertedtype=UTF8"}
					]
				}`,
				writeData: []any{
					`{"user_id": 123, "metadata": "{\"country\": \"US\", \"city\": \"NYC\"}"}`,
				},
				expectWriteErr: false,
				expectStopErr:  false,
				minBufSize:     4,
			},
			{
				name: "null_values",
				jsonSchema: `{
					"Tag": "name=parquet-go-root",
					"Fields": [
						{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"},
						{"Tag": "name=age, type=INT32, repetitiontype=OPTIONAL"}
					]
				}`,
				writeData: []any{
					`{"name": "Alice", "age": 25}`,
					`{"name": "Bob", "age": null}`,
					`{"name": "Charlie"}`, // Missing age field
				},
				expectWriteErr: false,
				expectStopErr:  false,
				minBufSize:     4,
			},
			{
				name: "write_after_stop",
				jsonSchema: `{
					"Tag": "name=parquet-go-root",
					"Fields": [
						{"Tag": "name=id, type=INT32"}
					]
				}`,
				writeData:      []any{},
				expectWriteErr: false,
				expectStopErr:  false,
				minBufSize:     4,
				customTest: func(t *testing.T, jw *JSONWriter, buf *bytes.Buffer) {
					// Stop the writer first
					err := jw.WriteStop()
					require.NoError(t, err)

					// Try to write after stop - should handle gracefully
					_ = jw.Write(`{"id": 1}`)
					// The behavior depends on implementation, just verify no panic
				},
			},
			{
				name: "multiple_stops",
				jsonSchema: `{
					"Tag": "name=parquet-go-root",
					"Fields": [
						{"Tag": "name=id, type=INT32"}
					]
				}`,
				writeData:      []any{},
				expectWriteErr: false,
				expectStopErr:  false,
				minBufSize:     4,
				customTest: func(t *testing.T, jw *JSONWriter, buf *bytes.Buffer) {
					// Call WriteStop multiple times
					err1 := jw.WriteStop()
					_ = jw.WriteStop() // Second call may error, but shouldn't panic

					// At least the first call should succeed
					require.NoError(t, err1)
				},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				var buf bytes.Buffer
				jw, err := NewJSONWriterFromWriter(tt.jsonSchema, &buf, WithNP(1))
				require.NoError(t, err)

				// Handle custom test cases
				if tt.customTest != nil {
					tt.customTest(t, jw, &buf)
					return
				}

				// Write test data
				var writeErr error
				for _, data := range tt.writeData {
					writeErr = jw.Write(data)
					if tt.expectWriteErr {
						break
					}
					require.NoError(t, writeErr)
				}

				if tt.expectWriteErr {
					require.Error(t, writeErr)
					return
				}

				// Stop the writer
				stopErr := jw.WriteStop()
				if tt.expectStopErr {
					require.Error(t, stopErr)
					require.Contains(t, stopErr.Error(), tt.stopErrMsg)
					return
				}
				require.NoError(t, stopErr)

				// Verify buffer size
				require.Greater(t, buf.Len(), tt.minBufSize)

				// Verify row count if specified
				if tt.expectRows != nil {
					pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
					//nolint:staticcheck
					pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
					require.NoError(t, err)

					numRows := pr.GetNumRows()
					require.Equal(t, *tt.expectRows, numRows)

					//nolint:staticcheck
					_ = pr.ReadStop()
					_ = pf.Close()
				}
			})
		}
	})
}

func TestJSONWriterCopiesReusedDocuments(t *testing.T) {
	type record struct {
		N int32 `parquet:"name=n, type=INT32"`
	}
	var buf bytes.Buffer
	jw, err := NewJSONWriter(`{"Tag":"name=parquet-go-root","Fields":[{"Tag":"name=n, type=INT32"}]}`, writerfile.NewWriterFile(&buf), WithNP(1))
	require.NoError(t, err)
	doc := []byte(`{"n":0}`)
	for i := range 3 {
		doc[5] = byte('0' + i)
		require.NoError(t, jw.Write(doc))
	}
	doc[5] = '9'
	require.NoError(t, jw.WriteStop())

	pr, err := reader.NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytes(buf.Bytes()), new(record), reader.WithNP(1))
	require.NoError(t, err)
	got := make([]record, 3)
	require.NoError(t, pr.ReadWithContext(context.Background(), &got))
	require.Equal(t, []record{{0}, {1}, {2}}, got)
}

func TestJSONWriterUUID(t *testing.T) {
	jsonSchema := `{
		"Tag": "name=parquet-go-root",
		"Fields": [
			{"Tag": "name=id, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID"}
		]
	}`

	testCases := map[string]struct {
		value  string
		errMsg string
	}{
		"dashed":         {"550e8400-e29b-41d4-a716-446655440000", ""},
		"urn":            {"urn:uuid:550e8400-e29b-41d4-a716-446655440000", ""},
		"not_a_uuid":     {"not-a-uuid", "parse UUID"},
		"truncated":      {"550e8400-e29b-41d4-a716-44665544", "parse UUID"},
		"square_bracket": {"[550e8400-e29b-41d4-a716-446655440000]", "parse UUID"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			jw, err := NewJSONWriterFromWriter(jsonSchema, &buf, WithNP(1))
			require.NoError(t, err)

			// Write buffers the row, so a conversion failure surfaces on the flush
			// that WriteStop performs rather than from Write itself.
			err = jw.Write(fmt.Sprintf(`{"id": %q}`, tc.value))
			require.NoError(t, err)
			err = jw.WriteStop()
			if tc.errMsg == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			}
		})
	}

	t.Run("column_wrong_length", func(t *testing.T) {
		badSchema := `{
			"Tag": "name=parquet-go-root",
			"Fields": [
				{"Tag": "name=id, type=FIXED_LEN_BYTE_ARRAY, length=8, logicaltype=UUID"}
			]
		}`
		var buf bytes.Buffer
		_, err := NewJSONWriterFromWriter(badSchema, &buf, WithNP(1))
		require.Error(t, err)
		require.Contains(t, err.Error(), "LogicalType UUID requires FIXED_LEN_BYTE_ARRAY with length 16")
	})
}

func TestJSONWriterValidatesEncryptionColumnKeys(t *testing.T) {
	t.Parallel()

	jsonSchema := `{
		"Tag": "name=parquet_go_root",
		"Fields": [
			{"Tag": "name=id, type=INT32"},
			{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8"}
		]
	}`

	t.Run("unknown column encryption path is rejected", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		_, err := NewJSONWriter(
			jsonSchema,
			writerfile.NewWriterFile(&buf),
			WithFooterKey([]byte("0123456789abcdef")),
			WithColumnEncrypted("invalid_name", ColumnKey([]byte("abcdef0123456789"))),
		)
		require.ErrorContains(t, err, "invalid_name")
	})

	t.Run("valid column encryption path is accepted", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		_, err := NewJSONWriter(
			jsonSchema,
			writerfile.NewWriterFile(&buf),
			WithFooterKey([]byte("0123456789abcdef")),
			WithColumnEncrypted("name", ColumnKey([]byte("abcdef0123456789"))),
		)
		require.NoError(t, err)
	})
}

func TestJSONWriterInterval(t *testing.T) {
	jsonSchema := `{
		"Tag": "name=parquet-go-root",
		"Fields": [
			{"Tag": "name=span, type=FIXED_LEN_BYTE_ARRAY, length=12, convertedtype=INTERVAL"}
		]
	}`

	testCases := map[string]struct {
		value    string
		expected []byte
	}{
		"months_days_seconds": {"2 mon 3 day 4.500 sec", []byte{2, 0, 0, 0, 3, 0, 0, 0, 0x94, 0x11, 0, 0}},
		"days_only":           {"1 day", []byte{0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0}},
		"seconds_only":        {"7200.000 sec", []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0xdd, 0x6d, 0}},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			jw, err := NewJSONWriterFromWriter(jsonSchema, &buf, WithNP(1))
			require.NoError(t, err)
			require.NoError(t, jw.Write(fmt.Sprintf(`{"span": %q}`, tc.value)))
			require.NoError(t, jw.WriteStop())

			pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
			//nolint:staticcheck
			pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
			require.NoError(t, err)

			values, _, _, err := pr.ReadColumnByPathWithContext(t.Context(), "parquet-go-root"+common.ParGoPathDelimiter+"span", 1)
			require.NoError(t, err)
			require.Len(t, values, 1)
			require.Equal(t, string(tc.expected), values[0])

			//nolint:staticcheck
			_ = pr.ReadStop()
			_ = pf.Close()
		})
	}
}

func TestJSONWriterIntervalRejectsMalformed(t *testing.T) {
	jsonSchema := `{
		"Tag": "name=parquet-go-root",
		"Fields": [
			{"Tag": "name=span, type=FIXED_LEN_BYTE_ARRAY, length=12, convertedtype=INTERVAL"}
		]
	}`

	for name, value := range map[string]string{
		"not_an_interval":     "garbage",
		"unknown_unit":        "2 mon 3 zzz",
		"negative_seconds":    "-1 sec",
		"overflowing_seconds": "5000000 sec",
	} {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			jw, err := NewJSONWriterFromWriter(jsonSchema, &buf, WithNP(1))
			require.NoError(t, err)

			// Write buffers the row, so a conversion failure surfaces on the flush
			// that WriteStop performs rather than from Write itself.
			require.NoError(t, jw.Write(fmt.Sprintf(`{"span": %q}`, value)))
			err = jw.WriteStop()
			require.Error(t, err)
			require.Contains(t, err.Error(), "parse INTERVAL")
		})
	}
}

func TestJSONWriterTimeRejectsOutOfRange(t *testing.T) {
	// TIME is elapsed time since midnight, so only [0, 24h) is writable. These used to be
	// stored as given and read back as strings such as "00:00:-1.000" and "25:00:00.000",
	// which rewrote as 0 and 25.
	jsonSchema := `{
		"Tag": "name=parquet-go-root",
		"Fields": [
			{"Tag": "name=millis, type=INT32, convertedtype=TIME_MILLIS"},
			{"Tag": "name=micros, type=INT64, logicaltype=TIME, logicaltype.unit=MICROS, logicaltype.isadjustedtoutc=false"}
		]
	}`

	testCases := map[string]struct {
		millis string
		micros string
	}{
		"negative":          {"-1000", "0"},
		"past_midnight":     {"90000000", "0"},
		"micros_negative":   {"0", "-1000000"},
		"micros_full_day":   {"0", "86400000000"},
		"rendered_clock":    {`"25:00:00.000"`, "0"},
		"fractional":        {"1.9", "0"},
		"negative_fraction": {"-0.5", "0"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			jw, err := NewJSONWriterFromWriter(jsonSchema, &buf, WithNP(1))
			require.NoError(t, err)

			// Write buffers the row, so a conversion failure surfaces on the flush
			// that WriteStop performs rather than from Write itself.
			require.NoError(t, jw.Write(fmt.Sprintf(`{"millis": %s, "micros": %s}`, tc.millis, tc.micros)))
			require.Error(t, jw.WriteStop())
		})
	}

	t.Run("in_range_round_trips", func(t *testing.T) {
		var buf bytes.Buffer
		jw, err := NewJSONWriterFromWriter(jsonSchema, &buf, WithNP(1))
		require.NoError(t, err)
		require.NoError(t, jw.Write(`{"millis": "23:59:59.999", "micros": 86399999999}`))
		require.NoError(t, jw.WriteStop())

		pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
		//nolint:staticcheck
		pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
		require.NoError(t, err)

		millis, _, _, err := pr.ReadColumnByPathWithContext(t.Context(), "parquet-go-root"+common.ParGoPathDelimiter+"millis", 1)
		require.NoError(t, err)
		require.Equal(t, int32(86399999), millis[0])

		micros, _, _, err := pr.ReadColumnByPathWithContext(t.Context(), "parquet-go-root"+common.ParGoPathDelimiter+"micros", 1)
		require.NoError(t, err)
		require.Equal(t, int64(86399999999), micros[0])

		//nolint:staticcheck
		_ = pr.ReadStop()
		_ = pf.Close()
	})
}

func TestJSONWriterDecimalPrecision(t *testing.T) {
	// Every value here needs more than float64's ~15.9 significant digits, the precision
	// DECIMAL exists to provide.
	testCases := map[string]struct {
		field    string
		value    string
		unscaled string
		length   int
	}{
		"int64_scale_0": {
			field:    "type=INT64, convertedtype=DECIMAL, scale=0, precision=18",
			value:    "999999999999999999",
			unscaled: "999999999999999999",
		},
		"int64_scale_2": {
			field:    "type=INT64, convertedtype=DECIMAL, scale=2, precision=18",
			value:    `"9999999999999999.99"`,
			unscaled: "999999999999999999",
		},
		"flba_scale_2": {
			field:    "type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=38, length=16",
			value:    `"123456789012345678901234.56"`,
			unscaled: "12345678901234567890123456",
			length:   16,
		},
		"flba_logicaltype": {
			field:    "type=FIXED_LEN_BYTE_ARRAY, logicaltype=DECIMAL, logicaltype.precision=38, logicaltype.scale=2, length=16",
			value:    `"-123456789012345678901234.56"`,
			unscaled: "-12345678901234567890123456",
			length:   16,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			jsonSchema := fmt.Sprintf(`{
				"Tag": "name=parquet-go-root",
				"Fields": [
					{"Tag": "name=v, %s"}
				]
			}`, tc.field)

			var buf bytes.Buffer
			jw, err := NewJSONWriterFromWriter(jsonSchema, &buf, WithNP(1))
			require.NoError(t, err)
			require.NoError(t, jw.Write(fmt.Sprintf(`{"v": %s}`, tc.value)))
			require.NoError(t, jw.WriteStop())

			pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
			//nolint:staticcheck
			pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
			require.NoError(t, err)

			values, _, _, err := pr.ReadColumnByPathWithContext(t.Context(), "parquet-go-root"+common.ParGoPathDelimiter+"v", 1)
			require.NoError(t, err)
			require.Len(t, values, 1)
			if tc.length == 0 {
				expected, ok := new(big.Int).SetString(tc.unscaled, 10)
				require.True(t, ok)
				require.Equal(t, expected.Int64(), values[0])
			} else {
				require.Equal(t, types.StrIntToBinary(tc.unscaled, "BigEndian", tc.length, true), values[0])
			}

			//nolint:staticcheck
			_ = pr.ReadStop()
			_ = pf.Close()
		})
	}
}

func TestJSONWriterDecimalRejectsOutOfRange(t *testing.T) {
	for name, tc := range map[string]struct {
		field  string
		value  string
		errMsg string
	}{
		"not_a_number": {
			field:  "type=INT64, convertedtype=DECIMAL, scale=2, precision=18",
			value:  `"not a number"`,
			errMsg: "parse DECIMAL",
		},
		"exceeds_precision": {
			field:  "type=INT32, convertedtype=DECIMAL, scale=0, precision=9",
			value:  "99999999999",
			errMsg: "exceeds precision 9",
		},
		"int32_overflow": {
			field:  "type=INT32, convertedtype=DECIMAL, scale=0, precision=11",
			value:  "99999999999",
			errMsg: "does not fit in INT32",
		},
		"flba_too_narrow": {
			field:  "type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=38, length=4",
			value:  `"123456789012345678901234.56"`,
			errMsg: "does not fit in 4 bytes",
		},
	} {
		t.Run(name, func(t *testing.T) {
			jsonSchema := fmt.Sprintf(`{
				"Tag": "name=parquet-go-root",
				"Fields": [
					{"Tag": "name=v, %s"}
				]
			}`, tc.field)

			var buf bytes.Buffer
			jw, err := NewJSONWriterFromWriter(jsonSchema, &buf, WithNP(1))
			require.NoError(t, err)
			require.NoError(t, jw.Write(fmt.Sprintf(`{"v": %s}`, tc.value)))
			err = jw.WriteStop()
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errMsg)
		})
	}
}

func TestJSONWriterTextConvertedTypes(t *testing.T) {
	testCases := map[string]struct {
		convertedType string
		value         string
	}{
		// Values that are also valid base64 must survive as text rather than being decoded.
		"enum_base64_looking": {"ENUM", "TEST"},
		"enum_plain":          {"ENUM", "ACTIVE"},
		"json_base64_looking": {"JSON", "null"},
		"json_object":         {"JSON", `{"a":1}`},
		"utf8_base64_looking": {"UTF8", "TEST"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			jsonSchema := fmt.Sprintf(`{
				"Tag": "name=parquet-go-root",
				"Fields": [
					{"Tag": "name=v, type=BYTE_ARRAY, convertedtype=%s"}
				]
			}`, tc.convertedType)

			var buf bytes.Buffer
			jw, err := NewJSONWriterFromWriter(jsonSchema, &buf, WithNP(1))
			require.NoError(t, err)
			row, err := json.Marshal(map[string]string{"v": tc.value})
			require.NoError(t, err)
			require.NoError(t, jw.Write(string(row)))
			require.NoError(t, jw.WriteStop())

			pf := buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes())
			//nolint:staticcheck
			pr, err := reader.NewParquetReader(pf, nil, reader.WithNP(1))
			require.NoError(t, err)

			values, _, _, err := pr.ReadColumnByPathWithContext(t.Context(), "parquet-go-root"+common.ParGoPathDelimiter+"v", 1)
			require.NoError(t, err)
			require.Len(t, values, 1)
			require.Equal(t, tc.value, values[0])

			//nolint:staticcheck
			_ = pr.ReadStop()
			_ = pf.Close()
		})
	}
}

func TestJSONWriterFixedLenByteArrayWidth(t *testing.T) {
	jsonSchema := `{
		"Tag": "name=parquet-go-root",
		"Fields": [
			{"Tag": "name=V, type=FIXED_LEN_BYTE_ARRAY, length=16"}
		]
	}`

	testCases := map[string]struct {
		value  string
		errMsg string
	}{
		"base64-width-match": {
			"YWJjZGVmZ2hpamtsbW5vcA==", "",
		},
		"decoded-width-decides": {
			// Valid base64, but it decodes to 12 bytes rather than the column's 16;
			// the 16 characters themselves are no longer a second reading.
			"0123456789abcdef",
			`FIXED_LEN_BYTE_ARRAY "0123456789abcdef" decodes to 12 bytes, column length is 16`,
		},
		"not-base64": {
			"abc", `FIXED_LEN_BYTE_ARRAY "abc" is not valid base64`,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			jw, err := NewJSONWriter(jsonSchema, writerfile.NewWriterFile(&buf), WithNP(1))
			require.NoError(t, err)

			// A JSON row is converted while the row group is flushed, so a value the
			// converter cannot fit reaches the caller from WriteStop rather than Write.
			require.NoError(t, jw.Write(`{"V":"`+tc.value+`"}`))
			err = jw.WriteStop()
			if tc.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
				return
			}
			require.NoError(t, err)
		})
	}
}

// TestJSONWriterInt96 pins the text forms an INT96 column takes, each of which must encode to
// the 12 bytes the writer now requires, read back as []byte and as string.
func TestJSONWriterInt96(t *testing.T) {
	jsonSchema := `{
		"Tag": "name=parquet-go-root",
		"Fields": [
			{"Tag": "name=V, type=INT96"}
		]
	}`
	type bytesRow struct {
		V []byte `parquet:"name=V, type=INT96"`
	}
	type stringRow struct {
		V string `parquet:"name=V, type=INT96"`
	}

	testCases := map[string]struct {
		value  string
		want   []byte
		errMsg string
	}{
		"timestamp": {
			value: "2024-01-02T03:04:05Z",
			want:  []byte(types.TimeToINT96(time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC))),
		},
		"legacy-integer": {
			value: "12345",
			want:  []byte{0x39, 0x30, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		},
		"legacy-negative-integer": {
			value: "-1",
			want:  bytes.Repeat([]byte{0xff}, 12),
		},
		"not-a-timestamp": {
			value:  "not-a-time",
			errMsg: `parse INT96 timestamp "not-a-time"`,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			jw, err := NewJSONWriter(jsonSchema, writerfile.NewWriterFile(&buf), WithNP(1))
			require.NoError(t, err)
			require.NoError(t, jw.Write(`{"V":"`+tc.value+`"}`))
			err = jw.WriteStop()
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)

			pr, err := reader.NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes()), new(bytesRow))
			require.NoError(t, err)
			gotBytes := make([]bytesRow, 1)
			require.NoError(t, pr.ReadWithContext(context.Background(), &gotBytes))
			require.Equal(t, tc.want, gotBytes[0].V)

			pr, err = reader.NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes()), new(stringRow))
			require.NoError(t, err)
			gotString := make([]stringRow, 1)
			require.NoError(t, pr.ReadWithContext(context.Background(), &gotString))
			require.Equal(t, string(tc.want), gotString[0].V)
		})
	}
}

// TestJSONWriterRejectsMismatchedShape covers the row count the writer promises: an object
// handed to a primitive column contributed no value, so two rows in gave one value out.
func TestJSONWriterRejectsMismatchedShape(t *testing.T) {
	const jsonSchema = `{
		"Tag": "name=parquet-go-root",
		"Fields": [{"Tag": "name=Col, type=BYTE_ARRAY, repetitiontype=REQUIRED"}]
	}`

	for _, tt := range []struct {
		name   string
		rows   []string
		errMsg string
	}{
		{
			name:   "object",
			rows:   []string{`{"Col":{"not":"base64"}}`, `{"Col":"aGVsbG8="}`},
			errMsg: "cannot take a JSON object",
		},
		{
			name:   "array",
			rows:   []string{`{"Col":["aGk=","aGk="]}`, `{"Col":"aGVsbG8="}`},
			errMsg: "cannot take a JSON array",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			jw, err := NewJSONWriterFromWriter(jsonSchema, &buf, WithNP(1))
			require.NoError(t, err)

			// Rows are converted when the row group is flushed, so the error can come
			// from any of Write, Flush or WriteStop.
			for _, row := range tt.rows {
				if err = jw.Write(row); err != nil {
					break
				}
			}
			if err == nil {
				err = jw.WriteStop()
			}
			require.ErrorContains(t, err, tt.errMsg)
		})
	}

	t.Run("every row lands when the shapes match", func(t *testing.T) {
		var buf bytes.Buffer
		jw, err := NewJSONWriterFromWriter(jsonSchema, &buf, WithNP(1))
		require.NoError(t, err)
		for _, row := range []string{`{"Col":"aGk="}`, `{"Col":"aGVsbG8="}`} {
			require.NoError(t, jw.Write(row))
		}
		require.NoError(t, jw.WriteStop())

		values, err := readBackColumn(buf.Bytes(), 2)
		require.NoError(t, err)
		require.Equal(t, []any{"hi", "hello"}, values)
	})
}

func TestJSONWriterEnforceUTF8(t *testing.T) {
	tag := "name=" + csvJSONColumn + ", type=BYTE_ARRAY, convertedtype=UTF8"
	schemaJSON := fmt.Sprintf(`{"Tag":"name=parquet-go-root","Fields":[{"Tag":%q}]}`, tag)
	for _, enabled := range []bool{false, true} {
		for _, tc := range []struct {
			name, text, want string
			invalid          bool
		}{
			{"unicode", "你好", "你好", false},
			{"invalid byte", "A\xffB", "A�B", true},
			{"unpaired surrogate", `A\ud800B`, "A�B", true},
			{"valid surrogate pair", `\ud83c\udf0d`, "🌍", false},
			{"replacement", "A�B", "A�B", false},
		} {
			t.Run(fmt.Sprintf("%t/%s", enabled, tc.name), func(t *testing.T) {
				var buf bytes.Buffer
				jw, err := NewJSONWriterFromWriter(schemaJSON, &buf, WithNP(1), WithEnforceUTF8(enabled))
				require.NoError(t, err)
				require.NoError(t, jw.Write(`{"`+csvJSONColumn+`":"`+tc.text+`"}`))
				err = jw.WriteStop()
				if enabled && tc.invalid {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				got, err := readBackColumn(buf.Bytes(), 1)
				require.NoError(t, err)
				require.Equal(t, []any{tc.want}, got)
			})
		}
	}
}

func TestJSONWriterSchemaWithoutColumns(t *testing.T) {
	var buf bytes.Buffer
	jw, err := NewJSONWriterFromWriter(`{"Tag": "name=parquet_go_root", "Fields": []}`, &buf, WithNP(1))
	require.NoError(t, err)
	require.NoError(t, jw.Write(`{}`))
	require.NoError(t, jw.Write(`{"ignored": 1}`))
	require.NoError(t, jw.WriteStop())

	pr, err := reader.NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes()), nil, reader.WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStopWithContext(context.Background()) }()
	require.Equal(t, int64(2), pr.GetNumRows())
	rows, err := pr.ReadByNumberWithContext(context.Background(), 3)
	require.NoError(t, err)
	require.Len(t, rows, 2)
}

func TestJSONWriterStructMapKeyRoundTrip(t *testing.T) {
	const schemaJSON = `{"Tag":"name=root","Fields":[
		{"Tag":"name=points, type=MAP","Fields":[{"Tag":"name=key","Fields":[
			{"Tag":"name=a, type=BYTE_ARRAY, convertedtype=UTF8"},{"Tag":"name=b, type=BYTE_ARRAY, convertedtype=UTF8"},{"Tag":"name=id, type=INT64"}]},
			{"Tag":"name=value, type=INT32"}]},
		{"Tag":"name=labels, type=MAP","Fields":[{"Tag":"name=key, type=BYTE_ARRAY, convertedtype=UTF8"},{"Tag":"name=value, type=INT32"}]}]}`
	type point struct {
		A  string `json:"a"`
		B  string `json:"b"`
		Id int64  `json:"id"`
	}
	input := struct {
		Points map[point]int32  `json:"points"`
		Labels map[string]int32 `json:"labels"`
	}{
		Points: map[point]int32{{"one b:two", "three", 9007199254740993}: 1, {"one", "two b:three", 9007199254740993}: 2},
		Labels: map[string]int32{`{"id":1}`: 3},
	}
	var buf bytes.Buffer
	w, err := NewJSONWriterFromWriter(schemaJSON, &buf)
	require.NoError(t, err)
	exported, err := marshal.ConvertToJSONFriendly(input, w.SchemaHandler)
	require.NoError(t, err)
	data, err := json.Marshal(exported)
	require.NoError(t, err)
	require.NoError(t, w.Write(data))
	require.NoError(t, w.WriteStop())

	r, err := reader.NewParquetReaderWithContext(t.Context(), buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes()), nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, r.ReadStopWithContext(t.Context())) }()
	rows, err := r.ReadByNumberWithContext(t.Context(), 1)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	got, err := marshal.ConvertToJSONFriendly(rows[0], r.SchemaHandler)
	require.NoError(t, err)
	require.Equal(t, exported, got)
}

func TestJSONWriterScalarMapKeyRoundTrip(t *testing.T) {
	const schemaTemplate = `{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[{"Tag":"name=key, %s"},{"Tag":"name=value, type=INT32"}]}]}`
	for _, tc := range []struct {
		tag, key string
		invalid  bool
	}{
		{"type=INT32, convertedtype=INT_16", "-32768", false},
		{"type=INT32, convertedtype=INT_32", "-2147483648", false},
		{"type=INT64, convertedtype=INT_64", "-9007199254740993", false},
		{"type=INT32, convertedtype=UINT_32", "4294967295", false},
		{"type=INT64, convertedtype=UINT_64", "18446744073709551615", false},
		{"type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=32, logicaltype.issigned=true", "2147483647", false},
		{"type=INT64, logicaltype=INTEGER, logicaltype.bitwidth=64, logicaltype.issigned=true", "9007199254740993", false},
		{"type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=32, logicaltype.issigned=false", "4294967295", false},
		{"type=INT64, logicaltype=INTEGER, logicaltype.bitwidth=64, logicaltype.issigned=false", "18446744073709551615", false},
		{"type=INT32, convertedtype=INT_16", "32768", true},
		{"type=INT32, convertedtype=UINT_32", "-1", true},
		{"type=INT64, convertedtype=UINT_64", "18446744073709551616", true},
		{"type=FLOAT", "1.25", false},
		{"type=DOUBLE", "-2.5", false},
		{"type=DOUBLE", "Infinity", false},
		{"type=BOOLEAN", "true", false},
		{"type=BOOLEAN", "false", false},
		{"type=BOOLEAN", "maybe", true},
		{"type=INT32, convertedtype=DATE", "2024-01-01", false},
	} {
		t.Run(tc.tag+"/"+tc.key, func(t *testing.T) {
			var buf bytes.Buffer
			w, err := NewJSONWriterFromWriter(fmt.Sprintf(schemaTemplate, tc.tag), &buf)
			require.NoError(t, err)
			row := fmt.Sprintf(`{"entries":{%q:1}}`, tc.key)
			require.NoError(t, w.Write(row))
			err = w.WriteStop()
			if tc.invalid {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			r, err := reader.NewParquetReaderWithContext(t.Context(), buffer.NewBufferReaderFromBytesNoAlloc(buf.Bytes()), nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, r.ReadStopWithContext(t.Context())) }()
			rows, err := r.ReadByNumberWithContext(t.Context(), 1)
			require.NoError(t, err)
			got, err := marshal.ConvertToJSONFriendly(rows[0], r.SchemaHandler)
			require.NoError(t, err)
			data, err := json.Marshal(got)
			require.NoError(t, err)
			require.JSONEq(t, row, string(data))
		})
	}
}

func TestJSONWriterNumericMapKeyGrammar(t *testing.T) {
	const schemaTemplate = `{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[{"Tag":"name=key, type=%s"},{"Tag":"name=value, type=INT32"}]}]}`
	for _, mode := range []types.ValueMode{types.ValueModeInterpreted, types.ValueModeRaw} {
		for _, tc := range []struct {
			column, key string
			valid       bool
		}{
			{"DOUBLE", "inf", false},
			{"DOUBLE", "0x1p4", false},
			{"DOUBLE", "+Infinity", false},
			{"INT64", "+5", false},
			{"INT64", "05", false},
			{"INT64", " 5 ", false},
			{"INT64", "5 ", false},
			{"INT64", "5\t", false},
			{"INT64", "true", false},
			{"INT64", "", false},
			{"INT64", "NaN", false},
			{"FLOAT", "1e", false},
			{"DOUBLE", "NaN", true},
			{"FLOAT", "Infinity", true},
			{"DOUBLE", "-Infinity", true},
			{"DOUBLE", "-0.25e+2", true},
			{"INT64", "9007199254740993", true},
		} {
			t.Run(fmt.Sprintf("%v/%s/%q", mode, tc.column, tc.key), func(t *testing.T) {
				var buf bytes.Buffer
				w, err := NewJSONWriterFromWriter(fmt.Sprintf(schemaTemplate, tc.column), &buf, WithValueMode(mode))
				require.NoError(t, err)
				require.NoError(t, w.Write(fmt.Sprintf(`{"entries":{%q:1}}`, tc.key)))
				err = w.WriteStop()
				if tc.valid {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "invalid numeric MAP key")
				}
			})
		}
	}
}

// BenchmarkJSONWriterMap writes 10000 rows, each with a 50-entry string-keyed MAP, to memory.
// Compare two commits with: go test ./writer -run '^$' -bench JSONWriterMap -count 5
func BenchmarkJSONWriterMap(b *testing.B) {
	const jsonSchema = `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"},{"Tag":"name=entries, type=MAP","Fields":[{"Tag":"name=key, type=BYTE_ARRAY, convertedtype=UTF8"},{"Tag":"name=value, type=INT32"}]}]}`
	entries := make([]string, 50)
	for i := range entries {
		entries[i] = fmt.Sprintf(`"key%d":%d`, i, i)
	}
	row := `{"id":1,"entries":{` + strings.Join(entries, ",") + `}}`
	b.ReportAllocs()
	for b.Loop() {
		var buf bytes.Buffer
		jw, err := NewJSONWriterFromWriter(jsonSchema, &buf, WithNP(1))
		require.NoError(b, err)
		for range 10000 {
			if err := jw.Write(row); err != nil {
				b.Fatal(err)
			}
		}
		require.NoError(b, jw.WriteStop())
	}
}

func TestJSONWriterColumnCompressionLevels(t *testing.T) {
	value := strings.Repeat("parquet", 512)
	row := fmt.Sprintf(`{"stored":%[1]q,"compressed":%[1]q,"inherited":%[1]q}`, value)
	testColumnCompressionLevels(t, func(buf *bytes.Buffer, tags []string, opts ...WriterOption) (compressionTestWriter, error) {
		fields := make([]string, len(tags))
		for i, tag := range tags {
			fields[i] = fmt.Sprintf(`{"Tag":%q}`, tag)
		}
		jsonSchema := `{"Tag":"name=root","Fields":[` + strings.Join(fields, ",") + `]}`
		return NewJSONWriterFromWriterWithContext(t.Context(), jsonSchema, buf, opts...)
	}, row, value)
}
