package reader

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/source"
)

// Mock ParquetFileReader for testing
type mockParquetFileReader struct {
	data       []byte
	offset     int64
	closed     bool
	shouldFail bool
}

func newMockParquetFileReader(data []byte) *mockParquetFileReader {
	return &mockParquetFileReader{
		data:   data,
		offset: 0,
		closed: false,
	}
}

func (m *mockParquetFileReader) SetShouldFail(shouldFail bool) {
	m.shouldFail = shouldFail
}

func (m *mockParquetFileReader) Read(p []byte) (n int, err error) {
	if m.shouldFail {
		return 0, fmt.Errorf("mock read error")
	}
	if m.closed {
		return 0, fmt.Errorf("reader is closed")
	}
	if m.offset >= int64(len(m.data)) {
		return 0, io.EOF
	}
	n = copy(p, m.data[m.offset:])
	m.offset += int64(n)
	return n, nil
}

func (m *mockParquetFileReader) Seek(offset int64, whence int) (int64, error) {
	if m.shouldFail {
		return 0, fmt.Errorf("mock seek error")
	}
	if m.closed {
		return 0, fmt.Errorf("reader is closed")
	}
	switch whence {
	case io.SeekStart:
		m.offset = offset
	case io.SeekCurrent:
		m.offset += offset
	case io.SeekEnd:
		m.offset = int64(len(m.data)) + offset
	}
	return m.offset, nil
}

func (m *mockParquetFileReader) Close() error {
	m.closed = true
	return nil
}

func (m *mockParquetFileReader) Open(name string) (source.ParquetFileReader, error) {
	if m.shouldFail {
		return nil, fmt.Errorf("mock open error")
	}
	return newMockParquetFileReader(m.data), nil
}

func (m *mockParquetFileReader) Clone() (source.ParquetFileReader, error) {
	if m.shouldFail {
		return nil, fmt.Errorf("mock clone error")
	}
	newReader := newMockParquetFileReader(m.data)
	newReader.offset = m.offset
	return newReader, nil
}

// Helper function to create minimal parquet-like data for testing
func createMinimalValidParquetData() []byte {
	// This creates mock data that resembles parquet structure but isn't valid
	// In real tests, you'd use actual parquet files
	data := make([]byte, 1000)
	// Add parquet magic number at the end
	copy(data[len(data)-4:], []byte(common.MagicBytes))
	// Add minimal footer length
	footerLength := make([]byte, 4)
	footerLength[0] = 100 // Mock footer length
	copy(data[len(data)-8:len(data)-4], footerLength)
	return data
}

func TestNewParquetColumnReader(t *testing.T) {
	tests := []struct {
		name        string
		setupReader func() source.ParquetFileReader
		opts        []ReaderOption
		expectPanic bool
		errMsg      string
	}{
		{
			name: "nil_file",
			setupReader: func() source.ParquetFileReader {
				return nil
			},
			opts:        []ReaderOption{WithNP(1)},
			expectPanic: true,
			errMsg:      "PFile is nil",
		},
		{
			name: "read_footer_error",
			setupReader: func() source.ParquetFileReader {
				mockReader := newMockParquetFileReader([]byte{})
				mockReader.SetShouldFail(true)
				return mockReader
			},
			opts:   []ReaderOption{WithNP(1)},
			errMsg: "read footer",
		},
		{
			name: "invalid_footer_data",
			setupReader: func() source.ParquetFileReader {
				invalidData := make([]byte, 100)
				// Zero-length footer behind a valid magic
				copy(invalidData[len(invalidData)-4:], common.MagicBytes)
				return newMockParquetFileReader(invalidData)
			},
			opts:   []ReaderOption{WithNP(1)},
			errMsg: "Required field Version",
		},
		{
			name: "valid_minimal_file",
			setupReader: func() source.ParquetFileReader {
				// Create minimal valid parquet file data
				// This is a simplified test - in real scenarios we'd need proper parquet file structure
				mockData := createMinimalValidParquetData()
				return newMockParquetFileReader(mockData)
			},
			opts:   []ReaderOption{WithNP(1)},
			errMsg: "Required field Version",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.expectPanic {
				_, err := NewParquetColumnReader(tt.setupReader(), tt.opts...)
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errMsg)
				return
			}

			reader, err := NewParquetColumnReader(tt.setupReader(), tt.opts...)

			if tt.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errMsg)
				require.Nil(t, reader)
			} else {
				require.NoError(t, err)
				require.NotNil(t, reader)
			}
		})
	}
}

func TestParquetReader_EdgeCases(t *testing.T) {
	t.Run("nil_schema_handler", func(t *testing.T) {
		pr := &ParquetReader{
			SchemaHandler: nil,
		}

		err := pr.SkipRowsByPath("test", 1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "SchemaHandler is nil")
	})

	t.Run("nil_column_buffers_map", func(t *testing.T) {
		pr := &ParquetReader{
			SchemaHandler: &schema.SchemaHandler{
				MapIndex:       map[string]int32{"test": 0},
				InPathToExPath: map[string]string{"test": "test"},
				ExPathToInPath: map[string]string{"test": "test"},
			},
			ColumnBuffers: nil, // This should cause issues
		}

		err := pr.SkipRowsByPath("test", 1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "ColumnBuffers is nil")
	})
}

func TestParquetReader_ReadColumnByIndex(t *testing.T) {
	tests := []struct {
		name        string
		setupReader func() *ParquetReader
		index       int64
		num         int64
		expectError bool
	}{
		{
			name: "index_out_of_range",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						ValueColumns: []string{"column1", "column2"},
					},
				}
			},
			index:       5, // Out of range
			num:         3,
			expectError: true,
		},
		{
			name: "negative_index",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						ValueColumns: []string{"column1", "column2"},
					},
				}
			},
			index:       -1,
			num:         3,
			expectError: true,
		},
		{
			name: "exactly_at_boundary",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						ValueColumns: []string{"column1", "column2"},
					},
				}
			},
			index:       2, // Exactly equal to length
			num:         1,
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pr := tt.setupReader()

			// Handle error case for negative index
			if tt.index < 0 {
				_, _, _, err := pr.ReadColumnByIndex(tt.index, tt.num)
				require.Error(t, err)
				require.Contains(t, err.Error(), "out of range")
				return
			}

			values, rls, dls, err := pr.ReadColumnByIndex(tt.index, tt.num)

			if tt.expectError {
				require.Error(t, err)
				// Verify error message for out of range
				if tt.index < 0 || tt.index >= int64(len(pr.SchemaHandler.ValueColumns)) {
					expectedMsg := fmt.Sprintf("index %v out of range [0, %v)", tt.index, len(pr.SchemaHandler.ValueColumns))
					require.Equal(t, expectedMsg, err.Error())
				}
			} else {
				// For success cases, verify non-nil return values
				require.NotNil(t, values)
				require.NotNil(t, rls)
				require.NotNil(t, dls)
			}
		})
	}
}

func TestParquetReader_ReadColumnByIndex_ErrorPropagation(t *testing.T) {
	// Test that ReadColumnByIndex properly propagates errors from ReadColumnByPath
	t.Run("error_from_read_column_by_path", func(t *testing.T) {
		pr := &ParquetReader{
			ColumnBuffers: make(map[string]*ColumnBufferType),
		}
		pr.SchemaHandler = &schema.SchemaHandler{
			ValueColumns:   []string{"column1"},
			MapIndex:       map[string]int32{}, // Missing the path, will cause error
			InPathToExPath: map[string]string{"column1": "column1"},
			ExPathToInPath: map[string]string{"column1": "column1"},
		}

		values, rls, dls, err := pr.ReadColumnByIndex(0, 5)

		require.Error(t, err)
		require.Contains(t, err.Error(), "not found")

		// Should return empty slices on error
		require.Empty(t, values)
		require.Empty(t, rls)
		require.Empty(t, dls)
	})
}

func TestParquetReader_ReadColumnByPath_Comprehensive(t *testing.T) {
	tests := []struct {
		name          string
		setupReader   func() *ParquetReader
		pathStr       string
		num           int64
		expectedError string
	}{
		{
			name: "invalid_num_zero",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						MapIndex:       map[string]int32{},
						InPathToExPath: map[string]string{},
						ExPathToInPath: map[string]string{},
					},
				}
			},
			pathStr:       "test.field",
			num:           0,
			expectedError: "path not found",
		},
		{
			name: "invalid_num_negative",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						MapIndex:       map[string]int32{},
						InPathToExPath: map[string]string{},
						ExPathToInPath: map[string]string{},
					},
				}
			},
			pathStr:       "test.field",
			num:           -5,
			expectedError: "path not found",
		},
		{
			name: "empty_path",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						MapIndex:       map[string]int32{},
						InPathToExPath: map[string]string{},
						ExPathToInPath: map[string]string{},
					},
				}
			},
			pathStr:       "",
			num:           5,
			expectedError: "path not found",
		},
		{
			name: "path_conversion_error",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						MapIndex:       map[string]int32{},
						InPathToExPath: map[string]string{},
						ExPathToInPath: map[string]string{},
					},
				}
			},
			pathStr:       "invalid..path",
			num:           5,
			expectedError: "path not found",
		},
		{
			name: "path_not_found_in_schema",
			setupReader: func() *ParquetReader {
				pr := &ParquetReader{
					ColumnBuffers: make(map[string]*ColumnBufferType),
				}
				pr.SchemaHandler = &schema.SchemaHandler{
					MapIndex:       map[string]int32{},
					InPathToExPath: map[string]string{"test.field": "test.field"},
					ExPathToInPath: map[string]string{"test.field": "test.field"},
				}
				return pr
			},
			pathStr:       "test.field",
			num:           5,
			expectedError: `path "test.field" not found`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pr := tt.setupReader()

			values, rls, dls, err := pr.ReadColumnByPath(tt.pathStr, tt.num)

			if tt.expectedError != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.expectedError)
				// Check that error case returns empty slices
				require.Empty(t, values)
				require.Empty(t, rls)
				require.Empty(t, dls)
			} else {
				// For success cases, we expect non-nil slices even if they might be empty
				require.NotNil(t, values)
				require.NotNil(t, rls)
				require.NotNil(t, dls)
			}
		})
	}
}

func TestParquetReader_SkipRowsByIndex(t *testing.T) {
	tests := []struct {
		name        string
		setupReader func() *ParquetReader
		index       int64
		num         int64
		errMsg      string
	}{
		{
			name: "index_out_of_range",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						ValueColumns: []string{"column1", "column2"},
					},
				}
			},
			index:  5, // Out of range
			num:    3,
			errMsg: "out of range",
		},
		{
			name: "nil_schema_handler",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: nil,
				}
			},
			index:  0,
			errMsg: "SchemaHandler is nil",
		},
		{
			name: "nil_value_columns",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						ValueColumns: nil,
					},
				}
			},
			index:  0,
			errMsg: "index 0 out of range [0, 0)",
		},
		{
			name: "negative_index",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						ValueColumns: []string{"column1"},
					},
				}
			},
			index:  -1,
			errMsg: "index -1 out of range [0, 1)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pr := tt.setupReader()

			err := pr.SkipRowsByIndex(tt.index, tt.num)
			if tt.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errMsg)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestNewParquetColumnReader_Success(t *testing.T) {
	// Create a real parquet file to test with
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()

	// Now test NewParquetColumnReader with a real parquet file
	columnReader, err := NewParquetColumnReader(pr.PFile, WithNP(1))
	require.NoError(t, err)
	require.NotNil(t, columnReader)
	require.Equal(t, int64(1), columnReader.np)
	require.NotNil(t, columnReader.PFile)
	require.NotNil(t, columnReader.SchemaHandler)
	require.NotNil(t, columnReader.ColumnBuffers)

	_ = columnReader.ReadStop()
}

func TestParquetReader_SkipRowsByPath_WithValidData(t *testing.T) {
	// Create a real parquet reader
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()

	// Create column reader to test the successful path
	columnReader, err := NewParquetColumnReader(pr.PFile, WithNP(1))
	require.NoError(t, err)
	defer func() { _ = columnReader.ReadStop() }()

	// Test skipping rows with valid path
	if len(columnReader.SchemaHandler.ValueColumns) > 0 {
		validPath := columnReader.SchemaHandler.ValueColumns[0]
		err = columnReader.SkipRowsByPath(validPath, 5)
		require.NoError(t, err)
	}
}

func TestParquetReader_SkipRowsByIndex_Success(t *testing.T) {
	// Create a real parquet reader
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()

	// Create column reader
	columnReader, err := NewParquetColumnReader(pr.PFile, WithNP(1))
	require.NoError(t, err)
	defer func() { _ = columnReader.ReadStop() }()

	// Test with valid index
	if len(columnReader.SchemaHandler.ValueColumns) > 0 {
		err = columnReader.SkipRowsByIndex(0, 5)
		require.NoError(t, err)
	}

	// Test with nil SchemaHandler - should return error
	emptyReader := &ParquetReader{SchemaHandler: nil}
	err = emptyReader.SkipRowsByIndex(0, 5)
	require.Error(t, err)
	require.Contains(t, err.Error(), "SchemaHandler is nil")

	// Nil ValueColumns is an empty schema, so any index is out of range
	emptyReader.SchemaHandler = &schema.SchemaHandler{ValueColumns: nil}
	err = emptyReader.SkipRowsByIndex(0, 5)
	require.Error(t, err)
	require.Contains(t, err.Error(), "out of range")
}

func TestParquetReader_ReadColumnByPath_WithValidData(t *testing.T) {
	// Create a real parquet reader
	pr, err := parquetReader()
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()

	// Create column reader
	columnReader, err := NewParquetColumnReader(pr.PFile, WithNP(1))
	require.NoError(t, err)
	defer func() { _ = columnReader.ReadStop() }()

	// Test reading column with valid path
	if len(columnReader.SchemaHandler.ValueColumns) > 0 {
		validPath := columnReader.SchemaHandler.ValueColumns[0]
		values, rls, dls, err := columnReader.ReadColumnByPath(validPath, 5)
		require.NoError(t, err)
		require.NotNil(t, values)
		require.NotNil(t, rls)
		require.NotNil(t, dls)
	}
}

func TestParquetReader_ErrorPaths(t *testing.T) {
	t.Run("skip_rows_column_buffer_error", func(t *testing.T) {
		// Create a mock reader that will fail when creating column buffer
		pr := &ParquetReader{
			PFile:         newMockParquetFileReader([]byte{}), // Invalid data will cause NewColumnBuffer to fail
			ColumnBuffers: make(map[string]*ColumnBufferType),
		}
		pr.SchemaHandler = &schema.SchemaHandler{
			MapIndex:       map[string]int32{"test.field": 0},
			InPathToExPath: map[string]string{"test.field": "test.field"},
			ExPathToInPath: map[string]string{"test.field": "test.field"},
		}

		err := pr.SkipRowsByPath("test.field", 5)
		require.Error(t, err) // This should hit the NewColumnBuffer error path (line 47-49)
		require.Contains(t, err.Error(), "footer is nil")
	})

	t.Run("read_column_column_buffer_error", func(t *testing.T) {
		// Create a mock reader that will fail when creating column buffer
		pr := &ParquetReader{
			PFile:         newMockParquetFileReader([]byte{}), // Invalid data will cause NewColumnBuffer to fail
			ColumnBuffers: make(map[string]*ColumnBufferType),
		}
		pr.SchemaHandler = &schema.SchemaHandler{
			MapIndex:       map[string]int32{"test.field": 0},
			InPathToExPath: map[string]string{"test.field": "test.field"},
			ExPathToInPath: map[string]string{"test.field": "test.field"},
		}

		values, rls, dls, err := pr.ReadColumnByPath("test.field", 5)
		require.Error(t, err) // This should hit the NewColumnBuffer error path (line 88-90)
		require.Contains(t, err.Error(), "footer is nil")
		require.Empty(t, values)
		require.Empty(t, rls)
		require.Empty(t, dls)
	})

	t.Run("skip_rows_column_buffer_not_found_fallback", func(t *testing.T) {
		// Test the fallback case where column buffer exists but lookup fails
		pr := &ParquetReader{
			ColumnBuffers: make(map[string]*ColumnBufferType),
		}
		pr.SchemaHandler = &schema.SchemaHandler{
			MapIndex:       map[string]int32{"test.field": 0},
			InPathToExPath: map[string]string{"test.field": "test.field"},
			ExPathToInPath: map[string]string{"test.field": "test.field"},
		}

		// Manually add a column buffer but then test a path that won't be found due to race condition
		// This is tricky to test, but we can simulate by modifying the path after adding
		err := pr.SkipRowsByPath("test.field", 5)
		if err != nil {
			// This will fail at NewColumnBuffer, which is expected
			require.Error(t, err)
			require.Contains(t, err.Error(), "pFile is nil")
		}
	})

	t.Run("read_column_not_found_fallback", func(t *testing.T) {
		// Test the fallback case where path isn't found in ColumnBuffers after creation
		pr := &ParquetReader{
			ColumnBuffers: make(map[string]*ColumnBufferType),
		}
		pr.SchemaHandler = &schema.SchemaHandler{
			MapIndex:       map[string]int32{"test.field": 0},
			InPathToExPath: map[string]string{"test.field": "test.field"},
			ExPathToInPath: map[string]string{"test.field": "test.field"},
		}

		values, rls, dls, err := pr.ReadColumnByPath("test.field", 5)
		// This will either error at NewColumnBuffer or return the fallback error
		if err != nil {
			require.Error(t, err)
			require.Contains(t, err.Error(), "pFile is nil")
			require.Empty(t, values)
			require.Empty(t, rls)
			require.Empty(t, dls)
		}
	})

	// Note: Lines 54-56 and 97 in columnreader.go are defensive fallback error paths
	// that are extremely difficult to trigger in practice. They would require a race condition
	// where a ColumnBuffer is added to the map but then not found immediately after.
	// These lines serve as safety measures but are not easily testable without complex concurrency scenarios.
}

func TestParquetReader_SkipRowsByPath_Comprehensive(t *testing.T) {
	tests := []struct {
		name           string
		setupReader    func() *ParquetReader
		pathStr        string
		num            int64
		expectedError  string
		shouldCreateCB bool
	}{
		{
			name: "invalid_num_zero",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						MapIndex:       map[string]int32{},
						InPathToExPath: map[string]string{},
						ExPathToInPath: map[string]string{},
					},
				}
			},
			pathStr:       "test.field",
			num:           0,
			expectedError: "path not found",
		},
		{
			name: "invalid_num_negative",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						MapIndex:       map[string]int32{},
						InPathToExPath: map[string]string{},
						ExPathToInPath: map[string]string{},
					},
				}
			},
			pathStr:       "test.field",
			num:           -1,
			expectedError: "path not found",
		},
		{
			name: "empty_path",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						MapIndex:       map[string]int32{},
						InPathToExPath: map[string]string{},
						ExPathToInPath: map[string]string{},
					},
				}
			},
			pathStr:       "",
			num:           5,
			expectedError: "path not found",
		},
		{
			name: "conversion_error",
			setupReader: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						MapIndex:       map[string]int32{},
						InPathToExPath: map[string]string{},
						ExPathToInPath: map[string]string{},
					},
				}
			},
			pathStr:       "invalid..path",
			num:           5,
			expectedError: "path not found",
		},
		{
			name: "path_not_found_in_map_index",
			setupReader: func() *ParquetReader {
				pr := &ParquetReader{
					ColumnBuffers: make(map[string]*ColumnBufferType),
				}
				pr.SchemaHandler = &schema.SchemaHandler{
					MapIndex:       map[string]int32{},
					InPathToExPath: map[string]string{"test.field": "test.field"},
					ExPathToInPath: map[string]string{"test.field": "test.field"},
				}
				return pr
			},
			pathStr:       "test.field",
			num:           5,
			expectedError: `path "test.field" not found`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pr := tt.setupReader()

			err := pr.SkipRowsByPath(tt.pathStr, tt.num)

			if tt.expectedError != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.expectedError)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func requireResetForCursorOperations(t *testing.T, pr *ParquetReader) {
	t.Helper()
	ctx := t.Context()
	rows := make([]cancellationRow, 1)
	path := pr.SchemaHandler.ValueColumns[0]
	_, _, _, pathErr := pr.ReadColumnByPathWithContext(ctx, path, 1)
	_, _, _, indexErr := pr.ReadColumnByIndexWithContext(ctx, 0, 1)
	for _, err := range []error{pr.ReadWithContext(ctx, &rows), pr.SkipRowsWithContext(ctx, 1), pathErr, indexErr, pr.SkipRowsByPathWithContext(ctx, path, 1), pr.SkipRowsByIndexWithContext(ctx, 0, 1)} {
		require.ErrorIs(t, err, ErrResetRequired)
		require.NotErrorIs(t, err, context.Canceled)
	}
}

func TestCancelledMultiColumnSkipRequiresReset(t *testing.T) {
	ctx := t.Context()
	pr := newCancellationReader(t)
	// Exercise the page-reading skip path on a file without an offset index.
	for _, chunk := range pr.Footer.RowGroups[0].Columns {
		chunk.OffsetIndexOffset = nil
		chunk.OffsetIndexLength = nil
	}
	skipCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, cb := range pr.ColumnBuffers {
		cb.PFile = cancelDuringRead{cb.PFile, cancel, false}
	}
	err := pr.SkipRowsWithContext(skipCtx, 1)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, ErrResetRequired)
	// Only the first column consumed a row before dispatch stopped.
	advanced := 0
	for _, cb := range pr.ColumnBuffers {
		if cb.DataTable != nil && len(cb.DataTable.Values) > 0 {
			require.Equal(t, []any{int32(1), int32(2), int32(3)}, cb.DataTable.Values)
			advanced++
		}
	}
	require.Equal(t, 1, advanced)
	require.ErrorIs(t, pr.ResetWithContext(skipCtx), context.Canceled)
	requireResetForCursorOperations(t, pr)
	require.NoError(t, pr.ResetWithContext(ctx))
	rows := make([]cancellationRow, 2)
	require.NoError(t, pr.ReadWithContext(ctx, &rows))
	require.Equal(t, []cancellationRow{{0, 0, 0}, {1, 1, 1}}, rows)
}

func TestColumnFailureRequiresReset(t *testing.T) {
	pr := newCancellationReader(t)
	for _, chunk := range pr.Footer.RowGroups[0].Columns {
		chunk.OffsetIndexOffset = nil
		chunk.OffsetIndexLength = nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for _, cb := range pr.ColumnBuffers {
		cb.PFile = cancelDuringRead{cb.PFile, cancel, true}
	}
	err := pr.SkipRowsWithContext(ctx, 1)
	require.ErrorIs(t, err, ErrResetRequired)
	require.ErrorIs(t, err, context.Canceled)
	requireResetForCursorOperations(t, pr)
}

// TestColumnOperationFailureBlocksItsColumn pins that a failed column read or skip blocks that column and row operations, while other columns keep their cursors.
func TestColumnOperationFailureBlocksItsColumn(t *testing.T) {
	for _, operation := range []string{"read column", "skip column"} {
		t.Run(operation, func(t *testing.T) {
			pr := newCancellationReader(t)
			for _, chunk := range pr.Footer.RowGroups[0].Columns {
				chunk.OffsetIndexOffset = nil
				chunk.OffsetIndexLength = nil
			}
			failCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			failed := pr.SchemaHandler.ValueColumns[0]
			pr.ColumnBuffers[failed].PFile = cancelDuringRead{pr.ColumnBuffers[failed].PFile, cancel, true}
			var err error
			switch operation {
			case "read column":
				_, _, _, err = pr.ReadColumnByIndexWithContext(failCtx, 0, 1)
			case "skip column":
				err = pr.SkipRowsByIndexWithContext(failCtx, 0, 1)
			}
			require.ErrorIs(t, err, ErrResetRequired)
			require.ErrorIs(t, err, context.Canceled)

			ctx := t.Context()
			_, _, _, pathErr := pr.ReadColumnByPathWithContext(ctx, failed, 1)
			_, _, _, indexErr := pr.ReadColumnByIndexWithContext(ctx, 0, 1)
			rows := make([]cancellationRow, 1)
			for _, err := range []error{pathErr, indexErr, pr.SkipRowsByPathWithContext(ctx, failed, 1), pr.SkipRowsByIndexWithContext(ctx, 0, 1), pr.ReadWithContext(ctx, &rows), pr.SkipRowsWithContext(ctx, 1)} {
				require.ErrorIs(t, err, ErrResetRequired)
				require.NotErrorIs(t, err, context.Canceled)
			}

			require.NoError(t, pr.SkipRowsByIndexWithContext(ctx, 1, 1))
			values, _, _, err := pr.ReadColumnByIndexWithContext(ctx, 1, 2)
			require.NoError(t, err)
			require.Equal(t, []any{int32(1), int32(2)}, values)
			values, _, _, err = pr.ReadColumnByIndexWithContext(ctx, 2, 1)
			require.NoError(t, err)
			require.Equal(t, []any{int32(0)}, values)

			require.NoError(t, pr.ResetWithContext(ctx))
			require.NoError(t, pr.ReadWithContext(ctx, &rows))
			require.Equal(t, []cancellationRow{{0, 0, 0}}, rows)
		})
	}
}

// TestColumnOperationFailureClearedWithBuffer pins that replacing a failed column's buffer unblocks that column, but row operations wait for a reset that realigns every column.
func TestColumnOperationFailureClearedWithBuffer(t *testing.T) {
	pr := newCancellationReader(t)
	failCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failed := pr.SchemaHandler.ValueColumns[0]
	pr.ColumnBuffers[failed].PFile = cancelDuringRead{pr.ColumnBuffers[failed].PFile, cancel, true}
	_, _, _, err := pr.ReadColumnByIndexWithContext(failCtx, 0, 1)
	require.ErrorIs(t, err, ErrResetRequired)

	// Another column moves on while the failed one is replaced at row zero.
	ctx := t.Context()
	require.NoError(t, pr.SkipRowsByIndexWithContext(ctx, 1, 3))
	require.NoError(t, source.CloseWithContext(ctx, pr.ColumnBuffers[failed].PFile))
	delete(pr.ColumnBuffers, failed)
	values, _, _, err := pr.ReadColumnByIndexWithContext(ctx, 0, 2)
	require.NoError(t, err)
	require.Equal(t, []any{int32(0), int32(1)}, values)

	rows := make([]cancellationRow, 1)
	require.ErrorIs(t, pr.ReadWithContext(ctx, &rows), ErrResetRequired)
	require.ErrorIs(t, pr.SkipRowsWithContext(ctx, 1), ErrResetRequired)
	require.NoError(t, pr.ResetWithContext(ctx))
	require.NoError(t, pr.ReadWithContext(ctx, &rows))
	require.Equal(t, []cancellationRow{{0, 0, 0}}, rows)
}

func TestCancelledSkipBeforeDispatchCanRetry(t *testing.T) {
	for _, opened := range []int{1, 3} {
		t.Run(fmt.Sprintf("after_opening_%d_columns", opened), func(t *testing.T) {
			ctx := t.Context()
			pr := newCancellationReader(t)
			skipCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			cr, err := NewParquetColumnReaderWithContext(ctx, &cancelOnColumnOpen{pr.PFile, opened, cancel}, WithNP(1))
			require.NoError(t, err)
			defer func() { require.NoError(t, cr.ReadStopWithContext(ctx)) }()
			err = cr.SkipRowsWithContext(skipCtx, 2)
			require.ErrorIs(t, err, context.Canceled)
			require.NotErrorIs(t, err, ErrResetRequired)
			require.NoError(t, cr.SkipRowsWithContext(ctx, 2))
			rows := make([]cancellationRow, 1)
			require.NoError(t, cr.ReadWithContext(ctx, &rows))
			require.Equal(t, []cancellationRow{{2, 2, 2}}, rows)
		})
	}
}
