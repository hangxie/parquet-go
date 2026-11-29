package reader

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/source"
)

type ColumnBufferType struct {
	PFile        source.ParquetFileReader
	ThriftReader *thrift.TBufferedTransport

	Footer        *parquet.FileMetaData
	SchemaHandler *schema.SchemaHandler

	PathStr       string
	RowGroupIndex int64
	ColumnOrdinal int16
	ChunkHeader   *parquet.ColumnChunk

	ChunkReadValues int64

	DictPage               *layout.Page
	pendingPage            *layout.Page
	discardRowContinuation bool

	DataTable        *layout.Table
	DataTableNumRows int64

	PageReadOptions layout.PageReadOptions
	Reader          *ParquetReader

	caseInsensitive   bool
	chunkReadMetaData *parquet.ColumnMetaData
	fileSchema        func() *schema.SchemaHandler // footer schema lookup

	// dataTableNumRowsNormalized records that the increment converting DataTableNumRows
	// from "one less than actual" to the real count has already been applied at
	// completion, so it is never applied twice — neither by repeated NextRowGroup calls
	// past the end (which would report phantom rows) nor across the shared skip-then-read
	// use of a column buffer.
	dataTableNumRowsNormalized bool
	// indexedPagesRemaining counts data pages left to read on a cursor positioned by
	// the offset index; zero means no such cursor is active. Reaching zero marks the
	// column chunk as fully consumed even though earlier pages were skipped unread.
	indexedPagesRemaining    int
	indexedDictionaryPending bool
}

// NewColumnBuffer opens the column at pathStr, built with common.PathToStr, and checks it against the file schema when the file has row groups.
func NewColumnBuffer(pFile source.ParquetFileReader, footer *parquet.FileMetaData, schemaHandler *schema.SchemaHandler, pathStr string, opts *layout.PageReadOptions) (*ColumnBufferType, error) {
	fileSchema := sync.OnceValue(func() *schema.SchemaHandler {
		// A missing file schema leaves column lookup to the supplied handler.
		sh, _ := newFileSchemaHandler(footer)
		return sh
	})
	return newColumnBuffer(pFile, footer, schemaHandler, fileSchema, nil, pathStr, opts, false)
}

func newColumnBuffer(pFile source.ParquetFileReader, footer *parquet.FileMetaData, schemaHandler *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, mapping *columnSchemaMapping, pathStr string, opts *layout.PageReadOptions, caseInsensitive bool) (*ColumnBufferType, error) {
	if pFile == nil {
		return nil, fmt.Errorf("pFile is nil")
	}
	if footer == nil {
		return nil, fmt.Errorf("footer is nil")
	}
	if schemaHandler == nil {
		return nil, fmt.Errorf("schema handler is nil")
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	// If the path exists in the schema handler map, validate its type to catch
	// corrupt or unsupported schemas early. Otherwise, skip validation because
	// some callers rely on locating columns by footer path only.
	if schemaHandler.MapIndex != nil {
		if _, exists := schemaHandler.MapIndex[pathStr]; exists {
			if _, err := schemaHandler.GetType(pathStr); err != nil {
				return nil, fmt.Errorf("get type for %s: %w", columnDisplayName(schemaHandler, pathStr), err)
			}
		}
	}
	var opt layout.PageReadOptions
	if opts != nil {
		opt = *opts
	}
	res := &ColumnBufferType{
		Footer:           footer,
		SchemaHandler:    schemaHandler,
		PathStr:          pathStr,
		DataTableNumRows: -1,
		PageReadOptions:  opt,
		caseInsensitive:  caseInsensitive,
		fileSchema:       fileSchema,
	}

	ordinal := res.nextColumnIndex()
	var schemaErr error
	if mapping == nil {
		schemaErr = res.validateStandaloneColumn(ordinal)
	} else {
		schemaErr = mapping.validate(schemaHandler, fileSchema, pathStr, caseInsensitive)
	}
	if schemaErr != nil {
		return nil, schemaErr
	}
	ctx := context.Background()
	if opts != nil && opts.Context != nil {
		ctx = opts.Context
	}
	newPFile, err := source.CloneWithContext(ctx, pFile)
	if err != nil {
		return nil, fmt.Errorf("column %s: clone file reader: %w", columnDisplayName(schemaHandler, pathStr), err)
	}
	res.PFile = newPFile
	if err := res.advanceRowGroup(ordinal); err != nil && err != io.EOF {
		// res is discarded, so close its file handle to avoid leaking the clone
		// (or an external reader NextRowGroup opened before failing).
		if res.PFile != nil {
			_ = res.PFile.Close()
		}
		return nil, fmt.Errorf("column %s: advance to first row group: %w", columnDisplayName(schemaHandler, pathStr), err)
	}
	return res, nil
}

func (cbt *ColumnBufferType) NextRowGroup() error {
	return cbt.advanceRowGroup(cbt.nextColumnIndex())
}

// nextColumnIndex finds the chunk that the next row group will decode.
func (cbt *ColumnBufferType) nextColumnIndex() int {
	if cbt.Footer == nil || cbt.RowGroupIndex >= int64(len(cbt.Footer.RowGroups)) {
		return -1
	}
	for i, chunk := range cbt.Footer.RowGroups[cbt.RowGroupIndex].GetColumns() {
		if chunk == nil || chunk.MetaData == nil {
			continue
		}
		if columnPathToInPath(cbt.SchemaHandler, cbt.fileSchema, chunk.MetaData.GetPathInSchema(), cbt.caseInsensitive) == cbt.PathStr {
			return i
		}
	}
	return -1
}

func (cbt *ColumnBufferType) advanceRowGroup(i int) error {
	if cbt.Footer == nil {
		return io.EOF
	}

	rowGroups := cbt.Footer.GetRowGroups()
	ln := int64(len(rowGroups))
	if cbt.RowGroupIndex >= ln {
		// Normalize DataTableNumRows (kept one smaller than the real row count while
		// reading) to the real count. Apply the increment only once and only while rows
		// are actually buffered, but record that terminal exhaustion has been observed
		// unconditionally — otherwise a drained buffer (DataTableNumRows < 0) would leave
		// the flag unset, letting a later read increment a count ReadRows has since reset
		// to 0 and report a phantom row (which can panic callers slicing values by it).
		if ln > 0 {
			if !cbt.dataTableNumRowsNormalized && cbt.DataTableNumRows >= 0 {
				cbt.DataTableNumRows++
			}
			cbt.dataTableNumRowsNormalized = true
		}
		return io.EOF
	}

	cbt.RowGroupIndex++
	cbt.chunkReadMetaData = nil

	columnChunks := rowGroups[cbt.RowGroupIndex-1].GetColumns()
	if i < 0 {
		return fmt.Errorf("[NextRowGroup] Column not found: %v", columnDisplayName(cbt.SchemaHandler, cbt.PathStr))
	}

	cbt.ChunkHeader = columnChunks[i]
	cbt.chunkReadMetaData = columnMetaDataForRead(cbt.SchemaHandler, cbt.fileSchema, cbt.ChunkHeader.MetaData, cbt.caseInsensitive)
	cbt.ColumnOrdinal = int16(i)
	if cbt.Reader != nil {
		if err := cbt.Reader.configureOptionalPageDecryptor(cbt, rowGroups[cbt.RowGroupIndex-1], int16(i)); err != nil {
			return fmt.Errorf("configure page decryptor: %w", err)
		}
	}
	if columnChunks[i].FilePath != nil {
		// Open into a local variable and assign only on success; a failed Open
		// returns a nil interface, which would otherwise clobber cbt.PFile and
		// panic when ReadStop later calls Close on it. The previous handle is
		// released only after the new one is opened.
		pFile, err := source.OpenWithContext(cbt.context(), cbt.PFile, *columnChunks[i].FilePath)
		if err != nil {
			return fmt.Errorf("open file %s: %w", *columnChunks[i].FilePath, err)
		}
		_ = source.CloseWithContext(cbt.context(), cbt.PFile)
		cbt.PFile = pFile
	}

	// offset := columnChunks[i].FileOffset
	offset := columnChunks[i].MetaData.DataPageOffset
	if columnChunks[i].MetaData.DictionaryPageOffset != nil {
		offset = *columnChunks[i].MetaData.DictionaryPageOffset
	}

	if cbt.ThriftReader != nil {
		_ = cbt.ThriftReader.Close()
	}

	if _, err := source.SeekWithContext(cbt.context(), cbt.PFile, offset, io.SeekStart); err != nil {
		return fmt.Errorf("seek to thrift reader offset %d: %w", offset, err)
	}
	chunkSize := cbt.readMetaData().GetTotalCompressedSize()
	if chunkSize < 0 {
		return fmt.Errorf("column chunk compressed size is negative: %d", chunkSize)
	}
	thriftTransport := thrift.NewStreamTransportR(&columnBufferReader{buffer: cbt, remaining: chunkSize})
	thriftReader := thrift.NewTBufferedTransport(thriftTransport, 4096)
	cbt.ThriftReader = thriftReader
	cbt.ChunkReadValues = 0
	cbt.DictPage = nil
	cbt.pendingPage = nil
	cbt.discardRowContinuation = false
	cbt.indexedPagesRemaining = 0
	cbt.indexedDictionaryPending = false
	return nil
}

func (cbt *ColumnBufferType) context() context.Context {
	if cbt.PageReadOptions.Context == nil {
		return context.Background()
	}
	return cbt.PageReadOptions.Context
}

func (cbt *ColumnBufferType) readMetaData() *parquet.ColumnMetaData {
	if cbt.chunkReadMetaData != nil {
		return cbt.chunkReadMetaData
	}
	if cbt.ChunkHeader == nil {
		return nil
	}
	return columnMetaDataForRead(cbt.SchemaHandler, cbt.fileSchema, cbt.ChunkHeader.MetaData, cbt.caseInsensitive)
}

func columnDisplayName(sh *schema.SchemaHandler, path string) string {
	if sh != nil {
		if external, ok := sh.InPathToExPath[path]; ok {
			return strings.Join(common.StrToPath(external)[1:], ".")
		}
	}
	return strings.ReplaceAll(path, common.ParGoPathDelimiter, ".")
}
