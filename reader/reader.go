package reader

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/compress"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/source"
)

// ParquetReader reads parquet files.
//
// A ParquetReader must not be used by multiple goroutines concurrently.
// Callers must serialize all operations on an instance, including row reads,
// column reads, skips, inspection methods, Reset, ReadStop, and their
// context-aware variants. WithNP controls internal parallelism and does not
// make concurrent method calls safe.
type ParquetReader struct {
	byteSlices    bool
	SchemaHandler *schema.SchemaHandler
	// Footer is loaded once by ReadFooter and then treated as immutable for the
	// reader lifetime. Direct mutation or reassignment by callers is unsupported.
	Footer     *parquet.FileMetaData
	PFile      source.ParquetFileReader
	FileCrypto *parquet.FileCryptoMetaData

	ColumnBuffers map[string]*ColumnBufferType

	// ObjType is the row type used by ReadByNumber and is cleared when SetSchemaHandlerFromJSON installs a schema.
	ObjType reflect.Type
	// ObjPartialType is the type of the latest ReadPartialByNumber prefix; setting it has no effect.
	//
	// Deprecated: it is only set by ReadPartialByNumber, which is deprecated.
	ObjPartialType reflect.Type

	// Reader options.
	np              int64          // parallel number
	caseInsensitive bool           // case-insensitive schema matching
	crcMode         common.CRCMode // CRC validation when reading pages

	// Page size limits; -1 means unlimited.
	maxPageSize          int64
	maxDecompressedSize  int64
	maxDecodedBatchBytes int64
	compressor           *compress.Compressor // nil uses the default decompressed-size limit

	// Encryption options.
	footerKey         []byte
	resolvedFooterKey []byte
	aadPrefix         []byte
	keyRetriever      KeyRetriever
	columnKeys        map[string][]byte
	requireEncryption bool

	// Lazy runtime state.
	columnKeysFullPath bool
	keyCache           sync.Map
	footerMu           sync.Mutex
	footerLoaded       bool
	defaultCtx         context.Context
	ctx                context.Context
	resetRequired      bool
	rowResetRequired   bool  // a failed column operation left the columns at different rows
	noColumnRowsRead   int64 // row cursor for a schema without columns
	columnSchema       columnSchemaMapping
	fileSchemaOnce     sync.Once
	fileSchema         *schema.SchemaHandler // validated footer schema

	// encryptedPageOffsets is populated once from the immutable footer and then
	// treated as read-only. It tracks every per-column offset that belongs to an
	// encrypted column: data, dictionary, index, and bloom-filter pages. The set
	// is keyed on CryptoMetadata, which is the authoritative signal that a
	// column's payloads are encrypted. If the footer carries an encrypted column
	// whose MetaData cannot be recovered (no plaintext and no
	// EncryptedColumnMetadata), the build records encryptedPageOffsetsErr and
	// every lookup surfaces that error.
	encryptedPageOffsetOnce sync.Once
	encryptedPageOffsets    map[int64]struct{}
	encryptedPageOffsetsErr error
}

// NewParquetReader creates a parquet reader. obj is an object with schema tags or a JSON schema string.
//
// Deprecated: use NewParquetReaderWithContext.
func NewParquetReader(pFile source.ParquetFileReader, obj any, opts ...ReaderOption) (*ParquetReader, error) {
	return NewParquetReaderWithContext(context.Background(), pFile, obj, opts...)
}

// NewParquetReaderWithContext creates a parquet reader using ctx for footer,
// schema, and column-buffer initialization.
func NewParquetReaderWithContext(ctx context.Context, pFile source.ParquetFileReader, obj any, opts ...ReaderOption) (*ParquetReader, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	var err error
	res := new(ParquetReader)
	res.PFile = pFile
	res.defaultCtx = ctx
	res.ctx = ctx

	if err = applyReaderDefaults(res, opts); err != nil {
		return nil, fmt.Errorf("apply reader options: %w", err)
	}
	if err = res.ReadFooterWithContext(ctx); err != nil {
		return nil, fmt.Errorf("read footer: %w", err)
	}
	res.ColumnBuffers = make(map[string]*ColumnBufferType)

	if err = res.initSchema(obj); err != nil {
		return res, err
	}
	return res, nil
}

// initSchema builds the reader schema from obj and opens a column buffer for each of its leaves.
func (pr *ParquetReader) initSchema(obj any) error {
	var sh *schema.SchemaHandler
	var objType reflect.Type
	var err error
	if obj != nil {
		if sa, ok := obj.(string); ok {
			err = pr.setSchemaHandlerFromJSON(pr.context(), sa)
			if err != nil {
				return fmt.Errorf("set schema from JSON: %w", err)
			}
			return nil
		} else if sa, ok := obj.([]*parquet.SchemaElement); ok {
			if sh, err = schema.NewSchemaHandlerFromSchemaListWithError(sa); err != nil {
				return fmt.Errorf("build schema handler: %w", err)
			}
		} else {
			if sh, err = schema.NewSchemaHandlerFromStruct(obj); err != nil {
				return fmt.Errorf("build schema handler: %w", err)
			}

			objType = reflect.TypeOf(obj).Elem()
		}
	} else {
		sh = pr.fileSchemaHandler()
	}
	return pr.useSchema(pr.context(), sh, objType)
}

// SetSchemaHandlerFromJSON installs the reader schema using the latest operation's context values, restarts at row zero, and clears ObjType and [ErrResetRequired]. A rejected schema leaves the reader unchanged. If closing the old buffers fails, the new schema stays installed and the method returns the close error.
func (pr *ParquetReader) SetSchemaHandlerFromJSON(jsonSchema string) error {
	return pr.setSchemaHandlerFromJSON(context.WithoutCancel(pr.context()), jsonSchema)
}

func (pr *ParquetReader) setSchemaHandlerFromJSON(ctx context.Context, jsonSchema string) error {
	sh, err := schema.NewSchemaHandlerFromJSON(jsonSchema)
	if err != nil {
		return fmt.Errorf("parse JSON schema: %w", err)
	}
	return pr.useSchema(ctx, sh, nil)
}

// useSchema installs sh and a buffer for each of its leaves only when every buffer opens.
func (pr *ParquetReader) useSchema(ctx context.Context, sh *schema.SchemaHandler, objType reflect.Type) error {
	prevSchema, prevKeys, prevKeysFullPath := pr.SchemaHandler, pr.columnKeys, pr.columnKeysFullPath
	prevCtx := pr.ctx
	pr.ctx = ctx
	pr.SchemaHandler = sh
	buffers, err := pr.openColumnBuffers()
	if err != nil {
		pr.ctx = prevCtx
		pr.SchemaHandler, pr.columnKeys, pr.columnKeysFullPath = prevSchema, prevKeys, prevKeysFullPath
		return err
	}
	replaced := pr.ColumnBuffers
	pr.ColumnBuffers = buffers
	pr.resetRequired, pr.rowResetRequired = false, false
	pr.noColumnRowsRead = 0
	pr.ObjType = objType
	if errs := closeColumnBuffers(context.WithoutCancel(pr.context()), replaced); len(errs) > 0 {
		return fmt.Errorf("schema replaced; close previous column buffers: %w", errors.Join(errs...))
	}
	return nil
}

// openColumnBuffers opens a buffer for each leaf of the current schema, closing them all if one fails.
func (pr *ParquetReader) openColumnBuffers() (map[string]*ColumnBufferType, error) {
	if err := pr.validateColumnKeyPaths(); err != nil {
		return nil, err
	}
	buffers := make(map[string]*ColumnBufferType, len(pr.SchemaHandler.ValueColumns))
	for _, pathStr := range pr.SchemaHandler.ValueColumns {
		cb, err := pr.newColumnBuffer(pathStr)
		if err != nil {
			if errs := closeColumnBuffers(context.WithoutCancel(pr.context()), buffers); len(errs) > 0 {
				err = errors.Join(append([]error{err}, errs...)...)
			}
			return nil, err
		}
		buffers[pathStr] = cb
	}
	return buffers, nil
}

func (pr *ParquetReader) newColumnBuffer(pathStr string) (*ColumnBufferType, error) {
	cb, err := newColumnBuffer(pr.PFile, pr.Footer, pr.SchemaHandler, pr.fileSchemaHandler, &pr.columnSchema, pathStr, pr.pageReadOptions(pr.context(), nil), pr.caseInsensitive)
	if err != nil {
		return nil, err
	}
	cb.Reader = pr
	if err := pr.reconfigureOptionalDecryptorForBuffer(cb); err != nil {
		_ = cb.PFile.Close()
		return nil, fmt.Errorf("configure decryptor for %s: %w", columnDisplayName(pr.SchemaHandler, pathStr), err)
	}
	return cb, nil
}

// fileSchemaHandler returns a schema handler for the footer's own schema, building it once.
func (pr *ParquetReader) fileSchemaHandler() *schema.SchemaHandler {
	if pr.Footer == nil {
		return nil
	}
	pr.fileSchemaOnce.Do(func() {
		// Normal readers validate during footer loading; manually assembled readers
		// retain the nil fallback when their footer schema is malformed.
		pr.fileSchema, _ = newFileSchemaHandler(pr.Footer)
	})
	return pr.fileSchema
}

// newFileSchemaHandler builds a validated handler over a copy of the footer schema.
func newFileSchemaHandler(footer *parquet.FileMetaData) (*schema.SchemaHandler, error) {
	// The copy keeps RenameSchema, which rewrites Footer names in place, from changing it.
	elements := make([]*parquet.SchemaElement, len(footer.GetSchema()))
	for i, element := range footer.GetSchema() {
		if element == nil {
			return nil, fmt.Errorf("malformed schema: element %d is nil", i)
		}
		clone := *element
		elements[i] = &clone
	}
	return schema.NewSchemaHandlerFromSchemaListWithError(elements)
}

// pageReadOptions returns the page options built from the reader's configuration.
func (pr *ParquetReader) pageReadOptions(ctx context.Context, decryptor *layout.PageDecryptor) *layout.PageReadOptions {
	return &layout.PageReadOptions{
		Context:              ctx,
		CRCMode:              pr.crcMode,
		Compressor:           pr.compressor,
		MaxPageSize:          pr.maxPageSize,
		MaxDecodedBatchBytes: pr.maxDecodedBatchBytes,
		Decryptor:            decryptor,
	}
}

// resolvedMaxPageSize returns the effective page size limit, with no limit as math.MaxInt64.
func (pr *ParquetReader) resolvedMaxPageSize() int64 {
	return layout.ResolveSizeLimit(pr.maxPageSize, layout.DefaultMaxPageSize)
}
