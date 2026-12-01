package reader

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/source"
)

// RowGroupSortingColumns returns a copy of the sorting-column metadata for a
// row group. ColumnIdx is the zero-based leaf-column ordinal in that row group.
func (pr *ParquetReader) RowGroupSortingColumns(rowGroupIndex int) ([]*parquet.SortingColumn, error) {
	if pr == nil || pr.Footer == nil {
		return nil, fmt.Errorf("reader footer is unavailable")
	}
	if rowGroupIndex < 0 || rowGroupIndex >= len(pr.Footer.RowGroups) {
		return nil, fmt.Errorf("row group index %d out of range [0, %d)", rowGroupIndex, len(pr.Footer.RowGroups))
	}
	rowGroup := pr.Footer.RowGroups[rowGroupIndex]
	if rowGroup == nil {
		return nil, fmt.Errorf("row group %d is nil", rowGroupIndex)
	}
	if rowGroup.SortingColumns == nil {
		return nil, nil
	}
	columns := make([]*parquet.SortingColumn, len(rowGroup.SortingColumns))
	for i, column := range rowGroup.SortingColumns {
		if column == nil {
			continue
		}
		clonedColumn := *column
		columns[i] = &clonedColumn
	}
	return columns, nil
}

// Get the footer size
//
// Deprecated: use GetFooterSizeWithContext.
func (pr *ParquetReader) GetFooterSize() (uint32, error) {
	return pr.GetFooterSizeWithContext(pr.defaultContext())
}

// GetFooterSizeWithContext returns the footer size using ctx.
func (pr *ParquetReader) GetFooterSizeWithContext(ctx context.Context) (uint32, error) {
	if err := pr.setContext(ctx); err != nil {
		return 0, err
	}
	if pr.PFile == nil {
		return 0, fmt.Errorf("PFile is nil")
	}

	buf := make([]byte, 4)
	if _, err := source.SeekWithContext(pr.context(), pr.PFile, -8, io.SeekEnd); err != nil {
		return 0, fmt.Errorf("seek to footer size: %w", err)
	}
	if _, err := source.ReadFullWithContext(pr.context(), pr.PFile, buf); err != nil {
		return 0, fmt.Errorf("read footer size: %w", err)
	}
	return binary.LittleEndian.Uint32(buf), nil
}

func (pr *ParquetReader) getFooterTail() (uint32, string, error) {
	if pr.PFile == nil {
		return 0, "", fmt.Errorf("PFile is nil")
	}

	buf := make([]byte, 8)
	tailOffset, err := source.SeekWithContext(pr.context(), pr.PFile, -8, io.SeekEnd)
	if err != nil {
		return 0, "", fmt.Errorf("seek to footer tail: %w", err)
	}
	if _, err := source.ReadFullWithContext(pr.context(), pr.PFile, buf); err != nil {
		return 0, "", fmt.Errorf("read footer tail: %w", err)
	}
	// Bound the footer before it is allocated; a negative tailOffset means the size is unknown.
	size := binary.LittleEndian.Uint32(buf[:4])
	if tailOffset >= 0 {
		available := tailOffset - int64(len(common.MagicBytes))
		if available <= 0 {
			return 0, "", fmt.Errorf("file too short for a footer: %d bytes", tailOffset+int64(len(buf)))
		}
		if int64(size) > available {
			return 0, "", fmt.Errorf("footer length %d exceeds the %d bytes available in the file", size, available)
		}
	}
	return size, string(buf[4:]), nil
}

// ReadFooter reads and publishes the file footer once.
//
// After a successful read, the reader treats Footer as immutable. Repeated calls
// return without reloading so internal caches remain tied to the same footer.
//
// Deprecated: use ReadFooterWithContext.
func (pr *ParquetReader) ReadFooter() error {
	return pr.ReadFooterWithContext(pr.defaultContext())
}

// ReadFooterWithContext reads and publishes the file footer once using ctx.
func (pr *ParquetReader) ReadFooterWithContext(ctx context.Context) error {
	if err := pr.setContext(ctx); err != nil {
		return err
	}
	pr.footerMu.Lock()
	defer pr.footerMu.Unlock()

	if pr.footerLoaded {
		return nil
	}

	size, magic, err := pr.getFooterTail()
	if err != nil {
		return fmt.Errorf("get footer tail: %w", err)
	}
	switch magic {
	case common.MagicBytesEncrypted:
		if err := pr.readEncryptedFooter(size); err != nil {
			return fmt.Errorf("read encrypted footer: %w", err)
		}
	case common.MagicBytes:
		if err := pr.readPlainFooter(size); err != nil {
			return fmt.Errorf("read plain footer: %w", err)
		}
		if pr.requireEncryption && !pr.Footer.IsSetEncryptionAlgorithm() {
			return errors.New("file is not encrypted but encryption is required")
		}
	default:
		return fmt.Errorf("invalid footer magic %q", magic)
	}
	if err := pr.decryptEncryptedColumnMetadata(); err != nil {
		return fmt.Errorf("decrypt encrypted column metadata: %w", err)
	}
	if err := validateRowCounts(pr.Footer); err != nil {
		return err
	}
	fileSchema, err := newFileSchemaHandler(pr.Footer)
	if err != nil {
		return fmt.Errorf("validate footer schema: %w", err)
	}
	pr.fileSchemaOnce.Do(func() { pr.fileSchema = fileSchema })
	pr.footerLoaded = true
	return nil
}

func validateRowCounts(footer *parquet.FileMetaData) error {
	if footer.NumRows < 0 {
		return fmt.Errorf("file num_rows %d is negative", footer.NumRows)
	}
	for i, rowGroup := range footer.RowGroups {
		if rowGroup != nil && rowGroup.NumRows < 0 {
			return fmt.Errorf("row group %d num_rows %d is negative", i, rowGroup.NumRows)
		}
	}
	return nil
}

func (pr *ParquetReader) readPlainFooter(size uint32) error {
	if _, err := source.SeekWithContext(pr.context(), pr.PFile, -(8 + int64(size)), io.SeekEnd); err != nil {
		return fmt.Errorf("seek to footer: %w", err)
	}
	pr.Footer = parquet.NewFileMetaData()
	pf := thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{})
	thriftReader := thrift.NewStreamTransportR(source.ReaderWithContext{Ctx: pr.context(), Reader: pr.PFile})
	bufferReader := thrift.NewTBufferedTransport(thriftReader, int(size))
	protocol := pf.GetProtocol(bufferReader)
	if err := pr.Footer.Read(pr.context(), protocol); err != nil {
		return fmt.Errorf("read footer: %w", err)
	}

	if pr.Footer.IsSetEncryptionAlgorithm() {
		if _, err := source.SeekWithContext(pr.context(), pr.PFile, -(8 + int64(size)), io.SeekEnd); err != nil {
			return fmt.Errorf("seek to plaintext footer section: %w", err)
		}
		section := make([]byte, size)
		if _, err := source.ReadFullWithContext(pr.context(), pr.PFile, section); err != nil {
			return fmt.Errorf("read plaintext footer section: %w", err)
		}
		if err := pr.verifyPlaintextFooter(section); err != nil {
			return fmt.Errorf("verify plaintext footer: %w", err)
		}
	}
	return nil
}
