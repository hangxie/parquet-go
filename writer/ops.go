package writer

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/parquet"
)

// WriteStop finalizes the parquet file.
//
// Deprecated: use WriteStopWithContext.
func (pw *ParquetWriter) WriteStop() error {
	return pw.WriteStopWithContext(pw.defaultContext())
}

// WriteStopWithContext flushes pending rows and writes the footer. Context
// values are propagated, but cancellation does not interrupt finalization; a
// cancellation error is returned after the file has been made valid. A footer
// schema error can be corrected and retried before finalization begins.
// After a failure during finalization, later calls report that the file is incomplete.
// Rows the final flush drops are reported after the file is finished.
func (pw *ParquetWriter) WriteStopWithContext(ctx context.Context) (retErr error) {
	if pw.stopped {
		return pw.stopErr
	}
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	var rowsErr error
	defer func() {
		retErr = pw.finishWriteStop(ctx, retErr, rowsErr)
	}()
	finalizeCtx := context.WithoutCancel(ctx)
	if err := pw.setContext(finalizeCtx); err != nil {
		return err
	}
	if err := pw.validateFooterSchema(); err != nil {
		return fmt.Errorf("validate footer schema: %w", err)
	}
	pw.stopped = true

	var err error
	if err = pw.FlushWithContext(finalizeCtx, true); err != nil {
		if !isDroppedRows(err) || pw.failErr != nil {
			return fmt.Errorf("flush before stop: %w", err)
		}
		rowsErr = fmt.Errorf("flush before stop: %w", err)
	}
	ts := thrift.NewTSerializer()
	ts.Protocol = thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{}).GetProtocol(ts.Transport)
	pw.RenameSchema()

	if err = pw.writeColumnIndexes(ts); err != nil {
		return fmt.Errorf("write column indexes: %w", err)
	}

	if err = pw.writeOffsetIndexes(ts); err != nil {
		return fmt.Errorf("write offset indexes: %w", err)
	}

	if err = pw.writeBloomFilters(); err != nil {
		return fmt.Errorf("write bloom filters: %w", err)
	}

	pw.setColumnOrders()

	if err = pw.encryptFooterMetadata(); err != nil {
		return err
	}

	footerBuf, err := ts.Write(finalizeCtx, pw.Footer)
	if err != nil {
		return fmt.Errorf("serialize footer: %w", err)
	}
	footerBuf, tailMagic, err := pw.encryptFooter(footerBuf)
	if err != nil {
		return fmt.Errorf("encrypt footer: %w", err)
	}

	if _, err = pw.write(footerBuf); err != nil {
		return fmt.Errorf("write footer: %w", err)
	}
	footerSizeBuf := make([]byte, 4)
	binary.LittleEndian.PutUint32(footerSizeBuf, uint32(len(footerBuf)))

	if _, err = pw.write(footerSizeBuf); err != nil {
		return fmt.Errorf("write footer size: %w", err)
	}
	if _, err = pw.write([]byte(tailMagic)); err != nil {
		return fmt.Errorf("write magic tail: %w", err)
	}

	return nil
}

// encryptFooterMetadata prepares the footer and column metadata of an encrypted file.
func (pw *ParquetWriter) encryptFooterMetadata() error {
	if pw.encryptionState == nil {
		return nil
	}
	if pw.encryptionState.plaintextFooter {
		pw.Footer.EncryptionAlgorithm = pw.encryptionState.parquetAlgorithm()
		pw.Footer.FooterSigningKeyMetadata = append([]byte(nil), pw.encryptionState.footerKeyMetadata...)
	}
	for rowGroupIndex, rowGroup := range pw.Footer.RowGroups {
		rowGroupOrdinal := int16(rowGroupIndex)
		if rowGroup.IsSetOrdinal() {
			rowGroupOrdinal = rowGroup.GetOrdinal()
		}
		for columnOrdinal, column := range rowGroup.Columns {
			if err := pw.encryptColumnMetadata(rowGroupOrdinal, int16(columnOrdinal), column); err != nil {
				return fmt.Errorf("encrypt column metadata row group %d column %d: %w", rowGroupOrdinal, columnOrdinal, err)
			}
		}
	}
	return nil
}

func (pw *ParquetWriter) setColumnOrders() {
	// Set ColumnOrders so readers can correctly interpret min/max statistics.
	// One TYPE_ORDER entry per leaf column, per the Parquet spec.
	numCols := pw.SchemaHandler.GetColumnNum()
	pw.Footer.ColumnOrders = make([]*parquet.ColumnOrder, numCols)
	for i := range numCols {
		pw.Footer.ColumnOrders[i] = &parquet.ColumnOrder{
			TYPE_ORDER: parquet.NewTypeDefinedOrder(),
		}
	}
}

func (pw *ParquetWriter) finishWriteStop(ctx context.Context, err, rowsErr error) error {
	if pw.stopped && err != nil {
		pw.stopErr = fmt.Errorf("previous WriteStop failed; file is incomplete: %w", err)
	}
	return errors.Join(ctx.Err(), err, rowsErr)
}

// Write writes one object to the parquet file.
//
// Deprecated: use WriteWithContext.
func (pw *ParquetWriter) Write(src any) error {
	return pw.WriteWithContext(pw.defaultContext(), src)
}

// WriteWithContext writes one object using ctx. Rows are buffered until a flush, so src is
// copied wherever the caller could still change it, unless WithRowCopy(false) is set.
func (pw *ParquetWriter) WriteWithContext(ctx context.Context, src any) error {
	return pw.bufferRow(ctx, src, true)
}

// bufferRow buffers src, copying it first unless the caller built it for this call alone.
func (pw *ParquetWriter) bufferRow(ctx context.Context, src any, shared bool) error {
	if err := pw.setContext(ctx); err != nil {
		return err
	}
	if pw.stopped {
		return fmt.Errorf("writer stopped")
	}
	if pw.failErr != nil {
		return pw.failErr
	}
	if pw.SchemaHandler == nil {
		return fmt.Errorf("schema handler not initialized")
	}

	// Validate encodings are compatible with data page version (once per writer)
	if !pw.encodingsValidated {
		if err := pw.SchemaHandler.ValidateEncodingsForDataPageVersion(pw.dataPageVersion); err != nil {
			return fmt.Errorf("encoding validation: %w", err)
		}
		pw.encodingsValidated = true
	}

	var err error
	ln := int64(len(pw.objs))

	val := reflect.ValueOf(src)
	if !val.IsValid() || (val.Kind() == reflect.Pointer && val.IsNil()) {
		return fmt.Errorf("cannot write nil row")
	}
	if val.Kind() == reflect.Pointer {
		val = val.Elem()
		src = val.Interface()
	}
	if shared && !pw.skipRowCopy {
		if src, err = pw.copyRow(src); err != nil {
			return fmt.Errorf("copy row: %w", err)
		}
	}

	if pw.checkSizeCritical <= ln {
		pw.objSize = (pw.objSize+pw.rowSize(val))/2 + 1
	}
	pw.objsSize += pw.objSize
	pw.objs = append(pw.objs, src)
	pw.rowsBuffered++

	// Without columns the threshold would be zero and every row would flush
	criSize := pw.np * pw.pageSize * max(pw.SchemaHandler.GetColumnNum(), 1)

	// Pages split only between rows. This batch can add at most one page per row to each column.
	if pw.objsSize >= criSize || len(pw.objs) >= pw.remainingEncryptedDataPages() {
		err = pw.FlushWithContext(ctx, false)
	} else {
		dln := (criSize - pw.objsSize + pw.objSize - 1) / pw.objSize / 2
		pw.checkSizeCritical = dln + ln
	}
	if err != nil {
		return fmt.Errorf("write: %w", err)
	}
	return nil
}

func (pw *ParquetWriter) buildChunkMap() (map[string]*layout.Chunk, error) {
	chunkMap := make(map[string]*layout.Chunk)
	for name, pages := range pw.pagesMapBuf {
		compressionType := pw.compressionType
		if idx, ok := pw.SchemaHandler.MapIndex[name]; ok {
			if info := pw.SchemaHandler.Infos[idx]; info != nil && info.CompressionCodec != nil {
				compressionType = *info.CompressionCodec
			}
		}

		if hasDictionaryDataPage(pages) {
			var err error
			chunkMap[name], err = pw.buildDictionaryChunk(name, pages, compressionType)
			if err != nil {
				return nil, err
			}
		} else {
			var err error
			chunkMap[name], err = layout.PagesToChunk(pages)
			if err != nil {
				return nil, fmt.Errorf("convert pages to chunk for column %s: %w", columnpath.FromInternal(pw.SchemaHandler.InPathToExPath, name), err)
			}
		}
		chunk := chunkMap[name]
		if chunk != nil && len(chunk.Pages) > 0 {
			layout.TruncateBinaryStatistics(chunk.ChunkHeader.MetaData.Statistics, chunk.Pages[len(chunk.Pages)-1].Schema, pw.binaryMinMaxTruncateLength)
		}
	}
	return chunkMap, nil
}

func (pw *ParquetWriter) buildRowGroup(chunkMap map[string]*layout.Chunk) *layout.RowGroup {
	rowGroup := layout.NewRowGroup()
	rowGroup.RowGroupHeader.Columns = make([]*parquet.ColumnChunk, 0)

	for k := range len(pw.SchemaHandler.SchemaElements) {
		se := pw.SchemaHandler.SchemaElements[k]
		if se.GetNumChildren() > 0 {
			continue
		}
		chunk := chunkMap[pw.SchemaHandler.IndexMap[int32(k)]]
		if chunk == nil {
			continue
		}
		rowGroup.Chunks = append(rowGroup.Chunks, chunk)
		rowGroup.RowGroupHeader.TotalByteSize += chunk.ChunkHeader.MetaData.TotalUncompressedSize
		rowGroup.RowGroupHeader.Columns = append(rowGroup.RowGroupHeader.Columns, chunk.ChunkHeader)
	}
	rowGroup.RowGroupHeader.NumRows = pw.numRows
	rowGroup.RowGroupHeader.SortingColumns = cloneSortingColumns(pw.sortingColumns)
	pw.numRows = 0
	return rowGroup
}

// Flush the write buffer to parquet file
//
// Deprecated: use FlushWithContext.
func (pw *ParquetWriter) Flush(flag bool) error {
	return pw.FlushWithContext(pw.defaultContext(), flag)
}

// FlushWithContext flushes buffered rows using ctx. A row that cannot be written is dropped and
// named in the returned error, and the other rows are written. A failed write leaves the file
// incomplete, and later calls report it.
func (pw *ParquetWriter) FlushWithContext(ctx context.Context, flag bool) error {
	if err := pw.setContext(ctx); err != nil {
		return err
	}
	if pw.failErr != nil {
		return pw.failErr
	}
	rowsErr := pw.flushObjs()
	if rowsErr != nil && !isDroppedRows(rowsErr) {
		return fmt.Errorf("flush objects during flush: %w", rowsErr)
	}

	// A schema without columns produces no pages, so its buffered rows alone make a row
	// group, and their estimated size stands in for page bytes against rowGroupSize
	noColumns := pw.SchemaHandler.GetColumnNum() == 0
	if noColumns {
		pw.size += pw.objsSize
		pw.objsSize = 0
	}
	hasRows := len(pw.pagesMapBuf) > 0 || (noColumns && pw.numRows > 0)
	flushGroup := hasRows && (flag || pw.size+pw.objsSize >= pw.rowGroupSize || pw.remainingEncryptedDataPages() <= 0)
	if len(pw.objs) > 0 {
		// The pages or the error now account for these rows. Release them before attempting the row group write.
		clear(pw.objs)
		pw.objs = pw.objs[:0]
		pw.objsSize = 0
	}
	if flushGroup {
		if err := pw.writeRowGroup(); err != nil {
			// Part of the row group may be in the file already, so nothing written later could be read.
			pw.failErr = fmt.Errorf("file is incomplete after a failed flush: %w", err)
			return errors.Join(pw.failErr, rowsErr)
		}
	}
	if rowsErr != nil {
		return fmt.Errorf("flush objects during flush: %w", rowsErr)
	}
	return nil
}

// writeRowGroup writes the buffered pages as one row group.
func (pw *ParquetWriter) writeRowGroup() error {
	if pw.encryptionState != nil {
		if err := pw.validateEncryptionOrdinals(); err != nil {
			return err
		}
	}
	chunkMap, err := pw.buildChunkMap()
	if err != nil {
		return fmt.Errorf("build chunk map: %w", err)
	}
	pw.DictRecs.Clear()

	rowGroup := pw.buildRowGroup(chunkMap)

	rowGroupOrdinal := int16(len(pw.Footer.RowGroups))
	if pw.encryptionState != nil {
		rowGroup.RowGroupHeader.Ordinal = &rowGroupOrdinal
	}
	for k := range len(rowGroup.Chunks) {
		if err := pw.writeChunkPages(rowGroup.Chunks[k], rowGroupOrdinal, int16(k)); err != nil {
			return fmt.Errorf("write chunk pages row group %d column %d: %w", rowGroupOrdinal, k, err)
		}
	}

	pw.Footer.RowGroups = append(pw.Footer.RowGroups, rowGroup.RowGroupHeader)
	pw.Footer.NumRows += rowGroup.RowGroupHeader.NumRows

	if err := pw.serializeBloomFilters(); err != nil {
		return fmt.Errorf("serialize bloom filters: %w", err)
	}

	pw.maxEncryptedPagesBuffered = 0
	pw.size = 0
	pw.pagesMapBuf = make(map[string][]*layout.Page)
	return nil
}
