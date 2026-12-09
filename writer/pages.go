package writer

import (
	"fmt"
	"sync"

	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/internal/compress"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/parquet"
)

func (pw *ParquetWriter) tableCompressionCodec(table *layout.Table) parquet.CompressionCodec {
	if table.Info != nil && table.Info.CompressionCodec != nil {
		return *table.Info.CompressionCodec
	}
	return pw.compressionType
}

func (pw *ParquetWriter) tableToPlainPages(name string, table *layout.Table, compressionType parquet.CompressionCodec, compressor *compress.Compressor) ([]*layout.Page, error) {
	pages, _, err := layout.TableToDataPagesWithOption(table, layout.PageWriteOption{
		Context:         pw.context(),
		PageSize:        int32(pw.pageSize),
		CompressType:    compressionType,
		DataPageVersion: pw.dataPageVersion,
		WriteCRC:        pw.writeCRC,
		Compressor:      compressor,
	})
	if err != nil {
		return nil, fmt.Errorf("build data pages for column [%s]: %w", columnpath.FromInternal(pw.SchemaHandler.InPathToExPath, name), err)
	}
	return pages, nil
}

func (pw *ParquetWriter) convertTableToPages(name string, table *layout.Table) ([]*layout.Page, error) {
	compressionType := pw.tableCompressionCodec(table)
	compressor := pw.compressorForColumn(name)
	if usesDictionaryEncoding(table) {
		return pw.tableToDictPages(name, table, compressionType, compressor)
	}
	return pw.tableToPlainPages(name, table, compressionType, compressor)
}

func (pw *ParquetWriter) mergePageResults(pagesMapList []map[string][]*layout.Page) {
	for _, pagesMap := range pagesMapList {
		for name, pages := range pagesMap {
			if _, ok := pw.pagesMapBuf[name]; !ok {
				pw.pagesMapBuf[name] = pages
			} else {
				pw.pagesMapBuf[name] = append(pw.pagesMapBuf[name], pages...)
			}
			if state := pw.encryptionState; state != nil {
				if _, encrypted := state.columnKeys[name]; encrypted {
					pw.maxEncryptedPagesBuffered = max(pw.maxEncryptedPagesBuffered, len(pw.pagesMapBuf[name]))
				}
			}
			for _, page := range pages {
				pw.size += int64(len(page.RawData))
				if !isDictionaryDataPage(page) {
					page.DataTable = nil // release memory
				}
			}
		}
	}
}

func (pw *ParquetWriter) marshalAndConvertPlain(objs []any, pagesMap map[string][]*layout.Page) (map[string]*layout.Table, error) {
	if len(objs) == 0 {
		return nil, nil
	}
	tableMap, err := pw.marshalFunc(objs, pw.SchemaHandler)
	if err != nil {
		return nil, err
	}
	for name, table := range *tableMap {
		if usesDictionaryEncoding(table) {
			continue
		}
		pages, err := pw.convertTableToPages(name, table)
		if err != nil {
			return nil, err
		}
		pagesMap[name] = pages
	}
	return *tableMap, nil
}

func firstPageConversionError(errs []error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (pw *ParquetWriter) convertDictionaryTables(tableMaps []map[string]*layout.Table, pagesMaps []map[string][]*layout.Page) error {
	for index, tableMap := range tableMaps {
		for name, table := range tableMap {
			if !usesDictionaryEncoding(table) {
				continue
			}
			pages, err := pw.convertTableToPages(name, table)
			if err != nil {
				return err
			}
			pagesMaps[index][name] = pages
		}
	}
	return nil
}

// pageBatch holds rows converted to pages, kept apart from the writer until the whole batch succeeds.
type pageBatch struct {
	pages  []map[string][]*layout.Page
	tables []map[string]*layout.Table
}

// convertRows marshals and encodes objs; on failure the writer is left as it was, dictionaries included.
func (pw *ParquetWriter) convertRows(objs []any) (pageBatch, error) {
	l := int64(len(objs))
	batch := pageBatch{pages: make([]map[string][]*layout.Page, pw.np), tables: make([]map[string]*layout.Table, pw.np)}
	for i := range pw.np {
		batch.pages[i] = make(map[string][]*layout.Page)
	}

	delta := (l + pw.np - 1) / pw.np
	var wg sync.WaitGroup
	errs := make([]error, pw.np)
	for c := range pw.np {
		bgn := min(c*delta, l)
		end := min(bgn+delta, l)
		wg.Add(1)
		go func(b, e int, index int64) {
			defer wg.Done()
			batch.tables[index], errs[index] = pw.marshalAndConvertPlain(objs[b:e], batch.pages[index])
		}(int(bgn), int(end), c)
	}
	wg.Wait()

	if err := firstPageConversionError(errs); err != nil {
		return pageBatch{}, err
	}
	marks := pw.markDictionaries()
	if err := pw.convertDictionaryTables(batch.tables, batch.pages); err != nil {
		pw.rollbackDictionaries(marks)
		return pageBatch{}, err
	}
	return batch, nil
}

// markDictionaries records every column dictionary, so values a failed batch added can be removed.
func (pw *ParquetWriter) markDictionaries() map[any]layout.DictMark {
	marks := map[any]layout.DictMark{}
	pw.DictRecs.Range(func(name, rec any) bool {
		marks[name] = rec.(*layout.DictRecType).Mark()
		return true
	})
	return marks
}

func (pw *ParquetWriter) rollbackDictionaries(marks map[any]layout.DictMark) {
	pw.DictRecs.Range(func(name, rec any) bool {
		if mark, ok := marks[name]; ok {
			rec.(*layout.DictRecType).Rollback(mark)
		} else {
			pw.DictRecs.Delete(name)
		}
		return true
	})
}

// commitBatch adds a converted batch of rows to the row group being built.
func (pw *ParquetWriter) commitBatch(batch pageBatch, rows int) {
	for _, tableMap := range batch.tables {
		for name, table := range tableMap {
			pw.insertBloomValues(name, table)
		}
	}
	pw.mergePageResults(batch.pages)
	pw.numRows += int64(rows)
}

// flushObjs converts the buffered rows to pages; a row that cannot be converted is dropped and named in the error.
func (pw *ParquetWriter) flushObjs() error {
	if len(pw.objs) == 0 {
		return nil
	}
	batch, err := pw.convertRows(pw.objs)
	if err == nil {
		pw.commitBatch(batch, len(pw.objs))
		return nil
	}
	if pw.context().Err() != nil {
		// Nothing says the rows are wrong, so they stay buffered for a later flush.
		return fmt.Errorf("flush objects: %w", err)
	}
	return pw.dropRows(err)
}
