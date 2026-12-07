package writer

import (
	"fmt"
	"sync"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/bloomfilter"
	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/internal/encryption"
	"github.com/hangxie/parquet-go/v3/internal/layout"
)

func (pw *ParquetWriter) writeBloomFilters() error {
	if len(pw.bloomFilterData) == 0 {
		return nil
	}
	idx := 0
	for _, rowGroup := range pw.Footer.RowGroups {
		for _, columnChunk := range rowGroup.Columns {
			data := pw.bloomFilterData[idx]
			idx++
			if data == nil {
				continue
			}
			if _, err := pw.write(data); err != nil {
				return fmt.Errorf("write bloom filter: %w", err)
			}
			pos := pw.offset
			columnChunk.MetaData.BloomFilterOffset = &pos
			totalLen := int32(len(data))
			columnChunk.MetaData.BloomFilterLength = &totalLen
			pw.offset += int64(totalLen)
		}
	}
	return nil
}

func (pw *ParquetWriter) insertBloomValues(name string, table *layout.Table, bloomMu *sync.Mutex) {
	bf, ok := pw.bloomFilters[name]
	if !ok || table.Schema.Type == nil {
		return
	}
	bloomMu.Lock()
	defer bloomMu.Unlock()
	for _, val := range table.Values {
		if val == nil {
			continue
		}
		if h, hashErr := bloomfilter.HashValue(val, *table.Schema.Type); hashErr == nil {
			bf.Insert(h)
		}
	}
}

func (pw *ParquetWriter) serializeBloomFilters() error {
	if len(pw.bloomFilters) == 0 {
		return nil
	}
	ts := thrift.NewTSerializer()
	ts.Protocol = thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{}).GetProtocol(ts.Transport)
	rowGroup := pw.Footer.RowGroups[len(pw.Footer.RowGroups)-1]
	rowGroupOrdinal := int16(len(pw.Footer.RowGroups) - 1)
	if rowGroup.IsSetOrdinal() {
		rowGroupOrdinal = rowGroup.GetOrdinal()
	}
	// Iterate rg.Columns so that columnOrdinal matches the reader's rg.Columns
	// index. Walking SchemaElements would count dropped leaves and diverge from
	// the reader when buildRowGroup skips a column (e.g. empty dict chunk).
	for columnOrdinal, cc := range rowGroup.Columns {
		path := common.PathToStr(cc.MetaData.GetPathInSchema())
		bf, ok := pw.bloomFilters[path]
		if !ok {
			pw.bloomFilterData = append(pw.bloomFilterData, nil)
			continue
		}
		headerBuf, err := ts.Write(pw.context(), bf.Header())
		if err != nil {
			return fmt.Errorf("serialize bloom filter header for column %s: %w", columnpath.FromInternal(pw.SchemaHandler.InPathToExPath, path), err)
		}
		classification := pw.classifyColumn(cc.MetaData.GetPathInSchema())
		if classification.Kind == columnEncryptionPlaintext {
			// Plaintext columns get plain bloom filter modules: serialized
			// header followed by the raw bitset, no AAD-wrapped encryption.
			pw.bloomFilterData = append(pw.bloomFilterData, append(headerBuf, bf.Bitset()...))
			continue
		}
		headerModule, err := pw.encryptThriftModule(classification.Key, encryption.ModuleBloomFilterHeader, rowGroupOrdinal, int16(columnOrdinal), headerBuf)
		if err != nil {
			return fmt.Errorf("encrypt bloom filter header for column %s: %w", columnpath.FromInternal(pw.SchemaHandler.InPathToExPath, path), err)
		}
		bitsetModule, err := pw.encryptThriftModule(classification.Key, encryption.ModuleBloomFilterBitset, rowGroupOrdinal, int16(columnOrdinal), bf.Bitset())
		if err != nil {
			return fmt.Errorf("encrypt bloom filter bitset for column %s: %w", columnpath.FromInternal(pw.SchemaHandler.InPathToExPath, path), err)
		}
		pw.bloomFilterData = append(pw.bloomFilterData, append(headerModule, bitsetModule...))
	}
	return pw.initBloomFilters()
}

// initBloomFilters creates bloom filters for columns that have bloomfilter=true in their tags.
// It returns an error if any column specifies an explicit bloomfiltersize outside the valid
// range [bloomfilter.MinBytes, bloomfilter.MaxBytes].
func (pw *ParquetWriter) initBloomFilters() error {
	if pw.SchemaHandler == nil {
		return nil
	}
	pw.bloomFilters = make(map[string]*bloomfilter.Filter)
	for i, info := range pw.SchemaHandler.Infos {
		if info == nil {
			continue
		}
		enabled, size := info.BloomFilterConfig()
		if !enabled {
			continue
		}
		path := pw.SchemaHandler.IndexMap[int32(i)]
		numBytes := int(size)
		if numBytes <= 0 {
			numBytes = bloomfilter.DefaultNumBytes
		} else if numBytes < bloomfilter.MinBytes || numBytes > bloomfilter.MaxBytes {
			return fmt.Errorf("column %s: bloomfiltersize %d is out of valid range [%d, %d]",
				columnpath.FromInternal(pw.SchemaHandler.InPathToExPath, path), numBytes, bloomfilter.MinBytes, bloomfilter.MaxBytes)
		}
		pw.bloomFilters[path] = bloomfilter.New(numBytes)
	}
	return nil
}
