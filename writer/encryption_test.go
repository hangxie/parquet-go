package writer

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/encoding"
	internalEncryption "github.com/hangxie/parquet-go/v3/internal/encryption"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/reader"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/source/buffer"
	"github.com/hangxie/parquet-go/v3/source/writerfile"
)

const (
	testFooterKeyID = "footer-key"
	testNameKeyID   = "name-key"
)

type encryptedWriterRecord struct {
	ID   int32  `parquet:"name=id, type=INT32"`
	Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY, bloomfilter=true"`
}

func TestEncryptedWriterRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		writerOptions []WriterOption
		readerOptions []reader.ReaderOption
		wantTailMagic string
	}{
		{
			name: "encrypted footer aes gcm",
			writerOptions: []WriterOption{
				WithFooterKey([]byte("0123456789abcdef")),
				WithAADPrefix([]byte("writer-test")),
				WithAADFileUnique([]byte("file-unique1")),
			},
			readerOptions: []reader.ReaderOption{
				reader.WithFooterKey([]byte("0123456789abcdef")),
			},
			wantTailMagic: common.MagicBytesEncrypted,
		},
		{
			name: "plaintext footer aes gcm ctr with column key",
			writerOptions: []WriterOption{
				WithEncryptionAlgorithm(EncryptionAESGCMCTRV1),
				WithFooterKey([]byte("0123456789abcdef")),
				WithAADPrefix([]byte("writer-test")),
				WithAADFileUnique([]byte("file-unique2")),
				WithPlaintextFooter(true),
				WithColumnEncrypted("name", ColumnKey([]byte("abcdef0123456789"), []byte(testNameKeyID))),
			},
			readerOptions: []reader.ReaderOption{
				reader.WithFooterKey([]byte("0123456789abcdef")),
				reader.WithColumnKey("name", []byte("abcdef0123456789")),
			},
			wantTailMagic: common.MagicBytes,
		},
		{
			name: "WithEncryption direct config",
			writerOptions: []WriterOption{
				WithEncryption(EncryptionConfig{
					FooterKey:     []byte("0123456789abcdef"),
					AADPrefix:     []byte("writer-test"),
					AADFileUnique: []byte("file-unique6"),
				}),
			},
			readerOptions: []reader.ReaderOption{
				reader.WithFooterKey([]byte("0123456789abcdef")),
			},
			wantTailMagic: common.MagicBytesEncrypted,
		},
		{
			name: "supply aad prefix not stored in file",
			writerOptions: []WriterOption{
				WithFooterKey([]byte("0123456789abcdef"), []byte(testFooterKeyID)),
				WithAADPrefix([]byte("writer-test")),
				WithAADFileUnique([]byte("file-unique7")),
				WithSupplyAADPrefix(true),
			},
			readerOptions: []reader.ReaderOption{
				reader.WithFooterKey([]byte("0123456789abcdef")),
				reader.WithAADPrefix([]byte("writer-test")),
			},
			wantTailMagic: common.MagicBytesEncrypted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer
			pw, err := NewParquetWriter(
				writerfile.NewWriterFile(&buf),
				new(encryptedWriterRecord),
				append([]WriterOption{
					WithNP(1),
					WithRowGroupSize(128),
					WithPageSize(32),
					WithCompressionCodec(parquet.CompressionCodec_UNCOMPRESSED),
				}, tt.writerOptions...)...,
			)
			require.NoError(t, err)
			require.NoError(t, pw.Write(encryptedWriterRecord{ID: 1, Name: "alpha"}))
			require.NoError(t, pw.FlushWithContext(t.Context(), true))
			require.NoError(t, pw.Write(encryptedWriterRecord{ID: 2, Name: "beta"}))
			require.NoError(t, pw.WriteStop())

			data := buf.Bytes()
			require.Equal(t, tt.wantTailMagic, string(data[len(data)-4:]))

			pr, err := reader.NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(data), new(encryptedWriterRecord), tt.readerOptions...)
			require.NoError(t, err)
			defer func() {
				require.NoError(t, pr.ReadStopWithContext(context.Background()))
			}()

			require.Len(t, pr.Footer.RowGroups, 2)
			for i, group := range pr.Footer.RowGroups {
				require.True(t, group.IsSetOrdinal())
				require.Equal(t, int16(i), group.GetOrdinal())
			}
			rows := make([]encryptedWriterRecord, 2)
			require.NoError(t, pr.ReadWithContext(context.Background(), &rows))
			require.Equal(t, []encryptedWriterRecord{{ID: 1, Name: "alpha"}, {ID: 2, Name: "beta"}}, rows)

			columnIndex, err := pr.ReadColumnIndexWithContext(context.Background(), 0, 1)
			require.NoError(t, err)
			require.NotNil(t, columnIndex)

			found, err := pr.BloomFilterCheckWithContext(context.Background(), "name", 0, "alpha")
			require.NoError(t, err)
			require.True(t, found)
		})
	}
}

func TestEncryptedWriterAuthFailure(t *testing.T) {
	t.Parallel()

	writeRows := func(t *testing.T, opts ...WriterOption) []byte {
		t.Helper()
		var buf bytes.Buffer
		pw, err := NewParquetWriter(
			writerfile.NewWriterFile(&buf),
			new(encryptedWriterRecord),
			append([]WriterOption{
				WithNP(1),
				WithRowGroupSize(128),
				WithPageSize(32),
				WithCompressionCodec(parquet.CompressionCodec_UNCOMPRESSED),
			}, opts...)...,
		)
		require.NoError(t, err)
		require.NoError(t, pw.Write(encryptedWriterRecord{ID: 1, Name: "alpha"}))
		require.NoError(t, pw.WriteStop())
		return buf.Bytes()
	}

	tryRead := func(data []byte, opts ...reader.ReaderOption) error {
		pr, err := reader.NewParquetReaderWithContext(
			context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(data),
			new(encryptedWriterRecord),
			opts...,
		)
		if err != nil {
			return err
		}
		defer pr.ReadStopWithContext(context.Background()) //nolint:errcheck
		rows := make([]encryptedWriterRecord, 1)
		return pr.ReadWithContext(context.Background(), &rows)
	}

	t.Run("wrong footer key", func(t *testing.T) {
		t.Parallel()
		data := writeRows(
			t,
			WithFooterKey([]byte("0123456789abcdef")),
			WithAADPrefix([]byte("auth-test")),
			WithAADFileUnique([]byte("authtest-001")),
		)
		err := tryRead(data, reader.WithFooterKey([]byte("abcdef0123456789")))
		require.Error(t, err)
	})

	t.Run("wrong column key", func(t *testing.T) {
		t.Parallel()
		data := writeRows(
			t,
			WithFooterKey([]byte("0123456789abcdef")),
			WithColumnEncrypted("name", ColumnKey([]byte("abcdef0123456789"), []byte(testNameKeyID))),
			WithAADPrefix([]byte("auth-test")),
			WithAADFileUnique([]byte("authtest-002")),
		)
		err := tryRead(
			data,
			reader.WithFooterKey([]byte("0123456789abcdef")),
			reader.WithColumnKey("name", []byte("1234567890abcdef")),
		)
		require.Error(t, err)
	})

	t.Run("wrong AAD prefix", func(t *testing.T) {
		t.Parallel()
		data := writeRows(
			t,
			WithFooterKey([]byte("0123456789abcdef")),
			WithAADPrefix([]byte("real-prefix")),
			WithAADFileUnique([]byte("authtest-003")),
			WithSupplyAADPrefix(true),
		)
		err := tryRead(
			data,
			reader.WithFooterKey([]byte("0123456789abcdef")),
			reader.WithAADPrefix([]byte("wrong-prefix")),
		)
		require.Error(t, err)
	})
}

func TestEncryptedWriterColumnKeyProtectsBloomAndIndex(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	var buf bytes.Buffer
	pw, err := NewParquetWriter(
		writerfile.NewWriterFile(&buf),
		new(encryptedWriterRecord),
		WithNP(1),
		WithRowGroupSize(128),
		WithPageSize(32),
		WithCompressionCodec(parquet.CompressionCodec_UNCOMPRESSED),
		WithFooterKey(footerKey),
		WithColumnEncrypted("name", ColumnKey(nameKey, []byte(testNameKeyID))),
		WithAADPrefix([]byte("bloom-index-test")),
		WithAADFileUnique([]byte("bi-test-001")),
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(encryptedWriterRecord{ID: 1, Name: "alpha"}))
	require.NoError(t, pw.Write(encryptedWriterRecord{ID: 2, Name: "beta"}))
	require.NoError(t, pw.WriteStop())

	data := buf.Bytes()

	// With correct keys: column index works for every column, bloom filter
	// works for the name column (encrypted with its own key).
	pr, err := reader.NewParquetReaderWithContext(
		context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(data),
		new(encryptedWriterRecord),
		reader.WithFooterKey(footerKey),
		reader.WithColumnKey("name", nameKey),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStopWithContext(context.Background())) }()

	for rg, rowGroup := range pr.Footer.RowGroups {
		for col := range rowGroup.GetColumns() {
			idx, idxErr := pr.ReadColumnIndexWithContext(context.Background(), rg, col)
			require.NoError(t, idxErr)
			require.NotNil(t, idx)
		}
	}

	found, err := pr.BloomFilterCheckWithContext(context.Background(), "name", 0, "alpha")
	require.NoError(t, err)
	require.True(t, found)

	notFound, err := pr.BloomFilterCheckWithContext(context.Background(), "name", 0, "nosuchvalue")
	require.NoError(t, err)
	require.False(t, notFound)

	// Without the name column key: the reader can open the file because
	// the encrypted footer contains plaintext column metadata, but reading
	// encrypted name-column modules still requires the name key.
	prMissingNameKey, err := reader.NewParquetReaderWithContext(
		context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(data),
		new(encryptedWriterRecord),
		reader.WithFooterKey(footerKey),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, prMissingNameKey.ReadStopWithContext(context.Background())) }()

	_, err = prMissingNameKey.ReadColumnIndexWithContext(context.Background(), 0, 1)
	require.ErrorContains(t, err, "decryption key required for column "+common.ParGoRootExName+".name")

	_, err = prMissingNameKey.BloomFilterCheckWithContext(context.Background(), "name", 0, "alpha")
	require.ErrorContains(t, err, "decryption key required for column "+common.ParGoRootExName+".name")
}

func TestEncryptedFooterColumnMetadataLayout(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	tests := []struct {
		name              string
		opts              []WriterOption
		wantFooterKeyCol  string // name of column expected to use footer key
		wantColumnKeyCols []string
	}{
		{
			name: "all columns use footer key",
			opts: []WriterOption{
				WithFooterKey(footerKey),
				WithColumnEncrypted("id", ColumnFooterKey()),
				WithColumnEncrypted("name", ColumnFooterKey()),
				WithAADFileUnique([]byte("layout-001")),
			},
			wantFooterKeyCol:  "id", // both columns
			wantColumnKeyCols: nil,
		},
		{
			name: "mixed footer-key and column-key columns",
			opts: []WriterOption{
				WithFooterKey(footerKey),
				WithColumnEncrypted("id", ColumnFooterKey()),
				WithColumnEncrypted("name", ColumnKey(nameKey)),
				WithAADFileUnique([]byte("layout-002")),
			},
			wantFooterKeyCol:  "id",
			wantColumnKeyCols: []string{"name"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer
			pw, err := NewParquetWriter(
				writerfile.NewWriterFile(&buf),
				new(encryptedWriterRecord),
				append([]WriterOption{
					WithNP(1),
					WithRowGroupSize(128),
					WithPageSize(32),
					WithCompressionCodec(parquet.CompressionCodec_UNCOMPRESSED),
				}, tt.opts...)...,
			)
			require.NoError(t, err)
			require.NoError(t, pw.Write(encryptedWriterRecord{ID: 1, Name: "alpha"}))
			require.NoError(t, pw.WriteStop())

			columnKeyCols := make(map[string]bool, len(tt.wantColumnKeyCols))
			for _, c := range tt.wantColumnKeyCols {
				columnKeyCols[c] = true
			}

			for rgIdx, rg := range pw.Footer.RowGroups {
				for colIdx, col := range rg.Columns {
					require.NotNil(t, col.CryptoMetadata, "row group %d column %d missing crypto metadata", rgIdx, colIdx)
					if col.CryptoMetadata.IsSetENCRYPTION_WITH_FOOTER_KEY() {
						// Spec: footer-key columns keep ColumnMetaData in
						// the original location; encrypted_column_metadata
						// must not be set.
						require.NotNil(t, col.MetaData, "footer-key column %d MetaData was cleared", colIdx)
						require.Nil(t, col.EncryptedColumnMetadata, "footer-key column %d should not use encrypted_column_metadata", colIdx)
						continue
					}
					path := col.CryptoMetadata.GetENCRYPTION_WITH_COLUMN_KEY().GetPathInSchema()
					require.True(t, columnKeyCols[path[len(path)-1]], "column %s should not use column-specific key", path)
					// Column-key columns in encrypted footer: MetaData stays
					// populated (it's inside the encrypted footer so there is
					// no security concern), and encrypted_column_metadata is
					// also set so column-key-only readers can access it.
					require.NotNil(t, col.MetaData, "column-key column %d MetaData must be kept in encrypted footer", colIdx)
					require.NotEmpty(t, col.EncryptedColumnMetadata, "column-key column %d missing encrypted_column_metadata", colIdx)
				}
			}
		})
	}
}

func TestPlaintextFooterColumnMetadataLayout(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	nameKey := []byte("abcdef0123456789")

	var buf bytes.Buffer
	pw, err := NewParquetWriter(
		writerfile.NewWriterFile(&buf),
		new(encryptedWriterRecord),
		WithNP(1),
		WithRowGroupSize(128),
		WithPageSize(32),
		WithCompressionCodec(parquet.CompressionCodec_UNCOMPRESSED),
		WithFooterKey(footerKey),
		WithColumnEncrypted("id", ColumnFooterKey()),
		WithColumnEncrypted("name", ColumnKey(nameKey)),
		WithPlaintextFooter(true),
		WithAADFileUnique([]byte("pf-layout-001")),
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(encryptedWriterRecord{ID: 1, Name: "alpha"}))
	require.NoError(t, pw.Write(encryptedWriterRecord{ID: 2, Name: "beta"}))
	require.NoError(t, pw.WriteStop())

	for rgIdx, rg := range pw.Footer.RowGroups {
		for colIdx, col := range rg.Columns {
			// Plaintext footer mode keeps ColumnMetaData in its original
			// location so legacy readers can still parse offsets and sizes.
			require.NotNil(t, col.MetaData, "row group %d column %d MetaData was cleared in plaintext footer mode", rgIdx, colIdx)
			// Encrypted columns must strip all sensitive statistics from the
			// plaintext metadata.
			require.Nil(t, col.MetaData.Statistics, "row group %d column %d plaintext Statistics should be stripped", rgIdx, colIdx)
			require.Nil(t, col.MetaData.SizeStatistics, "row group %d column %d plaintext SizeStatistics should be stripped", rgIdx, colIdx)
			require.Nil(t, col.MetaData.GeospatialStatistics, "row group %d column %d plaintext GeospatialStatistics should be stripped", rgIdx, colIdx)
			// The full metadata (with stats) is available via
			// encrypted_column_metadata for authenticated readers.
			require.NotEmpty(t, col.EncryptedColumnMetadata, "row group %d column %d missing encrypted_column_metadata", rgIdx, colIdx)
		}
	}
}

func TestEncryptedWriterPlaintextFooterSignatureVerification(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")

	var buf bytes.Buffer
	pw, err := NewParquetWriter(
		writerfile.NewWriterFile(&buf),
		new(encryptedWriterRecord),
		WithNP(1),
		WithRowGroupSize(128),
		WithPageSize(32),
		WithCompressionCodec(parquet.CompressionCodec_UNCOMPRESSED),
		WithFooterKey(footerKey),
		WithPlaintextFooter(true),
		WithAADPrefix([]byte("plaintext-footer-test")),
		WithAADFileUnique([]byte("pft-001")),
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(encryptedWriterRecord{ID: 1, Name: "alpha"}))
	require.NoError(t, pw.WriteStop())

	data := buf.Bytes()

	// Correct key: footer signature verifies and rows are readable.
	pr, err := reader.NewParquetReaderWithContext(
		context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(data),
		new(encryptedWriterRecord),
		reader.WithFooterKey(footerKey),
	)
	require.NoError(t, err)
	rows := make([]encryptedWriterRecord, 1)
	require.NoError(t, pr.ReadWithContext(context.Background(), &rows))
	require.Equal(t, int32(1), rows[0].ID)
	require.NoError(t, pr.ReadStopWithContext(context.Background()))

	// Wrong key: footer signature verification must fail.
	_, err = reader.NewParquetReaderWithContext(
		context.Background(), buffer.NewBufferReaderFromBytesNoAlloc(data),
		new(encryptedWriterRecord),
		reader.WithFooterKey([]byte("abcdef0123456789")),
	)
	require.Error(t, err)
}

func TestKeyForEncryptedColumnErrors(t *testing.T) {
	t.Parallel()

	pw, _, err := createTestParquetWriter(
		new(encryptedWriterRecord),
		WithFooterKey([]byte("0123456789abcdef")),
		WithAADFileUnique([]byte("kfec-test-001")),
	)
	require.NoError(t, err)

	t.Run("unsupported crypto metadata", func(t *testing.T) {
		t.Parallel()
		column := parquet.NewColumnChunk()
		column.CryptoMetadata = &parquet.ColumnCryptoMetaData{}
		_, err := pw.keyForEncryptedColumn(column)
		require.ErrorContains(t, err, "unsupported column crypto metadata")
	})

	t.Run("missing column key", func(t *testing.T) {
		t.Parallel()
		column := parquet.NewColumnChunk()
		column.CryptoMetadata = &parquet.ColumnCryptoMetaData{
			ENCRYPTION_WITH_COLUMN_KEY: &parquet.EncryptionWithColumnKey{
				PathInSchema: []string{"nonexistent_column"},
			},
		}
		_, err := pw.keyForEncryptedColumn(column)
		require.ErrorContains(t, err, "missing encryption key for column")
	})
}

func TestEncryptPageUpdatesCompressedPageSize(t *testing.T) {
	t.Parallel()

	// AES-GCM body module: 4 (prefix) + 12 (nonce) + bodyLen + 16 (tag) = bodyLen + 32
	// AES-CTR body module: 4 (prefix) + 12 (nonce) + bodyLen = bodyLen + 16
	tests := []struct {
		name           string
		algorithm      EncryptionAlgorithm
		bodyLen        int
		encryptedExtra int
	}{
		{"GCM adds nonce+tag+prefix", EncryptionAESGCMV1, 10, 32},
		{"CTR adds nonce+prefix", EncryptionAESGCMCTRV1, 20, 16},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pw, _, err := createTestParquetWriter(
				new(encryptedWriterRecord),
				WithEncryptionAlgorithm(tt.algorithm),
				WithFooterKey([]byte("0123456789abcdef")),
				WithAADFileUnique([]byte("pgsize-test-001")),
			)
			require.NoError(t, err)

			header := parquet.NewPageHeader()
			header.Type = parquet.PageType_DATA_PAGE
			header.DataPageHeader = parquet.NewDataPageHeader()
			header.UncompressedPageSize = int32(tt.bodyLen)
			header.CompressedPageSize = int32(tt.bodyLen)

			headerBuf, err := serializeCompact(context.Background(), header)
			require.NoError(t, err)

			rawData := make([]byte, len(headerBuf)+tt.bodyLen)
			copy(rawData, headerBuf)
			page := &layout.Page{Header: header, RawData: rawData}

			require.NoError(t, pw.encryptPage(page, pw.encryptionState.footerKey, 0, 0, 0))

			require.Equal(t, int32(tt.bodyLen+tt.encryptedExtra), page.Header.CompressedPageSize,
				"CompressedPageSize must reflect encrypted body module size so readers advance correctly")
		})
	}
}

func TestEncryptPageErrors(t *testing.T) {
	t.Parallel()

	pw, _, err := createTestParquetWriter(
		new(encryptedWriterRecord),
		WithFooterKey([]byte("0123456789abcdef")),
		WithAADFileUnique([]byte("ep-test-001")),
	)
	require.NoError(t, err)

	key := pw.encryptionState.footerKey
	header := parquet.NewPageHeader()
	header.Type = parquet.PageType_DATA_PAGE
	header.DataPageHeader = parquet.NewDataPageHeader()
	header.UncompressedPageSize = 10
	header.CompressedPageSize = 10

	t.Run("raw data shorter than header", func(t *testing.T) {
		t.Parallel()
		page := &layout.Page{
			Header:  header,
			RawData: []byte{0x01},
		}
		err := pw.encryptPage(page, key, 0, 0, 0)
		require.ErrorContains(t, err, "page raw data shorter than serialized header")
	})

	t.Run("header re-serialization mismatch", func(t *testing.T) {
		t.Parallel()
		headerBuf, serErr := serializeCompact(context.Background(), header)
		require.NoError(t, serErr)
		rawData := bytes.Repeat([]byte{0xFF}, len(headerBuf)+10)
		page := &layout.Page{
			Header:  header,
			RawData: rawData,
		}
		err := pw.encryptPage(page, key, 0, 0, 0)
		require.ErrorContains(t, err, "page header re-serialization mismatch")
	})
}

func TestEncryptPageSizeOverflow(t *testing.T) {
	defer func(limit int) { encoding.MaxInt32Length = limit }(encoding.MaxInt32Length)

	pw, _, err := createTestParquetWriter(
		new(encryptedWriterRecord),
		WithFooterKey([]byte("0123456789abcdef")),
		WithAADFileUnique([]byte("overflow-test-001")),
	)
	require.NoError(t, err)

	// A 10-byte GCM body grows to a 42-byte module, past a limit the plain body fits.
	newPage := func() *layout.Page {
		header := parquet.NewPageHeader()
		header.Type = parquet.PageType_DATA_PAGE
		header.DataPageHeader = parquet.NewDataPageHeader()
		header.UncompressedPageSize = 10
		header.CompressedPageSize = 10
		headerBuf, err := serializeCompact(context.Background(), header)
		require.NoError(t, err)
		return &layout.Page{Header: header, RawData: append(headerBuf, make([]byte, 10)...)}
	}

	encoding.MaxInt32Length = 42
	require.NoError(t, pw.encryptPage(newPage(), pw.encryptionState.footerKey, 0, 0, 0))

	encoding.MaxInt32Length = 41
	err = pw.encryptPage(newPage(), pw.encryptionState.footerKey, 0, 0, 0)
	require.EqualError(t, err, "encrypted page size 42 exceeds the 32-bit limit of 41")
}

func TestEncryptionHelpersNoopWithoutState(t *testing.T) {
	t.Parallel()

	pw := &ParquetWriter{}

	page := &layout.Page{
		Header:  parquet.NewPageHeader(),
		RawData: []byte("unchanged"),
	}
	require.NoError(t, pw.encryptPage(page, []byte("ignored"), 0, 0, 0))
	require.Equal(t, []byte("unchanged"), page.RawData)

	column := parquet.NewColumnChunk()
	column.MetaData = parquet.NewColumnMetaData()
	require.NoError(t, pw.encryptColumnMetadata(0, 0, column))
	require.Nil(t, column.CryptoMetadata)
	require.Nil(t, column.EncryptedColumnMetadata)

	footer := []byte("footer")
	gotFooter, gotMagic, err := pw.encryptFooter(footer)
	require.NoError(t, err)
	require.Equal(t, footer, gotFooter)
	require.Equal(t, common.MagicBytes, gotMagic)
}

func TestWithColumnEncryptedRejectsGoFieldName(t *testing.T) {
	t.Parallel()

	// Encrypted record has Go field `Name` with parquet tag `name=name`.
	// Only the external (Parquet file) name "name" is accepted; the Go
	// field name "Name" must be rejected with a clear validation error so
	// the writer mirrors reader.WithColumnKey's path-resolution rules.
	_, _, err := createTestParquetWriter(
		new(encryptedWriterRecord),
		WithFooterKey([]byte("0123456789abcdef")),
		WithColumnEncrypted("Name", ColumnKey([]byte("abcdef0123456789"))),
	)
	require.Error(t, err)
	require.ErrorContains(t, err, `WithColumnEncrypted: path "Name"`)
	require.ErrorContains(t, err, "does not match any schema column")
}

func TestEncryptionHelpersHandleMissingMetadata(t *testing.T) {
	t.Parallel()

	pw, _, err := createTestParquetWriter(
		new(encryptedWriterRecord),
		WithFooterKey([]byte("0123456789abcdef")),
		WithAADFileUnique([]byte("missing-md1")),
	)
	require.NoError(t, err)

	tests := []struct {
		name   string
		column *parquet.ColumnChunk
	}{
		{name: "nil column"},
		{name: "nil metadata", column: parquet.NewColumnChunk()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, pw.encryptColumnMetadata(0, 0, tt.column))
		})
	}
}

func TestEncryptionPathHelpersWithoutGeneratedSchema(t *testing.T) {
	t.Parallel()

	t.Run("leaf path set without schema", func(t *testing.T) {
		t.Parallel()
		pw := &ParquetWriter{}
		require.Empty(t, pw.leafColumnFullInternalPaths())
		require.Equal(t, "name", pw.fullInternalColumnPath([]string{"name"}))
		require.Equal(t, "name", pw.fullExternalColumnPath([]string{"name"}))
		require.Equal(t, []string{"name"}, pw.columnExternalPath([]string{"name"}))
		_, ok := pw.lookupConfiguredColumn([]string{"name"})
		require.False(t, ok)
	})

	t.Run("column paths canonicalize to full schema paths", func(t *testing.T) {
		t.Parallel()

		sh, err := schema.NewSchemaHandlerFromStruct(new(encryptedWriterRecord))
		require.NoError(t, err)
		pw := &ParquetWriter{
			SchemaHandler: sh,
		}
		valid := pw.leafColumnFullInternalPaths()
		fullInternal := common.PathToStr([]string{common.ParGoRootInName, "Name"})
		fullExternal := common.PathToStr([]string{common.ParGoRootExName, "name"})

		require.Contains(t, valid, fullInternal)
		require.Equal(t, fullInternal, pw.fullInternalColumnPath([]string{common.ParGoRootInName, "Name"}))
		require.Equal(t, fullInternal, pw.fullInternalColumnPath([]string{"name"}))
		require.Equal(t, fullInternal, pw.fullInternalColumnPath([]string{common.ParGoRootExName, "name"}))
		require.Equal(t, fullExternal, pw.fullExternalColumnPath([]string{"name"}))
		require.Equal(t, []string{"name"}, pw.columnExternalPath([]string{common.ParGoRootInName, "Name"}))

		got, ok := pw.fullInternalOptionPath("name", valid)
		require.True(t, ok)
		require.Equal(t, fullInternal, got)

		_, ok = pw.fullInternalOptionPath("Name", valid)
		require.False(t, ok, "Go field name must not resolve; only external Parquet names are accepted")

		_, ok = pw.fullInternalOptionPath("missing", valid)
		require.False(t, ok)
		require.Equal(t, "missing", pw.fullInternalColumnPath([]string{"missing"}))
		require.Equal(t, common.PathToStr([]string{common.ParGoRootExName, "missing"}), pw.fullExternalColumnPath([]string{"missing"}))
		require.Equal(t, []string{"missing"}, pw.columnExternalPath([]string{"missing"}))

		pw.encryptionState = &encryptionState{
			columnKeys: map[string]EncryptionColumnKey{
				fullInternal: {Key: []byte("abcdef0123456789")},
			},
			columnKeysFullPath: true,
		}
		require.NoError(t, pw.validateEncryptionColumnKeys())
		entry, ok := pw.lookupConfiguredColumn([]string{"name"})
		require.True(t, ok)
		require.Equal(t, []byte("abcdef0123456789"), entry.Key)

		require.NotNil(t, pw.columnCryptoMetadata([]string{common.ParGoRootInName, "Name"}, columnEncryptionClassification{Kind: columnEncryptionFooterKey}))
		require.NotNil(t, pw.columnCryptoMetadata([]string{common.ParGoRootInName, "Name"}, columnEncryptionClassification{
			Kind:        columnEncryptionColumnKey,
			KeyMetadata: []byte(testNameKeyID),
		}))
		require.Nil(t, pw.columnCryptoMetadata([]string{common.ParGoRootInName, "Name"}, columnEncryptionClassification{Kind: columnEncryptionPlaintext}))
	})
}

func TestEncryptionHelperInvalidKeyErrors(t *testing.T) {
	t.Parallel()

	pw, _, err := createTestParquetWriter(
		new(encryptedWriterRecord),
		WithFooterKey([]byte("0123456789abcdef")),
		WithAADFileUnique([]byte("invalidkey1")),
	)
	require.NoError(t, err)

	t.Run("thrift module", func(t *testing.T) {
		t.Parallel()
		_, err := pw.encryptThriftModule([]byte("short"), internalEncryption.ModuleColumnIndex, 0, 0, []byte("plain"))
		require.ErrorContains(t, err, "encrypt module")
	})

	t.Run("plaintext footer signature", func(t *testing.T) {
		t.Parallel()
		bad := *pw.encryptionState
		bad.footerKey = []byte("short")
		bad.plaintextFooter = true
		localPW := &ParquetWriter{encryptionState: &bad}

		_, _, err := localPW.encryptFooter([]byte("footer"))
		require.ErrorContains(t, err, "sign plaintext footer")
	})

	t.Run("encrypted footer", func(t *testing.T) {
		t.Parallel()
		bad := *pw.encryptionState
		bad.footerKey = []byte("short")
		localPW := &ParquetWriter{encryptionState: &bad}

		_, _, err := localPW.encryptFooter([]byte("footer"))
		require.ErrorContains(t, err, "encrypt footer")
	})
}

func TestEncryptedWriterRowGroupOrdinal(t *testing.T) {
	const limit = 1 << 15
	pw, buf, err := createTestParquetWriter(new(encryptedWriterRecord), WithFooterKey([]byte("0123456789abcdef")))
	require.NoError(t, err)
	pw.Footer.RowGroups = make([]*parquet.RowGroup, limit-1)
	require.NoError(t, pw.WriteWithContext(t.Context(), encryptedWriterRecord{}))
	require.NoError(t, pw.FlushWithContext(t.Context(), true))
	group := pw.Footer.RowGroups[limit-1]
	require.True(t, group.IsSetOrdinal())
	require.Equal(t, int16(limit-1), group.GetOrdinal())

	start := buf.Len()
	require.NoError(t, pw.WriteWithContext(t.Context(), encryptedWriterRecord{}))
	require.ErrorContains(t, pw.FlushWithContext(t.Context(), true), "row group ordinal 32768")
	require.Equal(t, start, buf.Len())
	require.Len(t, pw.Footer.RowGroups, limit)
	require.ErrorContains(t, pw.FlushWithContext(t.Context(), true), "row group ordinal 32768")
	require.EqualValues(t, 1, pw.numRows)
}

func TestEncryptedDataPageOrdinalBackstop(t *testing.T) {
	const limit = 1 << 15
	pw, buf, err := createTestParquetWriter(new(encryptedWriterRecord),
		WithFooterKey([]byte("0123456789abcdef")), WithColumnEncrypted("name"))
	require.NoError(t, err)
	id, name := pw.SchemaHandler.ValueColumns[0], pw.SchemaHandler.ValueColumns[1]
	pages := make([]*layout.Page, limit+1)
	pw.pagesMapBuf[id] = pages // Plaintext column in a mixed file.
	pw.pagesMapBuf[name] = pages[:limit]
	require.NoError(t, pw.validateEncryptionOrdinals())
	pw.pagesMapBuf[name] = pages
	start := buf.Len()
	require.ErrorContains(t, pw.FlushWithContext(t.Context(), true), "data page ordinal 32768")
	require.Equal(t, start, buf.Len())
	require.Empty(t, pw.Footer.RowGroups)
}

func TestEncryptedDictionaryPageOrdinalBoundary(t *testing.T) {
	const pages = 1 << 15
	type record struct {
		ID int32 `parquet:"name=id, type=INT32, encoding=RLE_DICTIONARY"`
	}
	ctx := t.Context()
	key := []byte("0123456789abcdef")
	pw, buf, err := createTestParquetWriter(new(record), WithFooterKey(key), WithColumnEncrypted("id"),
		WithPageSize(4), WithNP(16), WithRowGroupSize(1<<30))
	require.NoError(t, err)
	want := make([]record, pages+2)
	for i := range want {
		want[i].ID = int32(i % 257)
		require.NoError(t, pw.WriteWithContext(ctx, want[i]))
	}
	require.Len(t, pw.Footer.RowGroups, 1)
	require.NoError(t, pw.WriteStopWithContext(ctx))

	pr, _, err := createTestParquetReader(buf.Bytes(), new(record), reader.WithFooterKey(key))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStopWithContext(ctx)) }()
	require.Len(t, pr.Footer.RowGroups, 2)
	for group, count := range []int{pages, 2} {
		rg := pr.Footer.RowGroups[group]
		require.EqualValues(t, count, rg.NumRows)
		chunk := rg.Columns[0]
		require.NotNil(t, chunk.CryptoMetadata)
		require.True(t, chunk.MetaData.IsSetDictionaryPageOffset())
		index, err := pr.ReadOffsetIndexWithContext(ctx, group, 0)
		require.NoError(t, err)
		require.Len(t, index.PageLocations, count)
	}
	for start := 0; start < len(want); start += 256 {
		end := min(start+256, len(want))
		got := make([]record, end-start)
		require.NoError(t, pr.ReadWithContext(ctx, &got))
		require.Equal(t, want[start:end], got)
	}
}
