package reader

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/source/buffer"
	"github.com/hangxie/parquet-go/v3/writer"
)

func TestParquetReader_RenameSchema_NilChecks(t *testing.T) {
	tests := []struct {
		name  string
		setup func() *ParquetReader
	}{
		{
			name: "nil_schema_handler",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: nil,
				}
			},
		},
		{
			name: "nil_schema_handler_infos",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						Infos: nil,
					},
				}
			},
		},
		{
			name: "nil_footer",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						Infos: []*common.Tag{{}},
					},
					Footer: nil,
				}
			},
		},
		{
			name: "nil_footer_schema",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						Infos: []*common.Tag{{}},
					},
					Footer: &parquet.FileMetaData{
						Schema: nil,
					},
				}
			},
		},
		{
			name: "nil_elements_in_arrays",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						Infos: []*common.Tag{nil, {InName: "test"}},
					},
					Footer: &parquet.FileMetaData{
						Schema: []*parquet.SchemaElement{nil, {Name: "old_name"}},
					},
				}
			},
		},
		{
			name: "nil_row_groups",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						Infos:          []*common.Tag{{InName: "test"}},
						ExPathToInPath: map[string]string{"test": "test"},
						SchemaElements: []*parquet.SchemaElement{{Name: "test"}},
					},
					Footer: &parquet.FileMetaData{
						Schema:    []*parquet.SchemaElement{{Name: "old_name"}},
						RowGroups: nil,
					},
				}
			},
		},
		{
			name: "nil_row_group",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						Infos:          []*common.Tag{{InName: "test"}},
						ExPathToInPath: map[string]string{"test": "test"},
					},
					Footer: &parquet.FileMetaData{
						Schema:    []*parquet.SchemaElement{{Name: "old_name"}},
						RowGroups: []*parquet.RowGroup{nil},
					},
				}
			},
		},
		{
			name: "nil_row_group_columns",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						Infos:          []*common.Tag{{InName: "test"}},
						ExPathToInPath: map[string]string{"test": "test"},
					},
					Footer: &parquet.FileMetaData{
						Schema: []*parquet.SchemaElement{{Name: "old_name"}},
						RowGroups: []*parquet.RowGroup{
							{Columns: nil},
						},
					},
				}
			},
		},
		{
			name: "empty_infos",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{Infos: []*common.Tag{}},
					Footer:        &parquet.FileMetaData{Schema: []*parquet.SchemaElement{{Name: "old_name"}}},
				}
			},
		},
		{
			name: "nil_chunk_metadata",
			setup: func() *ParquetReader {
				return &ParquetReader{
					SchemaHandler: &schema.SchemaHandler{
						Infos:          []*common.Tag{{InName: "test"}},
						ExPathToInPath: map[string]string{"test": "test"},
					},
					Footer: &parquet.FileMetaData{
						Schema: []*parquet.SchemaElement{{Name: "old_name"}},
						RowGroups: []*parquet.RowGroup{
							{
								Columns: []*parquet.ColumnChunk{
									{MetaData: nil},
								},
							},
						},
					},
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pr := tt.setup()

			require.NotPanics(t, pr.RenameSchema)
		})
	}
}

func TestParquetReaderInternalFooter(t *testing.T) {
	data := writeFooterRenamedColumnParquet(t)

	pf := buffer.NewBufferReaderFromBytesNoAlloc(data)
	pr, err := NewParquetReader(pf, new(footerRenamedColumnRecord), WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()

	internalFooter, err := pr.InternalFooter()
	require.NoError(t, err)
	require.NotSame(t, pr.Footer, internalFooter)

	require.Equal(t, "col_l1", pr.Footer.Schema[1].GetName())
	require.Equal(t, []string{"col_l1"}, pr.Footer.RowGroups[0].Columns[0].MetaData.GetPathInSchema())
	require.Equal(t, "ColL1", internalFooter.Schema[1].GetName())
	require.Equal(t, []string{"ColL1"}, internalFooter.RowGroups[0].Columns[0].MetaData.GetPathInSchema())

	internalFooter.Schema[1].Name = "Changed"
	internalFooter.RowGroups[0].Columns[0].MetaData.PathInSchema[0] = "Changed"
	require.Equal(t, "col_l1", pr.Footer.Schema[1].GetName())
	require.Equal(t, []string{"col_l1"}, pr.Footer.RowGroups[0].Columns[0].MetaData.GetPathInSchema())

	rows, err := pr.ReadByNumber(1)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "value", rows[0].(footerRenamedColumnRecord).ColL1)
}

func TestFooterConversionListWrapperAliases(t *testing.T) {
	rows := []listWrapperRecord{
		{V: []int32{4, 5}, N: []listWrapperItem{{X: []int32{6}}}},
		{V: []int32{7}, N: []listWrapperItem{{X: []int32{8, 9}}, {X: []int32{}}}},
	}
	data := writeListWrapperParquet(t, rows, renameListWrappers)
	wantPaths := [][]string{{"V", "List", "Element"}, {"N", "List", "Element", "X", "List", "Element"}}

	requireInternalPaths := func(t *testing.T, sh *schema.SchemaHandler, footer *parquet.FileMetaData) {
		t.Helper()
		require.Len(t, footer.RowGroups, len(rows))
		for _, rowGroup := range footer.RowGroups {
			for i, column := range rowGroup.Columns {
				path := column.MetaData.GetPathInSchema()
				require.Equal(t, wantPaths[i], path)
				require.Contains(t, sh.MapIndex, common.PathToStr(append([]string{sh.GetRootInName()}, path...)))
			}
		}
	}

	t.Run("internal_footer", func(t *testing.T) {
		pr, err := NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytes(data), new(listWrapperRecord), WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop()) }()

		internalFooter, err := pr.InternalFooter()
		require.NoError(t, err)
		requireInternalPaths(t, pr.SchemaHandler, internalFooter)
		require.Equal(t, []string{"v", "bag", "array_element"}, pr.Footer.RowGroups[0].Columns[0].MetaData.GetPathInSchema())
	})

	t.Run("internal_footer_case_insensitive", func(t *testing.T) {
		pr, err := NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytes(data), new(listWrapperRecord), WithNP(1), WithCaseInsensitive(true))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop()) }()

		internalFooter, err := pr.InternalFooter()
		require.NoError(t, err)
		requireInternalPaths(t, pr.SchemaHandler, internalFooter)
	})

	t.Run("rename_schema", func(t *testing.T) {
		pr, err := NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytes(data), new(listWrapperRecord), WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop()) }()

		// A second call must leave the already internal footer as it is.
		for range 2 {
			//nolint:staticcheck
			pr.RenameSchema()
			requireInternalPaths(t, pr.SchemaHandler, pr.Footer)
		}

		got := make([]listWrapperRecord, len(rows))
		require.NoError(t, pr.ReadWithContext(context.Background(), &got))
		require.Equal(t, rows, got)
	})
}

type footerCodeLabelRecord struct {
	Code  string `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=4"`
	Label string `parquet:"name=label, type=BYTE_ARRAY"`
}

type footerLabelRecord struct {
	Label string `parquet:"name=label, type=BYTE_ARRAY"`
}

type footerUpperLabelRecord struct {
	Label string `parquet:"name=LABEL, type=BYTE_ARRAY"`
}

type footerLabelCodeRecord struct {
	Label string `parquet:"name=label, type=BYTE_ARRAY"`
	Code  string `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=4"`
}

type footerNestedListRecord struct {
	N []listWrapperItem `parquet:"name=n, type=LIST"`
}

type footerProfile struct {
	ID    int64  `parquet:"name=id, type=INT64"`
	Email string `parquet:"name=email, type=BYTE_ARRAY"`
}

type footerProfileRecord struct {
	Profile footerProfile `parquet:"name=profile"`
}

type footerProfileID struct {
	ID int64 `parquet:"name=id, type=INT64"`
}

type footerProfileIDRecord struct {
	Profile footerProfileID `parquet:"name=profile"`
}

type footerBCRecord struct {
	B int32 `parquet:"name=b, type=INT32"`
	C int32 `parquet:"name=c, type=INT32"`
}

// footerShiftedRecord names c's Go field B, which matches column b when case is ignored.
type footerShiftedRecord struct {
	A int32 `parquet:"name=b, type=INT32"`
	B int32 `parquet:"name=c, type=INT32"`
}

type footerCaseSiblingsRecord struct {
	Lower int32 `parquet:"name=foo, type=INT32"`
	Upper int32 `parquet:"name=Foo, type=INT32"`
}

type footerFoldedSiblingsRecord struct {
	Lower int32 `parquet:"name=foo, type=INT32"`
	Upper int32 `parquet:"name=FOO, type=INT32"`
}

type footerThreeFoldsRecord struct {
	Lower int32 `parquet:"name=foo, type=INT32"`
	Upper int32 `parquet:"name=FOO, type=INT32"`
	Mixed int32 `parquet:"name=FoO, type=INT32"`
}

type footerFoldedListsFile struct {
	Lower []int32 `parquet:"name=foo, type=LIST, valuetype=INT32"`
	Upper []int32 `parquet:"name=FOO, type=LIST, valuetype=INT32"`
	Mixed []int32 `parquet:"name=FoO, type=LIST, valuetype=INT32"`
}

type footerFoldedListsRecord struct {
	Lower []int32 `parquet:"name=foo, type=LIST, valuetype=INT32"`
	Upper []int32 `parquet:"name=FOO, type=LIST, valuetype=INT32"`
}

type footerGroupA struct {
	A int32 `parquet:"name=a, type=INT32"`
}

type footerGroupB struct {
	B int32 `parquet:"name=b, type=INT32"`
}

type footerGroupAB struct {
	A int32 `parquet:"name=a, type=INT32"`
	B int32 `parquet:"name=b, type=INT32"`
}

type footerFoldedGroupsFile struct {
	Lower footerGroupA `parquet:"name=foo"`
	Mixed footerGroupB `parquet:"name=FoO"`
}

type footerFoldedGroupsRecord struct {
	Lower footerGroupA `parquet:"name=foo"`
	Upper footerGroupB `parquet:"name=FOO"`
}

type footerScalarAndGroupFile struct {
	Foo   int32        `parquet:"name=foo, type=INT32"`
	Group footerGroupB `parquet:"name=FOO"`
}

type footerGroupRecord struct {
	Group footerGroupB `parquet:"name=FOO"`
}

type footerMixedGroupFile struct {
	Mixed footerGroupAB `parquet:"name=FoO"`
}

type footerSelectedRecord struct {
	Selected int32 `parquet:"name=Foo, type=INT32"`
}

type footerCodeUpperLabelRecord struct {
	Code  string `parquet:"name=code, type=BYTE_ARRAY"`
	Label string `parquet:"name=Label, type=BYTE_ARRAY"`
}

type footerCodeAsLabelRecord struct {
	Label string `parquet:"name=code, type=BYTE_ARRAY"`
}

func TestFooterConversionProjectedSchema(t *testing.T) {
	codeLabel := writeFooterTestParquet(t, new(footerCodeLabelRecord), footerCodeLabelRecord{Code: "C001", Label: "first"})
	lists := writeListWrapperParquet(t, []listWrapperRecord{{V: []int32{1}, N: []listWrapperItem{{X: []int32{2}}}}}, renameListWrappers)

	tests := []struct {
		name      string
		data      []byte
		obj       any
		opts      []ReaderOption
		wantNames []string
		wantPaths [][]string
		wantErr   string
	}{
		{
			name:      "subset",
			data:      codeLabel,
			obj:       new(footerLabelRecord),
			wantNames: []string{"code", "Label"},
			wantPaths: [][]string{{"code"}, {"Label"}},
		},
		{
			name:      "subset_case_insensitive",
			data:      codeLabel,
			obj:       new(footerUpperLabelRecord),
			opts:      []ReaderOption{WithCaseInsensitive(true)},
			wantNames: []string{"code", "Label"},
			wantPaths: [][]string{{"code"}, {"Label"}},
		},
		{
			name:      "reordered",
			data:      codeLabel,
			obj:       new(footerLabelCodeRecord),
			wantNames: []string{"Code", "Label"},
			wantPaths: [][]string{{"Code"}, {"Label"}},
		},
		{
			name:      "list_wrapper_aliases",
			data:      lists,
			obj:       new(footerNestedListRecord),
			wantNames: []string{"v", "bag", "array_element", "N", "List", "Element", "X", "List", "Element"},
			wantPaths: [][]string{{"v", "bag", "array_element"}, {"N", "List", "Element", "X", "List", "Element"}},
		},
		{
			name:      "one_of_two_siblings",
			data:      writeFooterTestParquet(t, new(footerProfileRecord), footerProfileRecord{Profile: footerProfile{ID: 1, Email: "a@example.com"}}),
			obj:       new(footerProfileIDRecord),
			wantNames: []string{"Profile", "ID", "email"},
			wantPaths: [][]string{{"Profile", "ID"}, {"Profile", "email"}},
		},
		{
			name:      "internal_names_overlap_external_case_insensitive",
			data:      writeFooterTestParquet(t, new(footerBCRecord), footerBCRecord{B: 1, C: 2}),
			obj:       new(footerShiftedRecord),
			opts:      []ReaderOption{WithCaseInsensitive(true)},
			wantNames: []string{"A", "B"},
			wantPaths: [][]string{{"A"}, {"B"}},
		},
		{
			name:      "siblings_differing_in_case",
			data:      writeFooterTestParquet(t, new(footerCaseSiblingsRecord), footerCaseSiblingsRecord{Lower: 1, Upper: 2}),
			obj:       new(footerSelectedRecord),
			wantNames: []string{"foo", "Selected"},
			wantPaths: [][]string{{"foo"}, {"Selected"}},
		},
		{
			name:      "siblings_equal_when_case_folded",
			data:      writeFooterTestParquet(t, new(footerFoldedSiblingsRecord), footerFoldedSiblingsRecord{Lower: 1, Upper: 2}),
			obj:       new(footerFoldedSiblingsRecord),
			opts:      []ReaderOption{WithCaseInsensitive(true)},
			wantNames: []string{"Lower", "Upper"},
			wantPaths: [][]string{{"Lower"}, {"Upper"}},
		},
		{
			name:      "ambiguous_fold_keeps_file_name",
			data:      writeFooterTestParquet(t, new(footerThreeFoldsRecord), footerThreeFoldsRecord{Lower: 1, Upper: 2, Mixed: 3}),
			obj:       new(footerFoldedSiblingsRecord),
			opts:      []ReaderOption{WithCaseInsensitive(true)},
			wantNames: []string{"Lower", "Upper", "FoO"},
			wantPaths: [][]string{{"Lower"}, {"Upper"}, {"FoO"}},
		},
		{
			name: "ambiguous_list_fold_keeps_file_name",
			data: rewriteFooter(t, writeFooterTestParquet(t, new(footerFoldedListsFile), footerFoldedListsFile{
				Lower: []int32{1}, Upper: []int32{2}, Mixed: []int32{3},
			}), renameListWrappers),
			obj:       new(footerFoldedListsRecord),
			opts:      []ReaderOption{WithCaseInsensitive(true)},
			wantNames: []string{"Lower", "List", "Element", "Upper", "List", "Element", "FoO", "bag", "array_element"},
			wantPaths: [][]string{{"Lower", "List", "Element"}, {"Upper", "List", "Element"}, {"FoO", "bag", "array_element"}},
		},
		{
			name:      "groups_equal_when_case_folded",
			data:      writeFooterTestParquet(t, new(footerFoldedGroupsFile), footerFoldedGroupsFile{Lower: footerGroupA{A: 1}, Mixed: footerGroupB{B: 2}}),
			obj:       new(footerFoldedGroupsRecord),
			opts:      []ReaderOption{WithCaseInsensitive(true)},
			wantNames: []string{"Lower", "A", "Upper", "B"},
			wantPaths: [][]string{{"Lower", "A"}, {"Upper", "B"}},
		},
		{
			name:      "leaf_never_matches_reader_group",
			data:      writeFooterTestParquet(t, new(footerScalarAndGroupFile), footerScalarAndGroupFile{Foo: 1, Group: footerGroupB{B: 2}}),
			obj:       new(footerGroupRecord),
			opts:      []ReaderOption{WithCaseInsensitive(true)},
			wantNames: []string{"foo", "Group", "B"},
			wantPaths: [][]string{{"foo"}, {"Group", "B"}},
		},
		{
			name:    "group_leaves_match_different_groups",
			data:    writeFooterTestParquet(t, new(footerMixedGroupFile), footerMixedGroupFile{Mixed: footerGroupAB{A: 1, B: 2}}),
			obj:     new(footerFoldedGroupsRecord),
			opts:    []ReaderOption{WithCaseInsensitive(true)},
			wantErr: `column FoO matches both "Lower" and "Upper"`,
		},
		{
			name:    "name_collision",
			data:    writeFooterTestParquet(t, new(footerCodeUpperLabelRecord), footerCodeUpperLabelRecord{Code: "C001", Label: "first"}),
			obj:     new(footerCodeAsLabelRecord),
			wantErr: `column Label would share internal name "Label" with a sibling`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := append([]ReaderOption{WithNP(1)}, tt.opts...)
			pr, err := NewParquetReaderWithContext(context.Background(), buffer.NewBufferReaderFromBytes(tt.data), tt.obj, opts...)
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop()) }()

			// Only names and paths change: types and element order stay as in the file.
			want, err := cloneFileMetaData(pr.Footer)
			require.NoError(t, err)
			// Each conversion iterates fresh maps, so repeats expose order-dependent results.
			const repeats = 20
			if tt.wantErr != "" {
				for range repeats {
					_, err := pr.InternalFooter()
					require.ErrorContains(t, err, tt.wantErr)
				}
				//nolint:staticcheck
				pr.RenameSchema()
				require.Equal(t, want, pr.Footer)
				return
			}
			require.Len(t, want.Schema, len(tt.wantNames)+1)
			want.Schema[0].Name = pr.SchemaHandler.GetRootInName()
			for i, name := range tt.wantNames {
				want.Schema[i+1].Name = name
			}
			require.Len(t, want.RowGroups, 1)
			for i, path := range tt.wantPaths {
				want.RowGroups[0].Columns[i].MetaData.PathInSchema = path
			}

			for range repeats {
				internalFooter, err := pr.InternalFooter()
				require.NoError(t, err)
				require.Equal(t, want, internalFooter)
			}

			// Converting a footer that already holds internal names changes nothing.
			for range 2 {
				//nolint:staticcheck
				pr.RenameSchema()
				require.Equal(t, want, pr.Footer)
			}
			internalFooter, err := pr.InternalFooter()
			require.NoError(t, err)
			require.Equal(t, want, internalFooter)
		})
	}
}

func TestParquetColumnReaderInternalFooter(t *testing.T) {
	data := writeFooterRenamedColumnParquet(t)

	pf := buffer.NewBufferReaderFromBytesNoAlloc(data)
	pr, err := NewParquetColumnReader(pf, WithNP(1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop() }()

	internalFooter, err := pr.InternalFooter()
	require.NoError(t, err)
	require.NotSame(t, pr.Footer, internalFooter)

	require.Equal(t, "col_l1", pr.Footer.Schema[1].GetName())
	require.Equal(t, []string{"col_l1"}, pr.Footer.RowGroups[0].Columns[0].MetaData.GetPathInSchema())
	require.Equal(t, "Col_l1", internalFooter.Schema[1].GetName())
	require.Equal(t, []string{"Col_l1"}, internalFooter.RowGroups[0].Columns[0].MetaData.GetPathInSchema())

	internalFooter.Schema[1].Name = "Changed"
	internalFooter.RowGroups[0].Columns[0].MetaData.PathInSchema[0] = "Changed"
	require.Equal(t, "col_l1", pr.Footer.Schema[1].GetName())
	require.Equal(t, []string{"col_l1"}, pr.Footer.RowGroups[0].Columns[0].MetaData.GetPathInSchema())
}

func TestParquetReaderInternalFooterNil(t *testing.T) {
	footer, err := (*ParquetReader)(nil).InternalFooter()
	require.NoError(t, err)
	require.Nil(t, footer)

	footer, err = (&ParquetReader{}).InternalFooter()
	require.NoError(t, err)
	require.Nil(t, footer)
}

func TestParquetReaderInternalFooterErrors(t *testing.T) {
	one := int32(1)
	tests := []struct {
		name    string
		footer  *parquet.FileMetaData
		wantErr string
	}{
		{
			name:    "malformed_schema",
			footer:  &parquet.FileMetaData{Schema: []*parquet.SchemaElement{{Name: "root", NumChildren: &one}}},
			wantErr: "footer schema is malformed",
		},
		{
			name: "chunk_count_mismatch",
			footer: &parquet.FileMetaData{
				Schema:    []*parquet.SchemaElement{{Name: "root"}},
				RowGroups: []*parquet.RowGroup{{Columns: []*parquet.ColumnChunk{{}}}},
			},
			wantErr: "row group 0 has 1 column chunks for 0 leaf columns",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pr := &ParquetReader{SchemaHandler: &schema.SchemaHandler{Infos: []*common.Tag{{InName: "Root"}}}, Footer: tt.footer}
			_, err := pr.InternalFooter()
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestInternalSchemaNamesElementOutsideRoot(t *testing.T) {
	sh := &schema.SchemaHandler{Infos: []*common.Tag{{InName: "Root"}}}
	fileSH := &schema.SchemaHandler{SchemaElements: []*parquet.SchemaElement{{Name: "root"}, {Name: "a"}}}
	_, _, err := internalSchemaNames(sh, fileSH, false)
	require.ErrorContains(t, err, "schema element 1 is outside the root")
}

// writeFooterTestParquet writes rows in one row group with the schema of obj.
func writeFooterTestParquet(t *testing.T, obj any, rows ...any) []byte {
	t.Helper()

	var buf bytes.Buffer
	pw, err := writer.NewParquetWriterFromWriterWithContext(context.Background(), &buf, obj, writer.WithNP(1))
	require.NoError(t, err)
	for _, row := range rows {
		require.NoError(t, pw.WriteWithContext(context.Background(), row))
	}
	require.NoError(t, pw.WriteStopWithContext(context.Background()))
	return buf.Bytes()
}
