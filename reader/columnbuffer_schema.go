package reader

import (
	"fmt"
	"iter"
	"strings"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
)

// columnSchemaMapping indexes the original file leaves by their paths in a reader schema.
type columnSchemaMapping struct {
	requested  *schema.SchemaHandler
	fileLeaves map[string]string
}

func (m *columnSchemaMapping) validate(requested *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, path string, caseInsensitive bool) error {
	index, ok := requested.MapIndex[path]
	file := fileSchema()
	if !ok || file == nil || file == requested {
		return nil
	}
	if m.requested != requested {
		m.requested = requested
		m.fileLeaves = matchFileLeaves(requested, fileSchema, caseInsensitive)
	}
	filePath, found := m.fileLeaves[path]
	if !found {
		return fmt.Errorf("column not found in file schema: %s", columnDisplayName(requested, path))
	}
	external := common.StrToPath(file.InPathToExPath[filePath])[1:]
	fileParts := common.StrToPath(filePath)
	elements := make([]*parquet.SchemaElement, len(external))
	for i := range elements {
		elements[i] = file.SchemaElements[file.MapIndex[common.PathToStr(fileParts[:i+2])]]
	}
	return validateLeaf(requested, path, index, elements, external)
}

func validateLeaf(requested *schema.SchemaHandler, path string, index int32, elements []*parquet.SchemaElement, external []string) error {
	name := strings.Join(external, ".")
	want, got := requested.SchemaElements[index], elements[len(elements)-1]
	if want.GetType() != got.GetType() {
		return fmt.Errorf("column %s: physical type %s in reader schema, %s in file", name, want.GetType(), got.GetType())
	}
	if want.GetType() == parquet.Type_FIXED_LEN_BYTE_ARRAY && want.GetTypeLength() != got.GetTypeLength() {
		return fmt.Errorf("column %s: fixed byte-array length %d in reader schema, %d in file", name, want.GetTypeLength(), got.GetTypeLength())
	}
	requestedParts := common.StrToPath(path)
	// Matching preserves path depth, including the wrapper and element of a LIST.
	for i := range external {
		want, err := requested.GetRepetitionType(requestedParts[:i+2])
		if err != nil {
			return fmt.Errorf("column %s: get repetition type: %w", name, err)
		}
		got := elements[i].GetRepetitionType()
		if want != got {
			return fmt.Errorf("column %s: repetition at %s is %s in reader schema, %s in file", name, strings.Join(external[:i+1], "."), want, got)
		}
	}
	return nil
}

func matchFileLeaves(requested *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, caseInsensitive bool) map[string]string {
	file := fileSchema()
	leaves := make(map[string]string, len(file.ValueColumns))
	for _, leaf := range file.ValueColumns {
		parts := common.StrToPath(file.InPathToExPath[leaf])[1:]
		readerPath := columnPathToInPath(requested, fileSchema, parts, caseInsensitive)
		// NextRowGroup selects the first matching chunk in file order.
		if _, found := leaves[readerPath]; !found {
			leaves[readerPath] = leaf
		}
	}
	return leaves
}

func (cbt *ColumnBufferType) validateStandaloneColumn(ordinal int) error {
	requested, path := cbt.SchemaHandler, cbt.PathStr
	index, ok := requested.MapIndex[path]
	if !ok || len(cbt.Footer.RowGroups) == 0 || len(cbt.Footer.Schema) == 0 || cbt.Footer.Schema[0] == nil {
		return nil
	}
	inPath := common.StrToPath(path)
	external := common.StrToPath(requested.InPathToExPath[path])[1:]
	for i, elements := range schemaLeafPaths(cbt.Footer.Schema) {
		// Chunk order identifies the original leaf even after RenameSchema rewrites the footer names.
		if i != ordinal {
			continue
		}
		if len(elements) != len(external) || len(elements)+1 != len(inPath) {
			return fmt.Errorf("column %s: different path depth in reader and file schemas", columnDisplayName(requested, path))
		}
		return validateLeaf(requested, path, index, elements, external)
	}
	return fmt.Errorf("column not found in file schema: %s", columnDisplayName(requested, path))
}

// schemaLeafPaths yields each leaf ordinal and its rootless path in footer order.
func schemaLeafPaths(schemaList []*parquet.SchemaElement) iter.Seq2[int, []*parquet.SchemaElement] {
	return func(yield func(int, []*parquet.SchemaElement) bool) {
		ordinal := 0
		remaining := []int32{schemaList[0].GetNumChildren()}
		var ancestors []*parquet.SchemaElement
		for _, el := range schemaList[1:] {
			for len(remaining) > 1 && remaining[len(remaining)-1] == 0 {
				remaining = remaining[:len(remaining)-1]
				ancestors = ancestors[:len(ancestors)-1]
			}
			if el == nil || remaining[len(remaining)-1] <= 0 || el.GetNumChildren() < 0 {
				return
			}
			remaining[len(remaining)-1]--
			ancestors = append(ancestors, el)
			if n := el.GetNumChildren(); n > 0 {
				remaining = append(remaining, n)
				continue
			}
			if !yield(ordinal, ancestors) {
				return
			}
			ancestors = ancestors[:len(ancestors)-1]
			ordinal++
		}
	}
}
