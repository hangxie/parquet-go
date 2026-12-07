package reader

import (
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
)

// columnSchemaMapping indexes the original file leaves, by ordinal, by their paths in a reader schema.
type columnSchemaMapping struct {
	mu         sync.Mutex // concurrent bloom filter lookups may each start the match
	requested  *schema.SchemaHandler
	fileLeaves map[string]int
	tiedLeaves map[string][]int           // the file leaves that match a reader path equally closely
	leafPaths  [][]*parquet.SchemaElement // each file leaf's elements below the root, by ordinal
	// internalFirst serves a footer that RenameSchema may have given internal names.
	internalFirst bool
}

func (m *columnSchemaMapping) validate(requested *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, path string, caseInsensitive bool) error {
	index, ok := requested.MapIndex[path]
	file := fileSchema()
	if !ok || file == nil || file == requested {
		return nil
	}
	leaf := m.leafOrdinal(requested, fileSchema, path, caseInsensitive)
	if leaf < 0 {
		candidates := m.tiedLeaves[path]
		if len(candidates) == 0 && caseInsensitive {
			candidates = m.foldedLeaves(requested, path)
		}
		if len(candidates) > 1 {
			return fmt.Errorf("column %s matches several file columns: %s", columnDisplayName(requested, path), m.leafNames(candidates))
		}
		return fmt.Errorf("column not found in file schema: %s", columnDisplayName(requested, path))
	}
	elements := m.leafPaths[leaf]
	return validateLeaf(requested, path, index, elements, elementNames(elements))
}

func validateLeaf(requested *schema.SchemaHandler, path string, index int32, elements []*parquet.SchemaElement, external []string) error {
	name := columnpath.Format(external)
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
			return fmt.Errorf("column %s: repetition at %s is %s in reader schema, %s in file", name, columnpath.Format(external[:i+1]), want, got)
		}
	}
	return nil
}

// leafOrdinal returns the ordinal of the file leaf that path in requested reads, or -1.
func (m *columnSchemaMapping) leafOrdinal(requested *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, path string, caseInsensitive bool) int {
	if fileSchema() == nil {
		return -1
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.requested != requested {
		m.requested = requested
		m.matchFileLeaves(requested, fileSchema, caseInsensitive)
	}
	if leaf, ok := m.fileLeaves[path]; ok {
		return leaf
	}
	return -1
}

// matchFileLeaves maps reader paths to the file leaves they read: the closest match wins, and matches that tie read nothing.
func (m *columnSchemaMapping) matchFileLeaves(requested *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, caseInsensitive bool) {
	type candidate struct {
		leaf  int
		match pathMatch
	}
	file := fileSchema()
	resolver := newColumnResolver(requested, fileSchema, caseInsensitive, m.internalFirst)
	best := make(map[string]candidate, len(file.ValueColumns))
	m.tiedLeaves = make(map[string][]int)
	m.leafPaths = make([][]*parquet.SchemaElement, 0, len(file.ValueColumns))
	// The file's own names keep apart siblings such as foo and Foo, which share one internal path.
	for i, elements := range schemaLeafPaths(file.SchemaElements) {
		elements = slices.Clone(elements)
		m.leafPaths = append(m.leafPaths, elements)
		readerPath, match := resolver.resolve(elementNames(elements))
		if match == matchNone {
			continue
		}
		switch prev, found := best[readerPath]; {
		case !found || match < prev.match:
			best[readerPath] = candidate{leaf: i, match: match}
			delete(m.tiedLeaves, readerPath)
		case match == prev.match:
			if len(m.tiedLeaves[readerPath]) == 0 {
				m.tiedLeaves[readerPath] = []int{prev.leaf}
			}
			m.tiedLeaves[readerPath] = append(m.tiedLeaves[readerPath], i)
		}
	}
	m.fileLeaves = make(map[string]int, len(best))
	for readerPath, c := range best {
		if _, tied := m.tiedLeaves[readerPath]; !tied {
			m.fileLeaves[readerPath] = c.leaf
		}
	}
}

// foldedLeaves returns the file leaves whose paths equal path's external path when case is ignored.
func (m *columnSchemaMapping) foldedLeaves(requested *schema.SchemaHandler, path string) []int {
	want := strings.ToLower(common.PathToStr(common.StrToPath(requested.InPathToExPath[path])[1:]))
	var leaves []int
	for i, elements := range m.leafPaths {
		if strings.ToLower(common.PathToStr(elementNames(elements))) == want {
			leaves = append(leaves, i)
		}
	}
	return leaves
}

// leafNames joins the dotted file paths of leaves.
func (m *columnSchemaMapping) leafNames(leaves []int) string {
	names := make([]string, len(leaves))
	for i, leaf := range leaves {
		names[i] = columnpath.Format(elementNames(m.leafPaths[leaf]))
	}
	return strings.Join(names, ", ")
}

func elementNames(elements []*parquet.SchemaElement) []string {
	names := make([]string, len(elements))
	for i, element := range elements {
		names[i] = element.GetName()
	}
	return names
}

// locateChunk returns the position of file leaf leaf's chunk, or -1; without a file schema it matches stored paths instead.
func locateChunk(chunks []*parquet.ColumnChunk, rowGroup int64, file *schema.SchemaHandler, leaf int, matches func(path []string) bool) (int, error) {
	if file == nil {
		for i, chunk := range chunks {
			if chunk != nil && chunk.MetaData != nil && matches(chunk.MetaData.GetPathInSchema()) {
				return i, nil
			}
		}
		return -1, nil
	}
	// Chunks follow the file's leaf order, so a corrupt stored path still finds its chunk.
	if len(chunks) != len(file.ValueColumns) {
		return -1, fmt.Errorf("row group %d has %d column chunks for %d leaf columns", rowGroup, len(chunks), len(file.ValueColumns))
	}
	if leaf < 0 {
		return -1, nil
	}
	if chunks[leaf] == nil || chunks[leaf].MetaData == nil {
		return -1, fmt.Errorf("row group %d column chunk %d has no metadata", rowGroup, leaf)
	}
	return leaf, nil
}

func (cbt *ColumnBufferType) validateStandaloneColumn() error {
	requested, path := cbt.SchemaHandler, cbt.PathStr
	index, ok := requested.MapIndex[path]
	if !ok || len(cbt.Footer.RowGroups) == 0 || len(cbt.Footer.Schema) == 0 || cbt.Footer.Schema[0] == nil {
		return nil
	}
	ordinal, err := cbt.chunkIndex(0)
	if err != nil {
		return fmt.Errorf("column %s: %w", columnDisplayName(requested, path), err)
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
