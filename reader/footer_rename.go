package reader

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
)

// InternalFooter returns a copy of Footer in internal Go names, or an error if those names would be ambiguous.
func (pr *ParquetReader) InternalFooter() (*parquet.FileMetaData, error) {
	if pr == nil || pr.Footer == nil {
		return nil, nil
	}
	footer, err := cloneFileMetaData(pr.Footer)
	if err != nil {
		return nil, fmt.Errorf("clone footer: %w", err)
	}
	if err := renameFooterSchema(pr.SchemaHandler, pr.fileSchemaHandler, footer, pr.caseInsensitive); err != nil {
		return nil, fmt.Errorf("convert footer names: %w", err)
	}
	return footer, nil
}

// RenameSchema converts Footer in place to internal Go names, leaving it unchanged where InternalFooter fails.
//
// Deprecated: use InternalFooter, which leaves Footer unchanged.
func (pr *ParquetReader) RenameSchema() {
	if pr == nil {
		return
	}
	_ = renameFooterSchema(pr.SchemaHandler, pr.fileSchemaHandler, pr.Footer, pr.caseInsensitive)
}

func cloneFileMetaData(footer *parquet.FileMetaData) (*parquet.FileMetaData, error) {
	if footer == nil {
		return nil, nil
	}
	ts := thrift.NewTSerializer()
	ts.Protocol = thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{}).GetProtocol(ts.Transport)
	buf, err := ts.Write(context.Background(), footer)
	if err != nil {
		return nil, fmt.Errorf("encode file metadata: %w", err)
	}
	return readFileMetaDataFromBytes(context.Background(), buf)
}

// renameFooterSchema converts footer names to the internal names of sh, leaving footer unchanged on error.
func renameFooterSchema(sh *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, footer *parquet.FileMetaData, caseInsensitive bool) error {
	if sh == nil || len(sh.Infos) == 0 || sh.Infos[0] == nil || footer == nil || len(footer.Schema) == 0 {
		return nil
	}
	// The file schema keeps the file's own names however often footer is renamed.
	fileSH := fileSchema()
	if fileSH == nil || len(fileSH.SchemaElements) != len(footer.Schema) {
		return errors.New("footer schema is malformed")
	}
	names, leafPaths, err := internalSchemaNames(sh, fileSH, caseInsensitive)
	if err != nil {
		return err
	}
	// Chunks follow schema leaf order, so they match by position: their paths may already be converted.
	for i, rowGroup := range footer.RowGroups {
		if rowGroup != nil && len(rowGroup.Columns) != len(leafPaths) {
			return fmt.Errorf("row group %d has %d column chunks for %d leaf columns", i, len(rowGroup.Columns), len(leafPaths))
		}
	}
	for i, element := range footer.Schema {
		if element != nil {
			element.Name = names[i]
		}
	}
	for _, rowGroup := range footer.RowGroups {
		if rowGroup == nil {
			continue
		}
		for i, chunk := range rowGroup.Columns {
			if chunk != nil && chunk.MetaData != nil {
				chunk.MetaData.PathInSchema = slices.Clone(leafPaths[i])
			}
		}
	}
	return nil
}

// internalSchemaNames returns the internal name of each file schema element and each leaf's path in those names.
func internalSchemaNames(sh, fileSH *schema.SchemaHandler, caseInsensitive bool) ([]string, [][]string, error) {
	elements := fileSH.SchemaElements
	parents, err := schemaParents(elements)
	if err != nil {
		return nil, nil, err
	}
	resolve := footerPathResolver(sh, fileSH, caseInsensitive)
	names := make([]string, len(elements))
	matched := make([]bool, len(elements))
	exPaths := make([][]string, len(elements))
	for i := 1; i < len(elements); i++ {
		// Built from own names, as file siblings foo and Foo share one internal path in fileSH.
		exPaths[i] = append(slices.Clone(exPaths[parents[i]]), elements[i].Name)
		if elements[i].GetNumChildren() > 0 {
			continue
		}
		inPath, ok := resolve(exPaths[i])
		if !ok {
			continue
		}
		// Leaves name their groups, as a group matched alone may fold onto another group.
		inNames := common.StrToPath(inPath)
		for j, k := i, len(inNames)-1; j > 0 && k > 0; j, k = parents[j], k-1 {
			if matched[j] && names[j] != inNames[k] {
				return nil, nil, fmt.Errorf("column %s matches both %q and %q", columnpath.Format(exPaths[j]), names[j], inNames[k])
			}
			names[j], matched[j] = inNames[k], true
		}
	}

	type sibling struct {
		parent int
		name   string
	}
	used := make(map[sibling]bool, len(elements))
	inPaths := make([][]string, len(elements))
	var leafPaths [][]string
	names[0] = sh.Infos[0].InName
	for i := 1; i < len(elements); i++ {
		if !matched[i] {
			names[i] = elements[i].Name
		}
		if used[sibling{parents[i], names[i]}] {
			return nil, nil, fmt.Errorf("column %s would share internal name %q with a sibling", columnpath.Format(exPaths[i]), names[i])
		}
		used[sibling{parents[i], names[i]}] = true
		inPaths[i] = append(slices.Clone(inPaths[parents[i]]), names[i])
		if elements[i].GetNumChildren() == 0 {
			leafPaths = append(leafPaths, inPaths[i])
		}
	}
	return names, leafPaths, nil
}

// schemaParents returns the index of each schema element's parent, with -1 for the root.
func schemaParents(elements []*parquet.SchemaElement) ([]int, error) {
	type group struct {
		index     int
		remaining int32
	}
	parents := make([]int, len(elements))
	parents[0] = -1
	stack := []group{{index: 0, remaining: elements[0].GetNumChildren()}}
	for i := 1; i < len(elements); i++ {
		for len(stack) > 0 && stack[len(stack)-1].remaining == 0 {
			stack = stack[:len(stack)-1]
		}
		if len(stack) == 0 {
			return nil, fmt.Errorf("schema element %d is outside the root", i)
		}
		parents[i] = stack[len(stack)-1].index
		stack[len(stack)-1].remaining--
		if n := elements[i].GetNumChildren(); n > 0 {
			stack = append(stack, group{index: i, remaining: n})
		}
	}
	return parents, nil
}

// Markers stand in for a LIST's wrapper and element names, which writers choose freely.
const (
	listWrapperMarker = "\x00list"
	listElementMarker = "\x00element"
)

// footerPathResolver maps a rootless file path to the reader's internal path, reporting whether it matched.
func footerPathResolver(sh, fileSH *schema.SchemaHandler, caseInsensitive bool) func([]string) (string, bool) {
	exPaths, listPaths := newPathLookup(caseInsensitive), newPathLookup(caseInsensitive)
	// Only leaves are indexed, so a file leaf never takes a reader group's name.
	for _, inPath := range sh.ValueColumns {
		exPaths.add(sh.InPathToExPath[inPath], inPath)
		listPaths.add(readerListKey(sh, inPath), inPath)
	}
	rootExName := sh.GetRootExName()
	return func(path []string) (string, bool) {
		inPath, settled := exPaths.find(common.PathToStr(append([]string{rootExName}, path...)))
		if !settled {
			inPath, _ = listPaths.find(common.PathToStr(append([]string{rootExName}, fileListPath(fileSH, path)...)))
		}
		return inPath, inPath != ""
	}
}

// pathLookup matches a key exactly, then case-folded when no exact key exists.
type pathLookup struct {
	// "" marks a key that several paths share, so map order never picks one.
	exact, folded map[string]string
}

func newPathLookup(caseInsensitive bool) pathLookup {
	lookup := pathLookup{exact: make(map[string]string)}
	if caseInsensitive {
		lookup.folded = make(map[string]string)
	}
	return lookup
}

func (l pathLookup) add(key, inPath string) {
	addUniquePath(l.exact, key, inPath)
	if l.folded != nil {
		addUniquePath(l.folded, strings.ToLower(key), inPath)
	}
}

// find returns the path for key, "" when none or several match, and whether any did.
func (l pathLookup) find(key string) (string, bool) {
	if inPath, ok := l.exact[key]; ok {
		return inPath, true
	}
	if l.folded == nil {
		return "", false
	}
	inPath, ok := l.folded[strings.ToLower(key)]
	return inPath, ok
}

// addUniquePath maps key to inPath, or to "" once another path shares key.
func addUniquePath(paths map[string]string, key, inPath string) {
	if prev, ok := paths[key]; ok && prev != inPath {
		inPath = ""
	}
	paths[key] = inPath
}

// readerListKey returns the external path of inPath with each LIST's wrapper and element names as markers.
func readerListKey(sh *schema.SchemaHandler, inPath string) string {
	in, ex := common.StrToPath(inPath), common.StrToPath(sh.InPathToExPath[inPath])
	for k := 0; k+2 < min(len(in), len(ex)); k++ {
		if _, ok := listElementInPath(sh, common.PathToStr(in[:k+1])); ok {
			ex[k+1], ex[k+2] = listWrapperMarker, listElementMarker
			k++ // the element may itself be a LIST
		}
	}
	return common.PathToStr(ex)
}

// fileListPath returns path with each file LIST's wrapper and element names as markers.
func fileListPath(fileSH *schema.SchemaHandler, path []string) []string {
	path = slices.Clone(path)
	exPath := fileSH.GetRootExName()
	for k := 0; k+1 < len(path); k++ {
		exPath += common.ParGoPathDelimiter + path[k]
		if isFileListWrapper(&schemaPaths{sh: fileSH}, exPath, false) {
			exPath += common.ParGoPathDelimiter + path[k+1]
			path[k], path[k+1] = listWrapperMarker, listElementMarker
			k++
		}
	}
	return path
}
