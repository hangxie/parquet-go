package reader

import (
	"strings"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
)

// schemaRootInName reports the root element's internal name and whether a root exists.
func schemaRootInName(sh *schema.SchemaHandler) (string, bool) {
	// parquet-mr names the root "", so presence is reported separately: treating
	// "" as "no root" drops the root prefix and no column ever matches.
	if sh == nil || len(sh.Infos) == 0 || sh.Infos[0] == nil {
		return "", false
	}
	return sh.Infos[0].InName, true
}

// schemaRootExName reports the root element's external name and whether a root exists.
func schemaRootExName(sh *schema.SchemaHandler) (string, bool) {
	if sh == nil || len(sh.Infos) == 0 || sh.Infos[0] == nil {
		return "", false
	}
	return sh.Infos[0].ExName, true
}

// schemaPaths finds a schema's internal paths by external path, indexing them by lower case on first use.
type schemaPaths struct {
	sh *schema.SchemaHandler
	// folded and foldedLeaves map lower-case external paths to internal paths; "" marks one that several share.
	folded, foldedLeaves map[string]string
}

// lookup returns the internal path of exPath, or with caseInsensitive the one that exPath names when case is ignored.
func (p *schemaPaths) lookup(exPath string, caseInsensitive bool) (string, bool) {
	if p.sh == nil || p.sh.ExPathToInPath == nil {
		return "", false
	}
	if inPath, ok := p.sh.ExPathToInPath[exPath]; ok {
		return inPath, true
	}
	if !caseInsensitive {
		return "", false
	}
	return p.lookupFolded(exPath, false)
}

// lookupFolded returns the internal path, of a leaf with leavesOnly, that exPath names when case is ignored, if exactly one does.
func (p *schemaPaths) lookupFolded(exPath string, leavesOnly bool) (string, bool) {
	if p.folded == nil {
		p.folded = make(map[string]string, len(p.sh.ExPathToInPath))
		p.foldedLeaves = make(map[string]string, len(p.sh.ExPathToInPath))
		for ex, in := range p.sh.ExPathToInPath {
			lower := strings.ToLower(ex)
			addUniquePath(p.folded, lower, in)
			if !isGroupPath(p.sh, in) {
				addUniquePath(p.foldedLeaves, lower, in)
			}
		}
	}
	index := p.folded
	if leavesOnly {
		index = p.foldedLeaves
	}
	inPath := index[strings.ToLower(exPath)]
	return inPath, inPath != ""
}

// isGroupPath reports whether inPath names a group in sh.
func isGroupPath(sh *schema.SchemaHandler, inPath string) bool {
	idx, ok := sh.MapIndex[inPath]
	return ok && idx >= 0 && int(idx) < len(sh.SchemaElements) && sh.SchemaElements[idx] != nil && sh.SchemaElements[idx].GetNumChildren() > 0
}

// pathMatch ranks how a footer path matched a reader leaf, closest first.
type pathMatch int

const (
	matchPrimary   pathMatch = iota // the exact name tried first: the tag name, or the Go name when those come first
	matchSecondary                  // the other exact name
	matchLoose                      // case-folded, or a LIST under other wrapper names
	matchNone
)

// columnPathToInPath maps a footer column path to sh, trying internal names first as a footer
// renamed by RenameSchema stores them; fileSchema, when set, lets LIST wrappers match under other names.
func columnPathToInPath(sh *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, path []string, caseInsensitive bool) string {
	inPath, _ := newColumnResolver(sh, fileSchema, caseInsensitive, true).resolve(path)
	return inPath
}

// columnResolver maps rootless footer column paths to a reader schema.
type columnResolver struct {
	reader, file    schemaPaths // file is filled on first use
	fileSchema      func() *schema.SchemaHandler
	caseInsensitive bool
	internalFirst   bool
}

func newColumnResolver(sh *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, caseInsensitive, internalFirst bool) *columnResolver {
	return &columnResolver{reader: schemaPaths{sh: sh}, fileSchema: fileSchema, caseInsensitive: caseInsensitive, internalFirst: internalFirst}
}

// resolve maps path to the reader schema and says how it matched; with no match it returns the path under the reader's internal root.
func (r *columnResolver) resolve(path []string) (string, pathMatch) {
	sh := r.reader.sh
	rootInName, ok := schemaRootInName(sh)
	if !ok {
		return common.PathToStr(path), matchPrimary
	}
	// The root is known to exist by now, and "" is still a name to build a path from.
	rootExName, _ := schemaRootExName(sh)
	inPath := common.PathToStr(append([]string{rootInName}, path...))
	exPath := common.PathToStr(append([]string{rootExName}, path...))

	// A footer column path names a leaf, so no step may match it to a reader group.
	_, internal := sh.MapIndex[inPath]
	internal = internal && !isGroupPath(sh, inPath)
	external, ok := sh.ExPathToInPath[exPath]
	ok = ok && !isGroupPath(sh, external)
	switch {
	case r.internalFirst && internal:
		return inPath, matchPrimary
	case ok && r.internalFirst:
		return external, matchSecondary
	case ok:
		return external, matchPrimary
	case internal:
		return inPath, matchSecondary
	}
	if r.caseInsensitive {
		if mappedPath, ok := r.reader.lookupFolded(exPath, true); ok {
			return mappedPath, matchLoose
		}
	}
	if mappedPath, ok := r.listAlias(rootInName, rootExName, path); ok && !isGroupPath(sh, mappedPath) {
		return mappedPath, matchLoose
	}
	return inPath, matchNone
}

// listAlias resolves path while letting a reader LIST match a file LIST with other wrapper names.
func (r *columnResolver) listAlias(rootInName, rootExName string, path []string) (string, bool) {
	if r.file.sh == nil && r.fileSchema != nil {
		r.file.sh = r.fileSchema()
	}
	sh, fileSH := r.reader.sh, r.file.sh
	if sh.MapIndex == nil || sh.InPathToExPath == nil || fileSH == nil || fileSH.ExPathToInPath == nil {
		return "", false
	}
	inPath, exPath := rootInName, rootExName
	fileExPath := fileSH.GetRootExName()
	for i := 0; i < len(path); i++ {
		fileExPath += common.ParGoPathDelimiter + path[i]
		// Both sides must be a three-level LIST: a legacy file group that is the
		// element itself must not have its struct layer skipped.
		if listInPath, ok := listElementInPath(sh, inPath); ok && i+1 < len(path) && isFileListWrapper(&r.file, fileExPath, r.caseInsensitive) {
			inPath, exPath = listInPath, sh.InPathToExPath[listInPath]
			i++
			fileExPath += common.ParGoPathDelimiter + path[i]
			continue
		}
		next, ok := r.reader.lookup(exPath+common.ParGoPathDelimiter+path[i], r.caseInsensitive)
		if !ok {
			return "", false
		}
		inPath, exPath = next, sh.InPathToExPath[next]
	}
	return inPath, true
}

// isFileListWrapper reports whether the file element at exPath is a LIST's repeated wrapper.
func isFileListWrapper(file *schemaPaths, exPath string, caseInsensitive bool) bool {
	inPath, ok := file.lookup(exPath, caseInsensitive)
	return ok && file.sh.IsListWrapper(file.sh.MapIndex[inPath])
}

// listElementInPath returns the element path of the LIST group at inPath, if it is one.
func listElementInPath(sh *schema.SchemaHandler, inPath string) (string, bool) {
	idx, ok := sh.MapIndex[inPath]
	if !ok || int(idx) >= len(sh.SchemaElements) || sh.SchemaElements[idx] == nil {
		return "", false
	}
	// converted_type is optional, so a LIST may carry only the logical annotation.
	if elem := sh.SchemaElements[idx]; elem.GetConvertedType() != parquet.ConvertedType_LIST && (elem.LogicalType == nil || !elem.LogicalType.IsSetLIST()) {
		return "", false
	}
	elementPath := common.PathToStr([]string{inPath, "List", "Element"})
	if _, ok := sh.MapIndex[elementPath]; !ok {
		return "", false
	}
	return elementPath, true
}

// columnMetaDataForRead returns a copy of meta whose path is inPath without its root, as pages decode by that path.
func columnMetaDataForRead(meta *parquet.ColumnMetaData, inPath string) *parquet.ColumnMetaData {
	if meta == nil {
		return nil
	}
	metaCopy := *meta
	metaCopy.PathInSchema = common.StrToPath(inPath)[1:]
	return &metaCopy
}
