package marshal

import (
	"fmt"
	"strings"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/types"
)

// variantReconstructor handles the reconstruction of shredded VARIANT columns.
// It collects related tables (metadata, value, typed_value) and reconstructs full
// Variant values row by row.
type variantReconstructor struct {
	children         map[string]map[string][]*layout.Table
	elementLevel     int32                     // repetition level separating occurrences of the enclosing VARIANT
	Path             string                    // Path of the variant group
	Info             *schema.VariantSchemaInfo // Schema info for this variant
	MetadataTable    *layout.Table             // metadata column (always present)
	ValueTable       *layout.Table             // value column (may be nil if fully shredded)
	TypedValueTables []*layout.Table           // typed_value columns (legacy, kept for tests)
	tableMap         *map[string]*layout.Table // leaf columns beneath this VARIANT
	SchemaHandler    *schema.SchemaHandler     // Schema handler for path resolution
}

// newVariantReconstructor creates a reconstructor for a shredded variant column.
func newVariantReconstructor(
	path string,
	info *schema.VariantSchemaInfo,
	tableMap *map[string]*layout.Table,
	sh *schema.SchemaHandler,
) *variantReconstructor {
	leaves := make(map[string]*layout.Table)
	r := &variantReconstructor{
		Path:          path,
		Info:          info,
		SchemaHandler: sh,
		tableMap:      &leaves,
	}

	// Find metadata table
	metadataPath := sh.IndexMap[info.MetadataIdx]
	if table, ok := (*tableMap)[metadataPath]; ok {
		r.MetadataTable = table
	}

	// Find value table (may not exist in fully shredded variant)
	var valuePath string
	if info.ValueIdx >= 0 {
		valuePath = sh.IndexMap[info.ValueIdx]
		if table, ok := (*tableMap)[valuePath]; ok {
			r.ValueTable = table
		}
	}

	// Index only this VARIANT's leaves for recursive child lookups.
	for tableName, table := range *tableMap {
		relPath, ok := strings.CutPrefix(tableName, path+common.ParGoPathDelimiter)
		if !ok {
			continue
		}
		leaves[tableName] = table
		if tableName == metadataPath || tableName == valuePath {
			continue
		}
		if strings.EqualFold(relPath, "Metadata") || strings.EqualFold(relPath, "Value") {
			continue
		}

		r.TypedValueTables = append(r.TypedValueTables, table)
	}

	return r
}

// collectionTable reconstructs a logical column with one value per metadata occurrence.
func (r *variantReconstructor) collectionTable(begins, ends map[string]int) (*layout.Table, error) {
	meta := r.MetadataTable
	name := common.PathToStr(meta.Path)
	first, last := begins[name], ends[name]
	table := &layout.Table{
		Path:             common.StrToPath(r.Path),
		DefinitionLevels: meta.DefinitionLevels[first:last],
		RepetitionLevels: meta.RepetitionLevels[first:last],
		Values:           make([]any, last-first),
	}
	window := r.newElementWindow(r.Path, begins)
	for i, rl := range table.RepetitionLevels {
		if err := window.advance(rl, r.elementLevel, ends); err != nil {
			return nil, err
		}
		value, err := r.Reconstruct(0, window.start, window.stop)
		if err != nil {
			return nil, err
		}
		table.Values[i] = value
	}
	if err := window.finish(ends); err != nil {
		return nil, err
	}
	return table, nil
}

// getValueAtRow reads a row or a single enclosing VARIANT, collecting values repeated within it.
func (r *variantReconstructor) getValueAtRow(table *layout.Table, rowIdx int, tableBgn, tableEnd map[string]int) (any, error) {
	if table == nil {
		return nil, nil
	}

	tableName := common.PathToStr(table.Path)
	bgn, ok1 := tableBgn[tableName]
	end, ok2 := tableEnd[tableName]
	if !ok1 || !ok2 || bgn < 0 {
		return nil, nil
	}

	// Find the values for this row by scanning repetition levels
	currentRow := -1
	var values []any
	for i := bgn; i < end; i++ {
		if table.RepetitionLevels[i] <= r.elementLevel {
			currentRow++
		}
		if currentRow < rowIdx {
			continue
		}
		if currentRow > rowIdx {
			break
		}
		// Check definition level to see if value is present
		maxDL, err := r.SchemaHandler.MaxDefinitionLevel(table.Path)
		if err != nil {
			return nil, fmt.Errorf("max definition level for %v: %w", columnpath.FromInternal(r.SchemaHandler.InPathToExPath, common.PathToStr(table.Path)), err)
		}
		if table.DefinitionLevels[i] >= maxDL {
			values = append(values, table.Values[i])
		} else {
			values = append(values, nil)
		}
	}

	if len(values) == 0 {
		return nil, nil
	}

	// Check if the field is repeated in the schema
	maxRL, err := r.SchemaHandler.MaxRepetitionLevel(table.Path)
	if err != nil {
		return nil, fmt.Errorf("max repetition level for %v: %w", columnpath.FromInternal(r.SchemaHandler.InPathToExPath, common.PathToStr(table.Path)), err)
	}
	if maxRL > r.elementLevel {
		return values, nil
	}
	return values[0], nil
}

func (r *variantReconstructor) reconstructVariantGroup(
	pathPrefix string, rowIdx int, tableBgn, tableEnd map[string]int, metadata elementMetadata,
	childTables map[string][]*layout.Table, names variantChildNames,
) (any, error) {
	metadataValues, metadataSet, err := r.reconstructChildValues(pathPrefix, names.meta, rowIdx, tableBgn, tableEnd, nil)
	if err != nil {
		return nil, fmt.Errorf("variant %s metadata: %w", columnpath.FromInternal(r.SchemaHandler.InPathToExPath, pathPrefix), err)
	}
	valueValues, valueSet, err := r.reconstructChildValues(pathPrefix, names.value, rowIdx, tableBgn, tableEnd, nil)
	if err != nil {
		return nil, fmt.Errorf("variant %s value: %w", columnpath.FromInternal(r.SchemaHandler.InPathToExPath, pathPrefix), err)
	}

	typedMeta, err := metadataForElements(metadataValues, metadata)
	if err != nil {
		return nil, fmt.Errorf("variant %s: %w", columnpath.FromInternal(r.SchemaHandler.InPathToExPath, pathPrefix), err)
	}
	typedValueValues, typedValueSet, err := r.reconstructChildValues(pathPrefix, names.typed, rowIdx, tableBgn, tableEnd, typedMeta)
	if err != nil {
		return nil, fmt.Errorf("variant %s typed value: %w", columnpath.FromInternal(r.SchemaHandler.InPathToExPath, pathPrefix), err)
	}

	if !metadataSet && !valueSet && !typedValueSet {
		return nil, nil
	}

	maxLen := max(len(metadataValues), len(valueValues), len(typedValueValues))
	if maxLen == 0 {
		return nil, nil
	}

	isRepeated := (metadataSet && len(metadataValues) > 1) || (valueSet && len(valueValues) > 1) || (typedValueSet && len(typedValueValues) > 1)
	if !isRepeated && r.elementLevel == 0 {
		isRepeated, err = r.isChildTablesRepeated(childTables)
		if err != nil {
			return nil, fmt.Errorf("check child repeatedness: %w", err)
		}
	}

	results, err := buildVariantResults(maxLen, valueValues, typedValueValues, typedMeta)
	if err != nil {
		return nil, fmt.Errorf("build variant results: %w", err)
	}
	return variantResultsToAny(results, isRepeated)
}

// reconstructValue recursively builds a Go value from shredded columns.
func (r *variantReconstructor) reconstructValue(pathPrefix string, rowIdx int, tableBgn, tableEnd map[string]int, metadata elementMetadata) (any, error) {
	if table, ok := (*r.tableMap)[pathPrefix]; ok {
		return r.getValueAtRow(table, rowIdx, tableBgn, tableEnd)
	}

	childTables := r.findChildTables(pathPrefix)
	if len(childTables) == 0 {
		return nil, nil
	}

	if names, isVariant := findVariantChildNames(childTables); isVariant {
		return r.reconstructVariantGroup(pathPrefix, rowIdx, tableBgn, tableEnd, metadata, childTables, names)
	}

	if len(childTables) == 1 {
		for name := range childTables {
			if name == "Value" || name == "Typed_value" {
				return r.reconstructValue(pathPrefix+common.ParGoPathDelimiter+name, rowIdx, tableBgn, tableEnd, metadata)
			}
		}
	}

	idx, ok := r.SchemaHandler.MapIndex[pathPrefix]
	if ok && isListColumn(r.SchemaHandler.SchemaElements[idx]) {
		if r.elementLevel > 0 {
			return r.reconstructArray(pathPrefix, tableBgn, tableEnd, metadata)
		}
		return r.reconstructValue(pathPrefix+common.ParGoPathDelimiter+"List", rowIdx, tableBgn, tableEnd, metadata)
	}

	if strings.HasSuffix(pathPrefix, common.ParGoPathDelimiter+"List") {
		return r.reconstructValue(pathPrefix+common.ParGoPathDelimiter+"Element", rowIdx, tableBgn, tableEnd, metadata)
	}

	if strings.HasSuffix(pathPrefix, common.ParGoPathDelimiter+"Element") {
		return r.reconstructElementChildren(pathPrefix, rowIdx, tableBgn, tableEnd, metadata, childTables)
	}

	return r.reconstructMapChildren(pathPrefix, rowIdx, tableBgn, tableEnd, metadata, childTables)
}

// Reconstruct reconstructs a Variant value for the given row index.
func (r *variantReconstructor) Reconstruct(rowIdx int, tableBgn, tableEnd map[string]int) (types.Variant, error) {
	val, err := r.reconstructValue(r.Path, rowIdx, tableBgn, tableEnd, nil)
	if err != nil {
		return types.Variant{}, fmt.Errorf("reconstruct variant at %s row %d: %w", columnpath.FromInternal(r.SchemaHandler.InPathToExPath, r.Path), rowIdx, err)
	}
	if val == nil {
		// Return a NULL variant
		return types.Variant{
			Metadata: []byte{0x01, 0x00, 0x00},
			Value:    types.EncodeVariantNull(),
		}, nil
	}
	if v, ok := val.(types.Variant); ok {
		return v, nil
	}
	v, err := types.AnyToVariant(val)
	if err != nil {
		return types.Variant{}, fmt.Errorf("failed to encode reconstructed value at %s: %w", columnpath.FromInternal(r.SchemaHandler.InPathToExPath, r.Path), err)
	}
	return v, nil
}
