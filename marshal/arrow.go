package marshal

import (
	"fmt"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/schema"
)

// MarshalArrow accepts a slice of rows with which it creates a table object.
// We need to append row by row as opposed to the arrow go provided way of
// column by column since the wrapper ParquetWriter uses the number of rows
// to execute intermediate flush depending on the size of the objects,
// determined by row, which are currently written.
func MarshalArrow(records []any, schemaHandler *schema.SchemaHandler) (*map[string]*layout.Table, error) {
	res := make(map[string]*layout.Table)
	if ln := len(records); ln <= 0 {
		return &res, nil
	}
	for i := range len(records[0].([]any)) {
		pathStr := schemaHandler.GetRootInName() + common.ParGoPathDelimiter + schemaHandler.Infos[i+1].InName
		table := layout.NewEmptyTable()
		res[pathStr] = table
		table.Path = common.StrToPath(pathStr)

		var err error
		if table.MaxDefinitionLevel, err = schemaHandler.MaxDefinitionLevel(table.Path); err != nil {
			return nil, fmt.Errorf("max definition level for %s: %w", columnpath.FromInternal(schemaHandler.InPathToExPath, pathStr), err)
		}
		if table.MaxRepetitionLevel, err = schemaHandler.MaxRepetitionLevel(table.Path); err != nil {
			return nil, fmt.Errorf("max repetition level for %s: %w", columnpath.FromInternal(schemaHandler.InPathToExPath, pathStr), err)
		}

		table.Schema = schemaHandler.SchemaElements[schemaHandler.MapIndex[pathStr]]
		table.RepetitionType = *table.Schema.RepetitionType
		table.Info = schemaHandler.Infos[i+1]
		// Pre-allocate these arrays for efficiency.
		table.Values = make([]any, 0, len(records))
		table.RepetitionLevels = make([]int32, 0, len(records))
		table.DefinitionLevels = make([]int32, 0, len(records))

		for j := range records {
			rec := records[j].([]any)[i]
			if lt := table.Schema.LogicalType; lt != nil && lt.UNKNOWN != nil && rec != nil {
				return nil, unknownColumnError(schemaHandler, pathStr)
			}
			table.Values = append(table.Values, rec)

			table.RepetitionLevels = append(table.RepetitionLevels, 0)
			if rec == nil {
				table.DefinitionLevels = append(table.DefinitionLevels, 0)
			} else {
				table.DefinitionLevels = append(table.DefinitionLevels, table.MaxDefinitionLevel)
			}
		}
	}
	return &res, nil
}
