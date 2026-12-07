package marshal

import (
	"fmt"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
)

// Marshal function for CSV like data
func MarshalCSV(records []any, schemaHandler *schema.SchemaHandler) (*map[string]*layout.Table, error) {
	res := make(map[string]*layout.Table)
	if ln := len(records); ln <= 0 {
		return &res, nil
	}

	// Infos contains root node
	fieldCount := len(schemaHandler.Infos) - 1
	for i := range fieldCount {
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

		table.RepetitionType = parquet.FieldRepetitionType_OPTIONAL
		table.Schema = schemaHandler.SchemaElements[schemaHandler.MapIndex[pathStr]]
		table.Info = schemaHandler.Infos[i+1]
		// Pre-allocate these arrays for efficiency
		table.Values = make([]any, 0, len(records))
		table.RepetitionLevels = make([]int32, 0, len(records))
		table.DefinitionLevels = make([]int32, 0, len(records))

		for j := range records {
			row := records[j].([]any)
			if len(row) < fieldCount {
				return nil, fmt.Errorf("row %d has less than %d fields", j, fieldCount)
			}
			rec := row[i]
			if lt := table.Schema.LogicalType; lt != nil && lt.UNKNOWN != nil && rec != nil {
				return nil, unknownColumnError(schemaHandler, pathStr)
			}
			// Byte-backed columns are carried as strings everywhere past this point.
			if b, ok := rec.([]byte); ok && isByteBacked(table.Schema.GetType()) {
				rec = string(b)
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

func isByteBacked(t parquet.Type) bool {
	return t == parquet.Type_BYTE_ARRAY || t == parquet.Type_FIXED_LEN_BYTE_ARRAY || t == parquet.Type_INT96
}
