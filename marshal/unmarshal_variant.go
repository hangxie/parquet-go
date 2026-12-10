package marshal

import (
	"fmt"
	"reflect"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/types"
)

func processVariantReconstruction(variantReconstructors map[string]*variantReconstructor, root reflect.Value, prefixPath string, tableBgn, tableEnd map[string]int, sliceRecords map[any]*SliceRecord) error {
	for variantPath, reconstructor := range variantReconstructors {
		rowLevels := variantDefinitionLevels(reconstructor, tableBgn, tableEnd)
		if len(rowLevels) == 0 {
			continue
		}
		path := common.StrToPath(variantPath)
		ctx, err := buildTableContext(path, reconstructor.SchemaHandler)
		if err != nil {
			return err
		}
		last := len(path) - 1
		expandRootForVariants(root, len(rowLevels), sliceRecords)
		prefixIndex := common.PathStrIndex(prefixPath)

		for rowIdx, dl := range rowLevels {
			if dl < ctx.definitionLevels[last] {
				handled, err := leaveVariantAbsent(root, path, ctx.definitionLevels, dl, prefixIndex, rowIdx, sliceRecords)
				if err != nil {
					return fmt.Errorf("set variant at %s row %d: %w", columnpath.FromInternal(reconstructor.SchemaHandler.InPathToExPath, variantPath), rowIdx, err)
				}
				if handled {
					continue
				}
			}
			variant, err := reconstructor.Reconstruct(rowIdx, tableBgn, tableEnd)
			if err != nil {
				return fmt.Errorf("reconstruct variant at %s row %d: %w", columnpath.FromInternal(reconstructor.SchemaHandler.InPathToExPath, variantPath), rowIdx, err)
			}
			if err := setVariantValue(root, path, prefixIndex, variant, rowIdx, sliceRecords); err != nil {
				return fmt.Errorf("set variant at %s row %d: %w", columnpath.FromInternal(reconstructor.SchemaHandler.InPathToExPath, variantPath), rowIdx, err)
			}
		}
	}
	return nil
}

// leaveVariantAbsent allocates present parents and keeps an absent pointer nil.
func leaveVariantAbsent(root reflect.Value, path []string, pathLevels []int32, dl int32, prefixIndex, rowIdx int, sliceRecords map[any]*SliceRecord) (bool, error) {
	i := 0
	// The caller checked that the leaf level exceeds dl, so at least one field is absent.
	for pathLevels[i] <= dl {
		i++
	}
	target, err := navigateToVariantTarget(root, path[:i+1], prefixIndex, types.Variant{}, rowIdx, sliceRecords)
	if err != nil {
		return false, fmt.Errorf("navigate variant target: %w", err)
	}
	if i < len(path)-1 || isVariantPointer(target) || target.Kind() == reflect.Interface {
		target.SetZero()
		return true, nil
	}
	// A non-pointer types.Variant retains its encoded representation of null.
	return false, nil
}

func variantDefinitionLevels(reconstructor *variantReconstructor, tableBgn, tableEnd map[string]int) []int32 {
	if reconstructor.MetadataTable == nil {
		return nil
	}
	metaPath := common.PathToStr(reconstructor.MetadataTable.Path)
	metaBgn, metaEnd := tableBgn[metaPath], tableEnd[metaPath]
	if metaBgn < 0 || metaEnd <= metaBgn {
		return nil
	}
	return reconstructor.MetadataTable.DefinitionLevels[metaBgn:metaEnd]
}

func expandRootForVariants(root reflect.Value, numRows int, sliceRecords map[any]*SliceRecord) {
	if sliceRec, ok := sliceRecords[valueIdentity(root)]; ok && len(sliceRec.Values) >= numRows {
		return
	}
	if root.Kind() == reflect.Slice && root.Len() < numRows {
		newSlice := reflect.MakeSlice(root.Type(), numRows, numRows)
		reflect.Copy(newSlice, root)
		root.Set(newSlice)
	}
}

func isVariantNull(variant types.Variant) bool {
	return len(variant.Value) == 0 || (len(variant.Value) == 1 && variant.Value[0] == 0 && len(variant.Metadata) == 0)
}

func setDecodedOrFallback(target reflect.Value, variant types.Variant) error {
	value := reflect.Zero(target.Type())
	if decoded, err := types.ConvertVariantValue(variant); err != nil {
		value = reflect.ValueOf(variant)
	} else if decoded != nil {
		value = reflect.ValueOf(decoded)
	}
	// An interface with methods takes only a value that has them, which decoded values do not.
	if !value.Type().AssignableTo(target.Type()) {
		return fmt.Errorf("VARIANT value of type %v does not implement %v", value.Type(), target.Type())
	}
	target.Set(value)
	return nil
}

var variantType = reflect.TypeOf(types.Variant{})

func assignVariantDirect(po reflect.Value, variant types.Variant) error {
	if isVariantNull(variant) && po.Kind() == reflect.Interface {
		po.Set(reflect.Zero(po.Type()))
		return nil
	}
	if po.Kind() == reflect.Interface && po.Type() != variantType {
		return setDecodedOrFallback(po, variant)
	}
	po.Set(reflect.ValueOf(variant))
	return nil
}

func assignVariantPtr(po reflect.Value, variant types.Variant) error {
	if isVariantNull(variant) {
		po.Set(reflect.Zero(po.Type()))
		return nil
	}
	if po.IsNil() {
		po.Set(reflect.New(po.Type().Elem()))
	}
	if po.Type().Elem().Kind() == reflect.Interface && po.Type().Elem() != variantType {
		return setDecodedOrFallback(po.Elem(), variant)
	}
	po.Elem().Set(reflect.ValueOf(variant))
	return nil
}

func isVariantPointer(target reflect.Value) bool {
	return target.Kind() == reflect.Pointer && (target.Type().Elem() == variantType || target.Type().Elem().Kind() == reflect.Interface)
}

func assignVariantToTarget(po reflect.Value, variant types.Variant) error {
	if po.Type() == variantType || po.Kind() == reflect.Interface {
		return assignVariantDirect(po, variant)
	}
	if isVariantPointer(po) {
		return assignVariantPtr(po, variant)
	}
	return fmt.Errorf("could not set variant value at path end")
}

func variantSliceRow(rows reflect.Value, rowIdx, pathIndex int, sliceRecords map[any]*SliceRecord) (reflect.Value, error) {
	if rows.Type().Elem().Kind() == reflect.Uint8 {
		return rows, fmt.Errorf("unexpected []byte at path index %d", pathIndex)
	}
	if rec := sliceRecords[valueIdentity(rows)]; rec != nil && rowIdx < len(rec.Values) {
		return rec.Values[rowIdx], nil
	}
	if rowIdx < rows.Len() {
		return rows.Index(rowIdx), nil
	}
	return rows, fmt.Errorf("row index %d out of bounds for slice at path index %d", rowIdx, pathIndex)
}

func navigateToVariantTarget(root reflect.Value, path []string, prefixIndex int, variant types.Variant, rowIdx int, sliceRecords map[any]*SliceRecord) (reflect.Value, error) {
	// A direct projection has no fields left to traverse, but still needs its row.
	if prefixIndex >= len(path) && root.Kind() == reflect.Slice {
		return variantSliceRow(root, rowIdx, prefixIndex, sliceRecords)
	}
	po := root
	for i := prefixIndex; i < len(path); i++ {
		if !po.IsValid() {
			return po, fmt.Errorf("invalid reflect value at path index %d", i)
		}

		switch po.Kind() {
		case reflect.Pointer:
			if po.IsNil() {
				po.Set(reflect.New(po.Type().Elem()))
			}
			po = po.Elem()
			i--
			continue

		case reflect.Slice:
			row, err := variantSliceRow(po, rowIdx, i, sliceRecords)
			if err != nil {
				return po, err
			}
			po = row
			i--
			continue

		case reflect.Struct:
			field := po.FieldByName(path[i])
			if !field.IsValid() {
				return po, fmt.Errorf("field %q not found at path index %d", path[i], i)
			}
			po = field

		case reflect.Interface:
			if po.IsNil() {
				if i == len(path)-1 {
					// The VARIANT goes into this interface whole, so the interface must take a types.Variant.
					if !variantType.AssignableTo(po.Type()) {
						return po, fmt.Errorf("VARIANT value of type %v does not implement %v at path index %d", variantType, po.Type(), i)
					}
					po.Set(reflect.ValueOf(variant))
					return po, nil
				}
				return po, fmt.Errorf("cannot navigate through nil interface at path index %d", i)
			}
			po = po.Elem()
			i--
			continue

		default:
			return po, fmt.Errorf("unexpected kind %v at path index %d", po.Kind(), i)
		}
	}
	return po, nil
}

// setVariantValue navigates the struct path and sets a variant value at the specified location.
func setVariantValue(root reflect.Value, path []string, prefixIndex int, variant types.Variant, rowIdx int, sliceRecords map[any]*SliceRecord) error {
	po, err := navigateToVariantTarget(root, path, prefixIndex, variant, rowIdx, sliceRecords)
	if err != nil {
		return fmt.Errorf("navigate variant target: %w", err)
	}

	return assignVariantToTarget(po, variant)
}
