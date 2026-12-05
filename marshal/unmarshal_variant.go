package marshal

import (
	"fmt"
	"reflect"
	"slices"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/types"
)

func processVariantReconstruction(variantReconstructors map[string]*variantReconstructor, root reflect.Value, prefixPath string, tableBgn, tableEnd map[string]int, sliceRecords map[any]*SliceRecord) error {
	for variantPath, reconstructor := range variantReconstructors {
		levels := variantRowDefinitionLevels(reconstructor, tableBgn, tableEnd)
		expandRootForVariants(root, len(levels), sliceRecords)
		path := common.StrToPath(variantPath)
		ancestors, err := buildTableContext(path[:len(path)-1], reconstructor.SchemaHandler)
		if err != nil {
			return err
		}
		prefixIndex := common.PathStrIndex(prefixPath)

		for rowIdx, dl := range levels {
			// Navigate only as far as the first absent group so its parent can still be present.
			end := len(path)
			for i, level := range ancestors.definitionLevels {
				if dl < level {
					end = i + 1
					break
				}
			}
			if end < len(path) {
				if _, err := navigateToVariantTarget(root, path[:end], prefixIndex, types.Variant{}, rowIdx, sliceRecords); err != nil {
					return err
				}
				continue
			}
			variant, err := reconstructor.Reconstruct(rowIdx, tableBgn, tableEnd)
			if err != nil {
				return fmt.Errorf("reconstruct variant at %s row %d: %w", variantPath, rowIdx, err)
			}
			if err := setVariantValue(root, path, prefixIndex, variant, rowIdx, sliceRecords); err != nil {
				return fmt.Errorf("set variant at %s row %d: %w", variantPath, rowIdx, err)
			}
		}
	}
	return nil
}

func variantRowDefinitionLevels(reconstructor *variantReconstructor, tableBgn, tableEnd map[string]int) []int32 {
	if reconstructor.MetadataTable == nil {
		return nil
	}
	metaPath := common.PathToStr(reconstructor.MetadataTable.Path)
	metaBgn, metaEnd := tableBgn[metaPath], tableEnd[metaPath]
	if metaBgn < 0 || metaEnd <= metaBgn {
		return nil
	}
	table := reconstructor.MetadataTable
	if !slices.ContainsFunc(table.RepetitionLevels[metaBgn:metaEnd], func(rl int32) bool { return rl != 0 }) {
		return table.DefinitionLevels[metaBgn:metaEnd]
	}
	levels := make([]int32, 0, metaEnd-metaBgn)
	for i := metaBgn; i < metaEnd; i++ {
		if table.RepetitionLevels[i] == 0 {
			levels = append(levels, table.DefinitionLevels[i])
		}
	}
	return levels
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

func setDecodedOrFallback(target reflect.Value, variant types.Variant) {
	decoded, err := types.ConvertVariantValue(variant)
	if err != nil {
		target.Set(reflect.ValueOf(variant))
	} else if decoded != nil {
		target.Set(reflect.ValueOf(decoded))
	} else {
		target.Set(reflect.Zero(target.Type()))
	}
}

var variantType = reflect.TypeOf(types.Variant{})

func assignVariantDirect(po reflect.Value, variant types.Variant) error {
	if isVariantNull(variant) && po.Kind() == reflect.Interface {
		po.Set(reflect.Zero(po.Type()))
		return nil
	}
	if po.Kind() == reflect.Interface && po.Type() != variantType {
		setDecodedOrFallback(po, variant)
		return nil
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
		setDecodedOrFallback(po.Elem(), variant)
		return nil
	}
	po.Elem().Set(reflect.ValueOf(variant))
	return nil
}

func assignVariantToTarget(po reflect.Value, variant types.Variant) error {
	if po.Type() == variantType || po.Kind() == reflect.Interface {
		return assignVariantDirect(po, variant)
	}
	if po.Kind() == reflect.Pointer && (po.Type().Elem() == variantType || po.Type().Elem().Kind() == reflect.Interface) {
		return assignVariantPtr(po, variant)
	}
	return fmt.Errorf("could not set variant value at path end")
}

func navigateToVariantTarget(root reflect.Value, path []string, prefixIndex int, variant types.Variant, rowIdx int, sliceRecords map[any]*SliceRecord) (reflect.Value, error) {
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
			if po.Type().Elem().Kind() == reflect.Uint8 {
				return po, fmt.Errorf("unexpected []byte at path index %d", i)
			}
			sliceRec, ok := sliceRecords[valueIdentity(po)]
			if ok && rowIdx < len(sliceRec.Values) {
				po = sliceRec.Values[rowIdx]
			} else if rowIdx < po.Len() {
				po = po.Index(rowIdx)
			} else {
				return po, fmt.Errorf("row index %d out of bounds for slice at path index %d", rowIdx, i)
			}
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
		return fmt.Errorf("navigate variant target %v: %w", path, err)
	}

	return assignVariantToTarget(po, variant)
}
