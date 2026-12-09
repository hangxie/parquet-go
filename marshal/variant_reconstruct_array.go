package marshal

import (
	"fmt"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/types"
)

// variantElementWindow tracks the physical range of one logical occurrence in each descendant column.
type variantElementWindow struct {
	r           *variantReconstructor
	start, stop map[string]int
}

func (r *variantReconstructor) newElementWindow(path string, begins map[string]int) variantElementWindow {
	w := variantElementWindow{r: r, start: make(map[string]int), stop: make(map[string]int)}
	for _, leaves := range r.findChildTables(path) {
		for _, leaf := range leaves {
			key := common.PathToStr(leaf.Path)
			w.stop[key] = begins[key]
		}
	}
	return w
}

func (w variantElementWindow) advance(rl, level int32, ends map[string]int) error {
	for path, begin := range w.stop {
		leaf := (*w.r.tableMap)[path]
		if begin >= ends[path] || leaf.RepetitionLevels[begin] != rl {
			return fmt.Errorf("misaligned VARIANT child %s at offset %d", columnpath.FromInternal(w.r.SchemaHandler.InPathToExPath, path), begin)
		}
		end := begin + 1
		for end < ends[path] && leaf.RepetitionLevels[end] > level {
			end++
		}
		w.start[path], w.stop[path] = begin, end
	}
	return nil
}

func (w variantElementWindow) finish(ends map[string]int) error {
	for path, end := range w.stop {
		if end != ends[path] {
			return fmt.Errorf("misaligned VARIANT child %s after final element", columnpath.FromInternal(w.r.SchemaHandler.InPathToExPath, path))
		}
	}
	return nil
}

// reconstructArray reads a shredded LIST within the bounds of one VARIANT occurrence.
func (r *variantReconstructor) reconstructArray(path string, begins, ends map[string]int, metadata elementMetadata) (any, error) {
	window := r.newElementWindow(path, begins)
	listDL, err := r.SchemaHandler.MaxDefinitionLevel(common.StrToPath(path))
	if err != nil {
		return nil, err
	}
	// All descendant columns carry the same definition and repetition levels up to the list wrapper.
	var anchor string
	for key := range window.stop {
		anchor = key
		break
	}
	leaf := (*r.tableMap)[anchor]
	first := begins[anchor]
	dl := leaf.DefinitionLevels[first]
	if dl < listDL {
		return nil, nil
	}
	array := []any{}
	if dl > listDL {
		element := *r
		element.elementLevel++
		elementPath := path + common.ParGoPathDelimiter + "List" + common.ParGoPathDelimiter + "Element"
		for i := first; i < ends[anchor]; i = window.stop[anchor] {
			if err := window.advance(leaf.RepetitionLevels[i], element.elementLevel, ends); err != nil {
				return nil, err
			}
			value, err := element.reconstructValue(elementPath, 0, window.start, window.stop, metadata)
			if err != nil {
				return nil, err
			}
			array = append(array, value)
		}
		if err := window.finish(ends); err != nil {
			return nil, err
		}
	}
	// An encoded array stays a single typed value when its parent collects child occurrences.
	return types.AnyToVariant(array)
}
