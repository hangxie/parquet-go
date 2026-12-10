package schema

import (
	"fmt"
	"reflect"
	"slices"
	"strconv"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/schematree"
	"github.com/hangxie/parquet-go/v3/parquet"
)

type Item struct {
	GoType reflect.Type
	Info   *common.Tag
}

// expandsGoType reports an item whose Go fields or elements become further schema items, rather than one column or a whole VARIANT.
func expandsGoType(item *Item) bool {
	if item.Info.Type == "VARIANT" {
		return variantUsesStruct(item.GoType)
	}
	switch item.GoType.Kind() {
	case reflect.Struct, reflect.Map:
		return true
	case reflect.Slice:
		binary := item.Info.Type == "BYTE_ARRAY" || item.Info.Type == "FIXED_LEN_BYTE_ARRAY" || item.Info.Type == "INT96"
		return item.Info.RepetitionType == parquet.FieldRepetitionType_REPEATED || !binary
	}
	return false
}

func NewItem() *Item {
	item := new(Item)
	item.Info = &common.Tag{}
	return item
}

// NewSchemaHandlerFromStruct builds a schema from a pointer to a tagged struct.
func NewSchemaHandlerFromStruct(obj any) (sh *SchemaHandler, err error) {
	objType := reflect.TypeOf(obj)
	if objType == nil || objType.Kind() != reflect.Pointer || objType.Elem().Kind() != reflect.Struct {
		return nil, fmt.Errorf("schema object must be a pointer to a struct")
	}
	return newSchemaHandlerFromStruct(objType.Elem())
}

// enterItem returns the types enclosing item's children, or an error when item's type already encloses it.
func enterItem(path []reflect.Type, item *Item) ([]reflect.Type, error) {
	// A type written whole, as a leaf or a VARIANT, has no Go fields or elements to recurse into.
	if !expandsGoType(item) {
		return path, nil
	}
	if slices.Contains(path, item.GoType) {
		return nil, fmt.Errorf("field [%s]: recursive type %v", item.Info.InName, item.GoType)
	}
	return append(path[:len(path):len(path)], item.GoType), nil
}

// expandItem adds item's schema elements and pushes the items it contains onto stack.
func expandItem(item *Item, stack *[]*Item, schemaElements *[]*parquet.SchemaElement, infos *[]*common.Tag) error {
	switch {
	case item.Info.Type == "VARIANT":
		if err := createVariantSchema(item, stack, schemaElements, infos); err != nil {
			return fmt.Errorf("create variant schema for %s: %w", item.Info.InName, err)
		}
	case !expandsGoType(item):
		return createLeafSchema(item, schemaElements, infos)
	case item.GoType.Kind() == reflect.Struct:
		if err := createStructSchema(item, stack, schemaElements, infos); err != nil {
			return fmt.Errorf("create struct schema for %s: %w", item.Info.InName, err)
		}
	case item.GoType.Kind() == reflect.Map:
		createMapSchema(item, stack, schemaElements, infos)
	case item.Info.RepetitionType == parquet.FieldRepetitionType_REPEATED:
		newItem := NewItem()
		newItem.Info = item.Info
		newItem.GoType = item.GoType.Elem()
		*stack = append(*stack, newItem)
	default:
		createListSchema(item, stack, schemaElements, infos)
	}
	return nil
}

func newSchemaHandlerFromStruct(ot reflect.Type) (*SchemaHandler, error) {
	item := NewItem()
	item.GoType = ot
	item.Info.InName = common.ParGoRootInName
	item.Info.ExName = common.ParGoRootExName
	item.Info.RepetitionType = parquet.FieldRepetitionType_REQUIRED

	stack := make([]*Item, 1)
	stack[0] = item
	schemaElements := make([]*parquet.SchemaElement, 0)
	infos := make([]*common.Tag, 0)
	// enclosing[i] holds the types expanded around stack[i], so a type that contains itself is caught.
	enclosing := make([][]reflect.Type, 1)

	for len(stack) > 0 {
		ln := len(stack)
		item = stack[ln-1]
		path, err := enterItem(enclosing[ln-1], item)
		if err != nil {
			return nil, err
		}
		stack, enclosing = stack[:ln-1], enclosing[:ln-1]
		pending := len(stack)
		if err := expandItem(item, &stack, &schemaElements, &infos); err != nil {
			return nil, err
		}
		for range len(stack) - pending {
			enclosing = append(enclosing, path)
		}
	}

	res := &SchemaHandler{
		SchemaElements: schemaElements,
		Infos:          infos,
		MapIndex:       make(map[string]int32),
		IndexMap:       make(map[int32]string),
		InPathToExPath: make(map[string]string),
		ExPathToInPath: make(map[string]string),
	}

	// use DFS get path of schema
	ln := int32(len(schemaElements))
	var pos int32 = 0
	stack2 := make([][2]int32, 0) // stack item[0]: index of schemas; item[1]: numChildren
	for pos < ln || len(stack2) > 0 {
		if len(stack2) == 0 || stack2[len(stack2)-1][1] > 0 {
			if len(stack2) > 0 {
				stack2[len(stack2)-1][1]--
			}
			item := [2]int32{pos, schemaElements[pos].GetNumChildren()}
			stack2 = append(stack2, item)
			pos++
		} else {
			path := make([]string, 0)
			for i := range len(stack2) {
				inname := res.Infos[stack2[i][0]].InName
				path = append(path, inname)
			}
			topPos := stack2[len(stack2)-1][0]
			res.MapIndex[common.PathToStr(path)] = topPos
			res.IndexMap[topPos] = common.PathToStr(path)
			stack2 = stack2[:len(stack2)-1]
		}
	}
	res.setPathMap()
	res.setValueColumns()
	res.setVariantSchemas()

	res.CreateInExMap()
	if err := res.ValidateUniqueNames(); err != nil {
		return nil, fmt.Errorf("validate column names: %w", err)
	}
	return res, nil
}

// createLeafSchema adds a primitive column, refusing a pointer type that points to itself.
func createLeafSchema(item *Item, schemaElements *[]*parquet.SchemaElement, infos *[]*common.Tag) error {
	// A repeated field's elements reach here still behind their pointer, and type P *P never stops being one.
	leaf := item.GoType
	for seen := map[reflect.Type]bool{}; leaf.Kind() == reflect.Pointer; leaf = leaf.Elem() {
		if seen[leaf] {
			return fmt.Errorf("field [%s]: %v points to itself", item.Info.InName, item.GoType)
		}
		seen[leaf] = true
	}
	schema, err := common.NewSchemaElementFromTagMap(item.Info)
	if err != nil {
		return fmt.Errorf("create schema from tag map: %w", err)
	}
	*schemaElements = append(*schemaElements, schema)
	newInfo := &common.Tag{}
	common.DeepCopy(item.Info, newInfo)
	*infos = append(*infos, newInfo)
	return nil
}

// NewSchemaHandlerFromSchemaList creates a schema handler without validating the schema tree.
//
// Deprecated: use NewSchemaHandlerFromSchemaListWithError.
func NewSchemaHandlerFromSchemaList(schemas []*parquet.SchemaElement) *SchemaHandler {
	return newSchemaHandlerFromSchemaList(schemas)
}

// NewSchemaHandlerFromSchemaListWithError checks tree completeness and builds a handler; physical/group compatibility is not checked.
func NewSchemaHandlerFromSchemaListWithError(schemas []*parquet.SchemaElement) (*SchemaHandler, error) {
	if err := schematree.Validate(schemas); err != nil {
		return nil, err
	}
	return newSchemaHandlerFromSchemaList(schemas), nil
}

func newSchemaHandlerFromSchemaList(schemas []*parquet.SchemaElement) *SchemaHandler {
	schemaHandler := new(SchemaHandler)
	schemaHandler.MapIndex = make(map[string]int32)
	schemaHandler.IndexMap = make(map[int32]string)
	schemaHandler.SchemaElements = schemas

	schemaHandler.Infos = make([]*common.Tag, len(schemas))
	for i, element := range schemas {
		name := element.GetName()
		schemaHandler.Infos[i] = &common.Tag{
			InName: common.StringToVariableName(name),
			ExName: name,
		}
	}
	schemaHandler.childrenMap = schemaHandler.buildChildrenMap()
	schemaHandler.normalizeListWrapperNames()
	// The normalized List and Element fields are each an only child, so their names stay reserved.
	for _, siblings := range schemaHandler.childrenMap {
		schemaHandler.disambiguateSiblingNames(siblings)
	}
	schemaHandler.CreateInExMap()

	// use DFS get path of schema
	ln := int32(len(schemas))
	var pos int32 = 0
	stack := make([][2]int32, 0) // stack item[0]: index of schemas; item[1]: numChildren
	for pos < ln || len(stack) > 0 {
		// pos < ln guards against malformed schemas whose declared child counts
		// exceed the number of elements, which would otherwise index out of range.
		if pos < ln && (len(stack) == 0 || stack[len(stack)-1][1] > 0) {
			if len(stack) > 0 {
				stack[len(stack)-1][1]--
			}
			item := [2]int32{pos, schemas[pos].GetNumChildren()}
			stack = append(stack, item)
			pos++
		} else {
			path := make([]string, 0)
			for i := range len(stack) {
				inname := schemaHandler.Infos[stack[i][0]].InName
				path = append(path, inname)
			}
			topPos := stack[len(stack)-1][0]
			schemaHandler.MapIndex[common.PathToStr(path)] = topPos
			schemaHandler.IndexMap[topPos] = common.PathToStr(path)
			stack = stack[:len(stack)-1]
		}
	}
	schemaHandler.setPathMap()
	schemaHandler.setValueColumns()
	schemaHandler.setVariantSchemas()

	return schemaHandler
}

// disambiguateSiblingNames reserves existing field names before assigning suffixes to collisions.
func (sh *SchemaHandler) disambiguateSiblingNames(siblings []int32) {
	if len(siblings) < 2 {
		return
	}
	owners := make(map[string]int32, len(siblings))
	for _, idx := range siblings {
		info := sh.Infos[idx]
		if _, exists := owners[info.InName]; !exists || info.InName == info.ExName {
			owners[info.InName] = idx
		}
	}
	if len(owners) == len(siblings) {
		return
	}
	nextSuffix := make(map[string]int)
	for _, idx := range siblings {
		info := sh.Infos[idx]
		base := info.InName
		if owners[base] == idx {
			continue
		}
		for {
			nextSuffix[base]++
			name := base + "_" + strconv.Itoa(nextSuffix[base])
			if _, used := owners[name]; !used {
				owners[name] = idx
				info.InName = name
				break
			}
		}
	}
}

// normalizeListWrapperNames gives three-level LIST wrappers the internal names List and Element.
func (sh *SchemaHandler) normalizeListWrapperNames() {
	// Writers may name the wrapper and element anything (Athena uses bag and
	// array_element); keeping their external names lets footer paths still resolve.
	for idx := range sh.SchemaElements {
		if wrapperIdx, ok := sh.listWrapperIndex(int32(idx), sh.childrenMap); ok {
			sh.Infos[wrapperIdx].InName = "List"
			sh.Infos[sh.childrenMap[wrapperIdx][0]].InName = "Element"
		}
	}
}

// IsListWrapper reports whether the element at idx is the repeated group of a three-level LIST.
func (sh *SchemaHandler) IsListWrapper(idx int32) bool {
	if idx <= 0 || int(idx) >= len(sh.SchemaElements) {
		return false
	}
	path := common.StrToPath(sh.IndexMap[idx])
	parentIdx, ok := sh.MapIndex[common.PathToStr(path[:len(path)-1])]
	if !ok {
		return false
	}
	// Building locally keeps this safe for concurrent readers when no map is cached.
	children := sh.childrenMap
	if children == nil {
		children = sh.buildChildrenMap()
	}
	wrapperIdx, ok := sh.listWrapperIndex(parentIdx, children)
	return ok && wrapperIdx == idx
}

// listWrapperIndex returns the repeated wrapper of the LIST group at idx, if the group has one.
func (sh *SchemaHandler) listWrapperIndex(idx int32, children [][]int32) (int32, bool) {
	elem := sh.SchemaElements[idx]
	if !isListAnnotated(elem) || len(children[idx]) != 1 {
		return 0, false
	}
	wrapperIdx := children[idx][0]
	wrapper := sh.SchemaElements[wrapperIdx]
	if wrapper.GetRepetitionType() != parquet.FieldRepetitionType_REPEATED || len(children[wrapperIdx]) != 1 {
		return 0, false
	}
	// The spec's backward-compatibility rules make the repeated group the element
	// itself when its only field is repeated or when it is named array or <list>_tuple.
	if sh.SchemaElements[children[wrapperIdx][0]].GetRepetitionType() == parquet.FieldRepetitionType_REPEATED ||
		wrapper.GetName() == "array" || wrapper.GetName() == elem.GetName()+"_tuple" {
		return 0, false
	}
	return wrapperIdx, true
}
