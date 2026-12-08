package writer

import (
	"reflect"
	"slices"

	"github.com/hangxie/parquet-go/v3/internal/cycle"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/schema"
)

// schemaCopier copies only the parts of a row that marshal.Marshal reads for its schema,
// following the same paths, so values the schema never writes are neither walked nor copied.
type schemaCopier struct {
	sh          *schema.SchemaHandler
	fixed       *schemaCopier                  // cached plans for destinations that require the original Go type
	bufferTypes map[schemaPlanKey]reflect.Type // nil when all buffered values must retain their Go types
	plans       map[schemaPlanKey]copier
	building    map[schemaPlanKey]*copier
}

type schemaPlanKey struct {
	t  reflect.Type
	pm *schema.PathMapType
}

func newSchemaCopier(sh *schema.SchemaHandler) *schemaCopier {
	sc := newTypePreservingCopier(sh)
	sc.bufferTypes = make(map[schemaPlanKey]reflect.Type)
	return sc
}

func newTypePreservingCopier(sh *schema.SchemaHandler) *schemaCopier {
	return &schemaCopier{sh: sh, plans: make(map[schemaPlanKey]copier), building: make(map[schemaPlanKey]*copier)}
}

func (sc *schemaCopier) preservingTypes() *schemaCopier {
	if sc.bufferTypes == nil {
		return sc
	}
	if sc.fixed == nil {
		sc.fixed = newTypePreservingCopier(sc.sh)
	}
	return sc.fixed
}

func (sc *schemaCopier) copyRow(g *cycle.Guard, src any) (any, error) {
	if src == nil {
		return nil, nil
	}
	v := reflect.ValueOf(src)
	c := sc.plan(v.Type(), sc.sh.PathMap)
	if c == nil {
		return src, nil
	}
	out := reflect.New(sc.bufferType(v.Type(), sc.sh.PathMap)).Elem()
	if err := c(g, out, v); err != nil {
		return nil, err
	}
	return out.Interface(), nil
}

// plan returns the copier for a value of type t written at pm; nil means it needs no copy.
func (sc *schemaCopier) plan(t reflect.Type, pm *schema.PathMapType) copier {
	key := schemaPlanKey{t, pm}
	if c, ok := sc.plans[key]; ok {
		return c
	}
	if c, ok := sc.building[key]; ok {
		// A recursive type reaches itself through a pointer, slice or map, so its plan is never nil.
		return func(g *cycle.Guard, dst, src reflect.Value) error { return (*c)(g, dst, src) }
	}
	c := new(copier)
	sc.building[key] = c
	*c = sc.build(t, pm)
	delete(sc.building, key)
	sc.plans[key] = *c
	return *c
}

// bufferType returns the type chosen by plan for the private buffered value.
func (sc *schemaCopier) bufferType(t reflect.Type, pm *schema.PathMapType) reflect.Type {
	if out := sc.bufferTypes[schemaPlanKey{t, pm}]; out != nil {
		return out
	}
	return t
}

func (sc *schemaCopier) build(t reflect.Type, pm *schema.PathMapType) copier {
	se := sc.element(pm)
	if se == nil || (se.LogicalType != nil && se.LogicalType.IsSetVARIANT()) {
		return copierFor(t)
	}
	// The root is a group even when it has no columns.
	if len(pm.Children) == 0 && pm != sc.sh.PathMap {
		return sc.leafCopier(t, pm, se)
	}
	switch t.Kind() {
	case reflect.Pointer:
		out, elem := sc.containerPlan(t, pm, pm)
		return pointerCopier(out, elem)
	case reflect.Interface:
		return sc.interfaceCopier(t, pm)
	case reflect.Struct:
		return sc.structCopier(t, pm)
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return copierFor(t)
		}
		// As in marshal.ParquetSlice: a LIST holds its values under List.Element, a
		// REPEATED field at its own path.
		elemPM := pm
		if se.GetRepetitionType() != parquet.FieldRepetitionType_REPEATED {
			list, ok := pm.Children["List"]
			if !ok || list.Children["Element"] == nil {
				return nil
			}
			elemPM = list.Children["Element"]
		}
		out, elem := sc.containerPlan(t, pm, elemPM)
		return sliceCopier(out, elem)
	case reflect.Map:
		if !se.IsSetConvertedType() {
			return sc.mapStructCopier(t, pm)
		}
		kv, ok := pm.Children["Key_value"]
		if !ok || kv.Children["Key"] == nil || kv.Children["Value"] == nil {
			return copierFor(t)
		}
		out, elem := sc.containerPlan(t, pm, kv.Children["Value"])
		return mapCopier(out, sc.preservingTypes().plan(t.Key(), kv.Children["Key"]), elem)
	}
	return copierFor(t)
}

// leafCopier buffers byte-backed fields as immutable strings on the first copy.
func (sc *schemaCopier) leafCopier(t reflect.Type, pm *schema.PathMapType, se *parquet.SchemaElement) copier {
	if sc.bufferTypes == nil {
		return copierFor(t)
	}
	switch se.GetType() {
	case parquet.Type_BYTE_ARRAY, parquet.Type_FIXED_LEN_BYTE_ARRAY, parquet.Type_INT96:
		switch t.Kind() {
		case reflect.Slice:
			if t.Elem().Kind() == reflect.Uint8 {
				sc.bufferTypes[schemaPlanKey{t, pm}] = reflect.TypeFor[string]()
				return func(_ *cycle.Guard, dst, src reflect.Value) error {
					dst.SetString(string(src.Bytes()))
					return nil
				}
			}
			if se.GetRepetitionType() == parquet.FieldRepetitionType_REPEATED {
				out, elem := sc.containerPlan(t, pm, pm)
				return sliceCopier(out, elem)
			}
		case reflect.Pointer:
			out, elem := sc.containerPlan(t, pm, pm)
			return pointerCopier(out, elem)
		case reflect.Interface:
			return sc.interfaceCopier(t, pm)
		}
	}
	return copierFor(t)
}

// containerPlan propagates a buffered element type through its pointer, slice or map.
func (sc *schemaCopier) containerPlan(t reflect.Type, pm, child *schema.PathMapType) (reflect.Type, copier) {
	c := sc.plan(t.Elem(), child)
	et := sc.bufferType(t.Elem(), child)
	if et == t.Elem() {
		return t, c
	}
	var out reflect.Type
	switch t.Kind() {
	case reflect.Pointer:
		out = reflect.PointerTo(et)
	case reflect.Slice:
		out = reflect.SliceOf(et)
	case reflect.Map:
		out = reflect.MapOf(t.Key(), et)
	}
	sc.bufferTypes[schemaPlanKey{t, pm}] = out
	return out, c
}

func (sc *schemaCopier) element(pm *schema.PathMapType) *parquet.SchemaElement {
	idx, ok := sc.sh.MapIndex[pm.Path]
	if !ok || int(idx) >= len(sc.sh.SchemaElements) {
		return nil
	}
	return sc.sh.SchemaElements[idx]
}

func (sc *schemaCopier) interfaceCopier(t reflect.Type, pm *schema.PathMapType) copier {
	if t.NumMethod() > 0 {
		// A projected struct or string loses the methods required by the interface.
		sc = sc.preservingTypes()
	}
	return func(g *cycle.Guard, dst, src reflect.Value) error {
		if src.IsNil() {
			dst.SetZero()
			return nil
		}
		inner := sc.plan(src.Elem().Type(), pm)
		if inner == nil {
			dst.Set(src)
			return nil
		}
		out := sc.bufferType(src.Elem().Type(), pm)
		held := reflect.New(out).Elem()
		if err := inner(g, held, src.Elem()); err != nil {
			return err
		}
		dst.Set(held)
		return nil
	}
}

// structCopier matches fields by Go name, as marshal.ParquetStruct does.
func (sc *schemaCopier) structCopier(t reflect.Type, pm *schema.PathMapType) copier {
	type field struct {
		index int
		copy  copier
	}
	var fields []field
	var changed bool
	for i := range t.NumField() {
		f := t.Field(i)
		if child := pm.Children[f.Name]; child != nil && f.IsExported() {
			fields = append(fields, field{i, sc.plan(f.Type, child)})
			changed = changed || sc.bufferType(f.Type, child) != f.Type
		}
	}
	if changed {
		// Marshal matches fields by name. Build a private row containing the projected fields.
		shape := make([]reflect.StructField, len(fields))
		for j, f := range fields {
			sf := t.Field(f.index)
			shape[j] = reflect.StructField{Name: sf.Name, Type: sc.bufferType(sf.Type, pm.Children[sf.Name])}
		}
		sc.bufferTypes[schemaPlanKey{t, pm}] = reflect.StructOf(shape)
		return func(g *cycle.Guard, dst, src reflect.Value) error {
			for j, f := range fields {
				if f.copy == nil {
					dst.Field(j).Set(src.Field(f.index))
				} else if err := f.copy(g, dst.Field(j), src.Field(f.index)); err != nil {
					return err
				}
			}
			return nil
		}
	}
	fields = slices.DeleteFunc(fields, func(f field) bool { return f.copy == nil })
	if len(fields) == 0 {
		return nil
	}
	return func(g *cycle.Guard, dst, src reflect.Value) error {
		dst.Set(src)
		for _, f := range fields {
			if err := f.copy(g, dst.Field(f.index), src.Field(f.index)); err != nil {
				return err
			}
		}
		return nil
	}
}

// mapStructCopier copies a map standing in for a struct: only keys the schema has are
// written, as marshal.ParquetMapStruct does, so only those are kept.
func (sc *schemaCopier) mapStructCopier(t reflect.Type, pm *schema.PathMapType) copier {
	if t.Elem().Kind() != reflect.Interface {
		sc = sc.preservingTypes()
	}
	return func(g *cycle.Guard, dst, src reflect.Value) error {
		if src.IsNil() {
			dst.SetZero()
			return nil
		}
		out := reflect.MakeMapWithSize(t, len(pm.Children))
		iter := src.MapRange()
		for iter.Next() {
			child, ok := pm.Children[iter.Key().String()]
			if !ok {
				continue
			}
			v := iter.Value()
			if c := sc.plan(t.Elem(), child); c != nil {
				held := reflect.New(t.Elem()).Elem()
				if err := c(g, held, v); err != nil {
					return err
				}
				v = held
			}
			out.SetMapIndex(iter.Key(), v)
		}
		dst.Set(out)
		return nil
	}
}

// copyRow copies src for buffering, along the schema when marshal.Marshal will write it.
func (pw *ParquetWriter) copyRow(src any) (any, error) {
	// Every copier leaves the guard as it found it, even on error, so one guard serves every row.
	if !pw.copyBySchema || pw.SchemaHandler == nil || pw.SchemaHandler.PathMap == nil {
		return copyRowWith(&pw.copyGuard, src)
	}
	// The schema handler is exported and may be replaced, so plans follow the current one.
	if pw.rowCopier == nil || pw.rowCopier.sh != pw.SchemaHandler {
		pw.rowCopier = newSchemaCopier(pw.SchemaHandler)
	}
	return pw.rowCopier.copyRow(&pw.copyGuard, src)
}
