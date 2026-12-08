package writer

import (
	"bytes"
	"reflect"
	"sync"

	"github.com/hangxie/parquet-go/v3/internal/cycle"
)

// copier sets dst, a settable value of src's type, to a copy of src that shares no
// memory the caller could change; it reports a value that contains itself.
type copier func(g *cycle.Guard, dst, src reflect.Value) error

// copiers caches the plan for each row type; a nil plan means the type needs no copy.
var copiers sync.Map

// copyRow returns src with every part the caller can still change copied, so it can be buffered.
func copyRow(src any) (any, error) {
	if src == nil || copierFor(reflect.TypeOf(src)) == nil {
		return src, nil
	}
	return copyRowWith(new(cycle.Guard), src)
}

func copyRowWith(g *cycle.Guard, src any) (any, error) {
	if src == nil {
		return nil, nil
	}
	v := reflect.ValueOf(src)
	c := copierFor(v.Type())
	if c == nil {
		return src, nil
	}
	out := reflect.New(v.Type()).Elem()
	if err := c(g, out, v); err != nil {
		return nil, err
	}
	return out.Interface(), nil
}

func copierFor(t reflect.Type) copier {
	if c, ok := copiers.Load(t); ok {
		return c.(copier)
	}
	c := buildCopier(t, map[reflect.Type]*copier{})
	copiers.Store(t, c)
	return c
}

// buildCopier plans the copy of t once, so copying a row does no per-value type checks.
func buildCopier(t reflect.Type, building map[reflect.Type]*copier) copier {
	if c, ok := building[t]; ok {
		// A recursive type reaches itself through a pointer, slice or map, so its plan is never nil.
		return func(g *cycle.Guard, dst, src reflect.Value) error { return (*c)(g, dst, src) }
	}
	c := new(copier)
	building[t] = c
	switch t.Kind() {
	case reflect.Pointer:
		*c = pointerCopier(t, buildCopier(t.Elem(), building))
	case reflect.Interface:
		*c = interfaceCopier
	case reflect.Slice:
		*c = sliceCopier(t, buildCopier(t.Elem(), building))
	case reflect.Map:
		*c = mapCopier(t, buildCopier(t.Key(), building), buildCopier(t.Elem(), building))
	case reflect.Array:
		if elem := buildCopier(t.Elem(), building); elem != nil {
			*c = func(g *cycle.Guard, dst, src reflect.Value) error {
				dst.Set(src)
				for i := range src.Len() {
					if err := elem(g, dst.Index(i), src.Index(i)); err != nil {
						return err
					}
				}
				return nil
			}
		}
	case reflect.Struct:
		*c = structCopier(t, building)
	}
	delete(building, t)
	return *c
}

func pointerCopier(t reflect.Type, elem copier) copier {
	return func(g *cycle.Guard, dst, src reflect.Value) error {
		if src.IsNil() {
			dst.SetZero()
			return nil
		}
		p := reflect.New(t.Elem())
		if elem == nil {
			p.Elem().Set(src.Elem())
			dst.Set(p)
			return nil
		}
		// Only maps, slices and pointers can lead back to a value, so they are what the guard tracks.
		if err := g.Enter(src); err != nil {
			return err
		}
		err := elem(g, p.Elem(), src.Elem())
		g.Leave(src)
		if err != nil {
			return err
		}
		dst.Set(p)
		return nil
	}
}

func interfaceCopier(g *cycle.Guard, dst, src reflect.Value) error {
	if src.IsNil() {
		dst.SetZero()
		return nil
	}
	// A value held directly in an interface is already the caller's own copy.
	inner := copierFor(src.Elem().Type())
	if inner == nil {
		dst.Set(src)
		return nil
	}
	held := reflect.New(src.Elem().Type()).Elem()
	if err := inner(g, held, src.Elem()); err != nil {
		return err
	}
	dst.Set(held)
	return nil
}

func sliceCopier(t reflect.Type, elem copier) copier {
	if elem == nil && t.Elem().Kind() == reflect.Uint8 {
		return func(_ *cycle.Guard, dst, src reflect.Value) error {
			if src.IsNil() {
				dst.SetZero()
				return nil
			}
			dst.SetBytes(bytes.Clone(src.Bytes()))
			return nil
		}
	}
	return func(g *cycle.Guard, dst, src reflect.Value) error {
		// dst may still hold the caller's slice, so it is cleared before growing.
		dst.SetZero()
		if src.IsNil() {
			return nil
		}
		if src.Len() == 0 {
			// Growing by nothing leaves dst nil, and an empty slice must stay distinct from nil.
			dst.Set(reflect.MakeSlice(t, 0, 0))
			return nil
		}
		dst.Grow(src.Len())
		dst.SetLen(src.Len())
		if elem == nil {
			reflect.Copy(dst, src)
			return nil
		}
		if err := g.Enter(src); err != nil {
			return err
		}
		defer g.Leave(src)
		for i := range src.Len() {
			if err := elem(g, dst.Index(i), src.Index(i)); err != nil {
				return err
			}
		}
		return nil
	}
}

func mapCopier(t reflect.Type, key, elem copier) copier {
	return func(g *cycle.Guard, dst, src reflect.Value) error {
		if src.IsNil() {
			dst.SetZero()
			return nil
		}
		out := reflect.MakeMapWithSize(t, src.Len())
		// SetMapIndex copies each entry in, so one pair of holders serves the whole map.
		k, v := reflect.New(src.Type().Key()).Elem(), reflect.New(src.Type().Elem()).Elem()
		kc, vc := k, v
		if key != nil {
			kc = reflect.New(t.Key()).Elem()
		}
		if elem != nil {
			vc = reflect.New(t.Elem()).Elem()
		}
		if err := g.Enter(src); err != nil {
			return err
		}
		defer g.Leave(src)
		var iter reflect.MapIter
		iter.Reset(src)
		for iter.Next() {
			k.SetIterKey(&iter)
			v.SetIterValue(&iter)
			if key != nil {
				if err := key(g, kc, k); err != nil {
					return err
				}
			}
			if elem != nil {
				if err := elem(g, vc, v); err != nil {
					return err
				}
			}
			out.SetMapIndex(kc, vc)
		}
		dst.Set(out)
		return nil
	}
}

func structCopier(t reflect.Type, building map[reflect.Type]*copier) copier {
	type field struct {
		index int
		copy  copier
	}
	var fields []field
	for i := range t.NumField() {
		// Unexported fields are not written, so they keep the caller's values.
		if f := t.Field(i); f.IsExported() {
			if c := buildCopier(f.Type, building); c != nil {
				fields = append(fields, field{i, c})
			}
		}
	}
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
