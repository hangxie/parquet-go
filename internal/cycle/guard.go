// Package cycle detects values that contain themselves while they are walked, as encoding/json does.
package cycle

import (
	"errors"
	"fmt"
	"reflect"
)

// Depth is how many references deep a walk goes before references on its path are tracked.
const Depth = 1000

// Error reports a value that contains itself.
type Error struct {
	Type reflect.Type
}

func (e *Error) Error() string {
	return fmt.Sprintf("encountered a cycle via %v", e.Type)
}

// IsCycle reports whether err is an *Error; walkers return it unwrapped, so a deep cycle keeps a short message.
func IsCycle(err error) bool {
	var e *Error
	return errors.As(err, &e)
}

// Guard tracks the maps, slices and pointers on the current walk path; the zero value is ready to use.
type Guard struct {
	depth  int
	onPath map[reference]struct{}
}

// reference identifies a map, slice or pointer; the type tells apart a struct and its first field.
type reference struct {
	t   reflect.Type
	ptr uintptr
	len int
}

func referenceOf(v reflect.Value) reference {
	r := reference{t: v.Type(), ptr: v.Pointer()}
	if v.Kind() == reflect.Slice {
		r.len = v.Len()
	}
	return r
}

// Enter records v, a non-nil map, slice or pointer, and reports an error if v is already on the path.
func (g *Guard) Enter(v reflect.Value) error {
	if g.depth < Depth {
		g.depth++
		return nil
	}
	r := referenceOf(v)
	if _, ok := g.onPath[r]; ok {
		return &Error{Type: v.Type()}
	}
	if g.onPath == nil {
		g.onPath = map[reference]struct{}{}
	}
	g.onPath[r] = struct{}{}
	g.depth++
	return nil
}

// Leave removes v, entered last, from the path.
func (g *Guard) Leave(v reflect.Value) {
	g.depth--
	if g.depth >= Depth {
		delete(g.onPath, referenceOf(v))
	}
}
