package cycle

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

type node struct {
	next *node
}

// walk follows a chain of maps, slices or pointers the way a recursive walker would.
func walk(g *Guard, v reflect.Value) error {
	for v.Kind() == reflect.Interface {
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Map, reflect.Slice, reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		if err := g.Enter(v); err != nil {
			return err
		}
		defer g.Leave(v)
	}
	switch v.Kind() {
	case reflect.Map:
		for _, k := range v.MapKeys() {
			if err := walk(g, v.MapIndex(k)); err != nil {
				return err
			}
		}
	case reflect.Slice:
		for i := range v.Len() {
			if err := walk(g, v.Index(i)); err != nil {
				return err
			}
		}
	case reflect.Pointer:
		return walk(g, v.Elem())
	case reflect.Struct:
		for i := range v.NumField() {
			if err := walk(g, v.Field(i)); err != nil {
				return err
			}
		}
	}
	return nil
}

func nestedMaps(depth int) map[string]any {
	root := map[string]any{}
	cur := root
	for range depth {
		next := map[string]any{}
		cur["child"] = next
		cur = next
	}
	return root
}

func TestGuard(t *testing.T) {
	selfMap := map[string]any{}
	selfMap["self"] = selfMap
	selfSlice := []any{nil}
	selfSlice[0] = selfSlice
	selfNode := &node{}
	selfNode.next = selfNode
	shared := map[string]any{"leaf": 1}

	for name, tc := range map[string]struct {
		value   any
		wantErr string
	}{
		"map":                       {selfMap, "encountered a cycle via map[string]interface {}"},
		"slice":                     {selfSlice, "encountered a cycle via []interface {}"},
		"pointer":                   {selfNode, "encountered a cycle via *cycle.node"},
		"deep finite":               {nestedMaps(3 * Depth), ""},
		"shared not cyclic":         {[]any{shared, shared, nestedMaps(2 * Depth)}, ""},
		"nil and empty":             {[]any{map[string]any(nil), []any{}, (*node)(nil)}, ""},
		"cycle below the threshold": {[]any{nestedMaps(Depth / 2), selfMap}, "encountered a cycle"},
	} {
		t.Run(name, func(t *testing.T) {
			var g Guard
			err := walk(&g, reflect.ValueOf(tc.value))
			if tc.wantErr == "" {
				require.NoError(t, err)
				require.Zero(t, g.depth)
				require.Empty(t, g.onPath)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
			require.True(t, IsCycle(err))
			require.True(t, IsCycle(fmt.Errorf("wrapped: %w", err)))
		})
	}
	require.False(t, IsCycle(errors.New("other")))
}

func TestGuardSameAddressDifferentType(t *testing.T) {
	// A struct and its first field share an address, so the type is part of what identifies a reference.
	type inner struct{ _ int }
	type outer struct{ first inner }
	o := &outer{}
	g := Guard{depth: Depth}
	require.NoError(t, g.Enter(reflect.ValueOf(o)))
	require.NoError(t, g.Enter(reflect.ValueOf(&o.first)))
	g.Leave(reflect.ValueOf(&o.first))
	g.Leave(reflect.ValueOf(o))
	require.Equal(t, Depth, g.depth)
	require.Empty(t, g.onPath)
}
