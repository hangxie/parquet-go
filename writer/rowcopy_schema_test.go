package writer

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/internal/cycle"
	"github.com/hangxie/parquet-go/v3/schema"
)

func TestSchemaCopier(t *testing.T) {
	newCopier := func(t *testing.T, obj any) *schemaCopier {
		sh, err := schema.NewSchemaHandlerFromStruct(obj)
		require.NoError(t, err)
		return newSchemaCopier(sh)
	}

	t.Run("repeated-slice", func(t *testing.T) {
		type row struct {
			Vals [][]byte `parquet:"name=vals, type=BYTE_ARRAY, repetitiontype=REPEATED"`
		}
		src := row{Vals: [][]byte{[]byte("a")}}
		got := mustSchemaCopy(t, newCopier(t, new(row)), src)
		src.Vals[0][0] = 'x'
		require.Equal(t, []string{"a"}, reflect.ValueOf(got).Field(0).Interface())
	})

	t.Run("untagged-fields-are-shared", func(t *testing.T) {
		type row struct {
			ID    int64 `parquet:"name=id, type=INT64"`
			Extra []byte
		}
		src := row{ID: 1, Extra: []byte("a")}
		got := mustSchemaCopy(t, newCopier(t, new(row)), src).(row)
		src.Extra[0] = 'x'
		require.Equal(t, "x", string(got.Extra))
	})

	t.Run("recursive-type-outside-schema", func(t *testing.T) {
		type node struct {
			ID   int64 `parquet:"name=id, type=INT64"`
			Next *node
		}
		src := node{ID: 1}
		src.Next = &src
		got := mustSchemaCopy(t, newCopier(t, new(node)), src).(node)
		require.Equal(t, int64(1), got.ID)
		require.Same(t, &src, got.Next)
	})

	t.Run("map-row-drops-keys-outside-schema", func(t *testing.T) {
		type row struct {
			Name []byte `parquet:"name=name, type=BYTE_ARRAY"`
		}
		name := []byte("a")
		src := map[string]any{"Name": name, "Other": []byte("b")}
		got := mustSchemaCopy(t, newCopier(t, new(row)), src).(map[string]any)
		name[0] = 'x'
		require.Equal(t, map[string]any{"Name": "a"}, got)
	})

	t.Run("plain-row-unchanged", func(t *testing.T) {
		type row struct {
			ID   int64  `parquet:"name=id, type=INT64"`
			Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
		}
		sc := newCopier(t, new(row))
		require.Nil(t, sc.plan(reflect.TypeFor[row](), sc.sh.PathMap))
		require.Nil(t, mustSchemaCopy(t, sc, nil))
	})

	t.Run("interface-holding-a-group", func(t *testing.T) {
		type inner struct {
			V []byte `parquet:"name=v, type=BYTE_ARRAY"`
		}
		type flat struct {
			N int32 `parquet:"name=n, type=INT32"`
		}
		type row struct {
			Inner inner `parquet:"name=inner"`
			Flat  flat  `parquet:"name=flat"`
			Opt   *flat `parquet:"name=opt, repetitiontype=OPTIONAL"`
		}
		v := []byte("a")
		src := map[string]any{"Inner": inner{V: v}, "Flat": flat{N: 1}, "Opt": nil}
		got := mustSchemaCopy(t, newCopier(t, new(row)), src).(map[string]any)
		v[0] = 'x'
		require.Equal(t, "a", reflect.ValueOf(got["Inner"]).Field(0).String())
		require.Equal(t, flat{N: 1}, got["Flat"])
		require.Nil(t, got["Opt"])
		require.Nil(t, mustSchemaCopy(t, newCopier(t, new(row)), map[string]any(nil)))
	})

	t.Run("recursive-type-at-one-path", func(t *testing.T) {
		type item struct {
			V int32 `parquet:"name=v, type=INT32"`
		}
		type row struct {
			Items []item `parquet:"name=items, repetitiontype=REPEATED"`
		}
		// rec reaches itself through a pointer and a REPEATED slice, neither of which
		// moves down the schema, so planning it meets itself.
		type rec []*rec
		sc := newCopier(t, new(row))
		c := sc.plan(reflect.TypeFor[rec](), sc.sh.PathMap.Children["Items"])
		require.NotNil(t, c)
		src := rec{&rec{nil}}
		dst := reflect.New(reflect.TypeFor[rec]()).Elem()
		require.NoError(t, c(new(cycle.Guard), dst, reflect.ValueOf(src)))
		got := dst.Interface().(rec)
		require.Equal(t, src, got)
		require.NotSame(t, src[0], got[0])
	})

	t.Run("shapes-outside-the-schema", func(t *testing.T) {
		type row struct {
			ID    int64            `parquet:"name=id, type=INT64"`
			Attrs map[string]int32 `parquet:"name=attrs, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
		}
		sc := newCopier(t, new(row))
		root := sc.sh.PathMap
		leaf := root.Children["ID"]
		noKeyValue := &schema.PathMapType{Path: root.Children["Attrs"].Path, Children: map[string]*schema.PathMapType{"X": leaf}}
		unknown := &schema.PathMapType{Path: "missing", Children: map[string]*schema.PathMapType{"X": leaf}}

		require.NotNil(t, sc.plan(reflect.TypeFor[[]byte](), root), "a []byte at a group is copied whole")
		require.Nil(t, sc.plan(reflect.TypeFor[[]int64](), root), "a slice without List.Element is not written")
		require.NotNil(t, sc.plan(reflect.TypeFor[map[string][]byte](), noKeyValue), "a MAP without Key_value is copied whole")
		require.NotNil(t, sc.plan(reflect.TypeFor[[1][]byte](), root), "an array is copied whole")
		require.NotNil(t, sc.plan(reflect.TypeFor[[]byte](), unknown), "a path outside the handler is copied whole")
	})

	t.Run("follows-replaced-schema-handler", func(t *testing.T) {
		type row struct {
			ID int64 `parquet:"name=id, type=INT64"`
		}
		pw, _, err := createTestParquetWriter(new(row), WithNP(1))
		require.NoError(t, err)
		_, _ = pw.copyRow(row{ID: 1})
		first := pw.rowCopier
		require.NoError(t, pw.SetSchemaHandlerFromJSON(`{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=id, inname=ID, type=INT64"}]}`))
		_, _ = pw.copyRow(row{ID: 1})
		require.NotSame(t, first, pw.rowCopier)
		require.Same(t, pw.SchemaHandler, pw.rowCopier.sh)
	})
}

type printableBytes []byte

func (b printableBytes) String() string { return string(b) }

func TestSchemaCopierPreservesFieldContracts(t *testing.T) {
	type row struct {
		ID  int32  `parquet:"name=id,type=INT32"`
		Raw []byte `parquet:"name=raw,type=BYTE_ARRAY"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	sc := newSchemaCopier(sh)
	raw := printableBytes("abc")
	projected := reflect.ValueOf(mustSchemaCopy(t, sc, struct {
		ID  int32
		Raw fmt.Stringer
	}{42, raw}))
	asMap := mustSchemaCopy(t, sc, map[string][]byte{"Raw": raw}).(map[string][]byte)
	asStruct := reflect.ValueOf(mustSchemaCopy(t, sc, row{42, raw}))
	raw[0] = 'z'
	require.Equal(t, "abc", projected.FieldByName("Raw").Interface().(fmt.Stringer).String())
	require.Equal(t, []byte("abc"), asMap["Raw"])
	require.Equal(t, int32(42), asStruct.FieldByName("ID").Interface())
	require.Equal(t, "abc", asStruct.FieldByName("Raw").Interface())
}

func TestSchemaCopierFiltersFieldsWhenPreservingTypes(t *testing.T) {
	type payload struct {
		Data    []byte            `parquet:"name=data,type=BYTE_ARRAY"`
		Labels  map[string][]byte `parquet:"name=labels,type=MAP,keytype=BYTE_ARRAY,valuetype=BYTE_ARRAY"`
		Ignored any
	}
	ignored := new(int)
	t.Run("struct map key", func(t *testing.T) {
		type key struct {
			ID      int32 `parquet:"name=id,type=INT32"`
			Ignored any
		}
		type row struct {
			M map[key]int32 `parquet:"name=m,type=MAP,valuetype=INT32"`
		}
		sh, err := schema.NewSchemaHandlerFromStruct(new(row))
		require.NoError(t, err)
		k := key{ID: 17, Ignored: ignored}
		src := row{map[key]int32{k: 42}}
		got := mustSchemaCopy(t, newSchemaCopier(sh), src).(row)
		require.Equal(t, int32(42), got.M[k], "the ignored pointer is part of Go key identity")
	})
	t.Run("concrete map row", func(t *testing.T) {
		type row struct {
			P payload `parquet:"name=p"`
		}
		sh, err := schema.NewSchemaHandlerFromStruct(new(row))
		require.NoError(t, err)
		src := map[string]payload{"P": {Data: []byte("abc"), Labels: map[string][]byte{"x": []byte("y")}, Ignored: ignored}}
		got := mustSchemaCopy(t, newSchemaCopier(sh), src).(map[string]payload)
		src["P"].Data[0] = 'z'
		src["P"].Labels["x"][0] = 0
		require.Equal(t, []byte("y"), got["P"].Labels["x"])
		require.Equal(t, []byte("abc"), got["P"].Data)
		require.Same(t, ignored, got["P"].Ignored)
	})
}

func mustSchemaCopy(t *testing.T, sc *schemaCopier, src any) any {
	t.Helper()
	got, err := sc.copyRow(new(cycle.Guard), src)
	require.NoError(t, err)
	return got
}

func TestSchemaCopierCycle(t *testing.T) {
	selfMap := map[string]any{}
	selfMap["self"] = selfMap
	// G is a group reached through an interface, and V a VARIANT inside it, which is copied whole.
	type row struct {
		G any
	}
	pw, _, err := createTestParquetWriter(`{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=g, inname=G", "Fields": [{"Tag": "name=v, inname=V, type=VARIANT, repetitiontype=OPTIONAL"}]}]}`, WithNP(1))
	require.NoError(t, err)
	_, err = pw.copyRow(row{G: map[string]any{"V": selfMap}})
	require.ErrorContains(t, err, "encountered a cycle via map[string]interface {}")
	_, err = pw.copyRow(map[string]any{"G": map[string]any{"V": map[string]any{"k": 1}}})
	require.NoError(t, err)
}
