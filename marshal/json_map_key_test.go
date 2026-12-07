package marshal

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/schema"
	"github.com/hangxie/parquet-go/v3/types"
)

func TestMarshalJSONDuplicateMapKeys(t *testing.T) {
	const mapSchema = `{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[%s,{"Tag":"name=value, type=INT32"}]}]}`
	const pointKey = `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=y, type=INT64, repetitiontype=OPTIONAL"}]}`
	const listFieldKey = `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=tags, type=LIST","Fields":[{"Tag":"name=element, type=INT64"}]}]}`
	const doubleFieldKey = `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=DOUBLE"}]}`
	const doubleListKey = `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=tags, type=LIST","Fields":[{"Tag":"name=element, type=DOUBLE"}]}]}`
	const structListKey = `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=tags, type=LIST","Fields":[{"Tag":"name=element","Fields":[{"Tag":"name=a, type=INT64"},{"Tag":"name=b, type=INT64, repetitiontype=OPTIONAL"}]}]}]}`
	const doubleMapKey = `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=m, type=MAP","Fields":[{"Tag":"name=key, type=DOUBLE"},{"Tag":"name=value, type=INT64"}]}]}`
	const variantFieldKey = `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=v, type=VARIANT, logicaltype=VARIANT"}]}`
	const requiredGroupKey = `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=g","Fields":[{"Tag":"name=a, type=INT64, repetitiontype=OPTIONAL"}]}]}`
	for _, mode := range []types.ValueMode{types.ValueModeInterpreted, types.ValueModeRaw} {
		for _, tc := range []struct {
			name, key, a, b string
			duplicate       bool
		}{
			{"reordered struct fields", pointKey, `{"x":1,"y":2}`, `{"y":2,"x":1}`, true},
			{"swapped struct values", pointKey, `{"x":1,"y":2}`, `{"x":2,"y":1}`, false},
			{"omitted and null field", pointKey, `{"x":1}`, `{"x":1,"y":null}`, true},
			{"omitted and present field", pointKey, `{"x":1}`, `{"x":1,"y":0}`, false},
			{"struct number spelling", doubleFieldKey, `{"x":1}`, `{"x":1.0}`, true},
			{"reordered list field", listFieldKey, `{"x":1,"tags":[1,2]}`, `{"tags":[1,2],"x":1}`, true},
			{"distinct list field", listFieldKey, `{"x":1,"tags":[1,2]}`, `{"x":1,"tags":[2,1]}`, false},
			{"list element spelling", doubleListKey, `{"x":1,"tags":[1]}`, `{"x":1,"tags":[1.0]}`, true},
			{"list element signed zero", doubleListKey, `{"x":1,"tags":[0]}`, `{"x":1,"tags":[-0]}`, true},
			{"list element omitted and null field", structListKey, `{"x":1,"tags":[{"a":1}]}`, `{"x":1,"tags":[{"a":1,"b":null}]}`, true},
			{"list element distinct field", structListKey, `{"x":1,"tags":[{"a":1}]}`, `{"x":1,"tags":[{"a":1,"b":1}]}`, false},
			{"map field key spelling", doubleMapKey, `{"x":1,"m":{"1":1}}`, `{"x":1,"m":{"1.0":1}}`, true},
			{"map field distinct keys", doubleMapKey, `{"x":1,"m":{"1":1}}`, `{"x":1,"m":{"2":1}}`, false},
			{"variant field distinct objects", variantFieldKey, `{"x":1,"v":{"a":1}}`, `{"x":1,"v":{"b":2}}`, false},
			{"required group omitted and empty", requiredGroupKey, `{"x":1}`, `{"x":1,"g":{}}`, true},
			{"required group distinct field", requiredGroupKey, `{"x":1,"g":{}}`, `{"x":1,"g":{"a":1}}`, false},
			{"struct NaN spelling", doubleFieldKey, `{"x":"NaN"}`, `{"x":"nan"}`, true},
			{"single field omitted and null", `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64, repetitiontype=OPTIONAL"}]}`, `{}`, `{"x":null}`, true},
			{"float signed zero", `{"Tag":"name=key, type=FLOAT"}`, "0", "-0", true},
			{"double signed zero", `{"Tag":"name=key, type=DOUBLE"}`, "0", "-0", true},
			{"struct float signed zero", `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=FLOAT"}]}`, `{"x":0}`, `{"x":-0}`, true},
			{"struct double signed zero", doubleFieldKey, `{"x":0}`, `{"x":-0}`, true},
			{"double spelling", `{"Tag":"name=key, type=DOUBLE"}`, "1", "1.0", true},
			{"distinct doubles", `{"Tag":"name=key, type=DOUBLE"}`, "1", "1.5", false},
			{"string spelling", `{"Tag":"name=key, type=BYTE_ARRAY, convertedtype=UTF8"}`, "1", "1.0", false},
		} {
			t.Run(fmt.Sprintf("%v/%s", mode, tc.name), func(t *testing.T) {
				sch, err := schema.NewSchemaHandlerFromJSON(fmt.Sprintf(mapSchema, tc.key))
				require.NoError(t, err)
				row := fmt.Sprintf(`{"entries":{%q:1,%q:2}}`, tc.a, tc.b)
				_, err = MarshalJSON([]any{row}, sch, types.WithValueMode(mode))
				if !tc.duplicate {
					require.NoError(t, err)
					return
				}
				require.ErrorContains(t, err, fmt.Sprintf("duplicate MAP key: %q and %q", min(tc.a, tc.b), max(tc.a, tc.b)))
			})
		}
	}
}

func TestMarshalJSONDuplicateMapKeysWithMapField(t *testing.T) {
	const mapSchema = `{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[%s,{"Tag":"name=value, type=INT32"}]}]}`
	const mapFieldKey = `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=m, type=MAP","Fields":[{"Tag":"name=key, type=DOUBLE"},{"Tag":"name=value, type=INT64"}]}]}`
	const listOfMapsKey = `{"Tag":"name=key","Fields":[{"Tag":"name=l, type=LIST","Fields":[{"Tag":"name=element, type=MAP","Fields":[{"Tag":"name=key, type=INT64"},{"Tag":"name=value, type=INT64"}]}]}]}`
	for _, tc := range []struct {
		name, key, a, b string
		duplicate       bool
	}{
		{"same entries", mapFieldKey, `{"x":1,"m":{"1":10,"2":20,"3":30}}`, `{"m":{"1":10,"2":20,"3":30},"x":1}`, true},
		// Text order puts "0.5e1" before "10" but "5" after it.
		{"same entries spelled differently", mapFieldKey, `{"x":1,"m":{"0.5e1":1,"10":2}}`, `{"x":1,"m":{"5":1,"10":2}}`, true},
		{"same keys with other values", mapFieldKey, `{"x":1,"m":{"1":10,"2":20}}`, `{"x":1,"m":{"1":20,"2":10}}`, false},
		{"maps in a list", listOfMapsKey, `{"l":[{"1":1,"2":2},{"3":3,"4":4}]}`, `{"l":[{"2":2,"1":1},{"4":4,"3":3}]}`, true},
		{"maps in a list swapped", listOfMapsKey, `{"l":[{"1":1,"2":2},{"3":3,"4":4}]}`, `{"l":[{"3":3,"4":4},{"1":1,"2":2}]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sch, err := schema.NewSchemaHandlerFromJSON(fmt.Sprintf(mapSchema, tc.key))
			require.NoError(t, err)
			row := fmt.Sprintf(`{"entries":{%q:1,%q:2}}`, tc.a, tc.b)
			// Go map order differs from one map to the next, so every attempt must agree.
			for range 50 {
				_, err := MarshalJSON([]any{row}, sch)
				if !tc.duplicate {
					require.NoError(t, err)
					continue
				}
				require.ErrorContains(t, err, fmt.Sprintf("duplicate MAP key: %q and %q", min(tc.a, tc.b), max(tc.a, tc.b)))
			}
		})
	}
	t.Run("duplicate inside the MAP field", func(t *testing.T) {
		sch, err := schema.NewSchemaHandlerFromJSON(fmt.Sprintf(mapSchema, mapFieldKey))
		require.NoError(t, err)
		_, err = MarshalJSON([]any{fmt.Sprintf(`{"entries":{%q:1}}`, `{"x":1,"m":{"1":1,"1.0":2}}`)}, sch)
		require.ErrorContains(t, err, `duplicate MAP key: "1" and "1.0"`)
	})
}

func TestMarshalJSONNestedMapKeysStayPaired(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[{"Tag":"name=key","Fields":[{"Tag":"name=m, type=MAP","Fields":[{"Tag":"name=key","Fields":[{"Tag":"name=t, type=LIST","Fields":[{"Tag":"name=element, type=INT64"}]}]},{"Tag":"name=value, type=INT64"}]}]},{"Tag":"name=value, type=INT32"}]}]}`)
	require.NoError(t, err)
	row := fmt.Sprintf(`{"entries":{%q:1}}`, `{"m":{"{\"t\":[2,2]}":22,"{\"t\":[1]}":1,"{\"t\":[]}":0,"{\"t\":[3,1,3]}":313}}`)
	column := func(res map[string]*layout.Table, names ...string) *layout.Table {
		return res[common.PathToStr(append([]string{"Root", "Entries", "Key_value", "Key", "M", "Key_value"}, names...))]
	}
	var first []int64
	for range 20 {
		res, err := MarshalJSON([]any{row}, sch)
		require.NoError(t, err)
		elements, values := column(*res, "Key", "T", "List", "Element"), column(*res, "Value")
		require.Equal(t, []int32{0, 2, 2, 2}, values.RepetitionLevels)
		// Rebuild each entry's list: a level of 2 or less starts an entry, 3 repeats in its list.
		var lists [][]int64
		for i, rl := range elements.RepetitionLevels {
			require.Equal(t, i == 0, rl == 0)
			if rl <= 2 {
				lists = append(lists, nil)
			}
			if v, ok := elements.Values[i].(int64); ok {
				lists[len(lists)-1] = append(lists[len(lists)-1], v)
			}
		}
		require.Len(t, lists, 4)
		var order []int64
		for k, list := range lists {
			var want int64
			for _, v := range list {
				want = want*10 + v
			}
			require.Equal(t, want, values.Values[k], "entry %d lists %v", k, list)
			order = append(order, want)
		}
		if first == nil {
			first = order
		}
		require.Equal(t, first, order, "entries follow their keys, not map order")
	}
}

func TestMarshalJSONMapKeysRepeatAcrossMaps(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=maps, type=LIST","Fields":[{"Tag":"name=element, type=MAP","Fields":[{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=y, type=INT64"}]},{"Tag":"name=value, type=INT32"}]}]}]}`)
	require.NoError(t, err)
	const entries = `{"{\"x\":1,\"y\":1}":1,"{\"x\":2,\"y\":2}":2}`
	_, err = MarshalJSON([]any{`{"maps":[` + entries + `,` + entries + `]}`, `{"maps":[` + entries + `]}`}, sch)
	require.NoError(t, err)
	_, err = MarshalJSON([]any{`{"maps":[` + entries + `,{"{\"x\":1,\"y\":1}":1,"{\"y\":1,\"x\":1}":2}]}`}, sch)
	require.ErrorContains(t, err, "duplicate MAP key")

	// A large MAP leaves nothing behind for the small ones after it, whether scalar or struct keyed.
	for _, tc := range []struct {
		key  string
		name func(int) string
	}{
		{`{"Tag":"name=key, type=DOUBLE"}`, func(i int) string { return fmt.Sprint(i) }},
		{`{"Tag":"name=key","Fields":[{"Tag":"name=x, type=DOUBLE"},{"Tag":"name=y, type=INT64, repetitiontype=OPTIONAL"}]}`, func(i int) string { return fmt.Sprintf(`{"x":%d}`, i) }},
	} {
		sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[` + tc.key + `,{"Tag":"name=value, type=INT32"}]}]}`)
		require.NoError(t, err)
		name := tc.name
		large := make([]string, 20)
		for i := range large {
			large[i] = fmt.Sprintf("%q:%d", name(i), i)
		}
		small := fmt.Sprintf(`{"entries":{%q:1,%q:2}}`, name(0), name(1))
		rows := []any{`{"entries":{` + strings.Join(large, ",") + `}}`, small, small}
		_, err = MarshalJSON(rows, sch)
		require.NoError(t, err)
		_, err = MarshalJSON(append(rows, fmt.Sprintf(`{"entries":{%q:1,%q:2}}`, name(3), strings.Replace(name(3), "3", "3.0", 1))), sch)
		require.ErrorContains(t, err, "duplicate MAP key")
	}
}

func TestResetKeyMap(t *testing.T) {
	fill := func(m map[string]string, n int) {
		for i := range n {
			m[fmt.Sprint(i)] = ""
		}
	}
	addr := func(m map[string]string) unsafe.Pointer { return reflect.ValueOf(m).UnsafePointer() }
	for _, tc := range []struct {
		held, next int
		replaced   bool
	}{
		{0, 2, false},
		{8, 2, false},
		{9, 2, true},
		{1000, 300, false},
	} {
		m, peak := map[string]string{}, 0
		fill(m, tc.held)
		before := addr(m)
		got := resetKeyMap(m, &peak, tc.next)
		require.Empty(t, got)
		require.Equal(t, tc.replaced, addr(got) != before, "held %d, next %d", tc.held, tc.next)
	}

	// A map keeps the room it grew to, so MAPs that shrink 3x at a time must still replace it.
	sizes := []int{10000, 3000, 1000, 300, 100, 30, 10, 3, 2}
	m, peak, held := map[string]string{}, 0, 0
	for i, n := range sizes[:len(sizes)-1] {
		fill(m, n)
		held = max(held, n)
		next, before := sizes[i+1], addr(m)
		m = resetKeyMap(m, &peak, next)
		if addr(m) != before {
			held = next
		}
		require.LessOrEqual(t, held, 4*next, "map that held %d entries reset for %d", held, next)
	}
}

func TestMarshalJSONInvalidMapKeyField(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"}]},{"Tag":"name=value, type=INT32"}]}]}`)
	require.NoError(t, err)
	_, single := MarshalJSON([]any{`{"entries":{"{\"x\":true}":2}}`}, sch)
	require.ErrorContains(t, single, "marshal JSON primitive for entries.key_value.key.x")
	require.Equal(t, 1, strings.Count(single.Error(), "entries.key_value.key"))
	_, err = MarshalJSON([]any{`{"entries":{"{\"x\":1}":1,"{\"x\":true}":2}}`}, sch)
	require.EqualError(t, err, single.Error())

	// A MAP inside a key reads its keys once to order them, and that read reports the same error.
	sch, err = schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[{"Tag":"name=key","Fields":[{"Tag":"name=m, type=MAP","Fields":[{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"}]},{"Tag":"name=value, type=INT64"}]}]},{"Tag":"name=value, type=INT32"}]}]}`)
	require.NoError(t, err)
	_, err = MarshalJSON([]any{fmt.Sprintf(`{"entries":{%q:1}}`, `{"m":{"{\"x\":1}":1,"{\"x\":true}":2}}`)}, sch)
	require.ErrorContains(t, err, "marshal JSON primitive for entries.key_value.key.m.key_value.key.x")
	require.Equal(t, 1, strings.Count(err.Error(), "entries.key_value.key"))
}

func TestMarshalJSONMapKeysStayPaired(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=tags, type=LIST","Fields":[{"Tag":"name=element, type=INT64"}]}]},{"Tag":"name=value, type=INT64"}]}]}`)
	require.NoError(t, err)
	res, err := MarshalJSON([]any{`{"entries":{"{\"x\":1,\"tags\":[]}":10,"{\"x\":2,\"tags\":[2]}":20,"{\"x\":3,\"tags\":[3,3]}":30}}`}, sch)
	require.NoError(t, err)
	column := func(names ...string) *layout.Table {
		return (*res)[common.PathToStr(append([]string{"Root", "Entries", "Key_value"}, names...))]
	}
	x, tags, value := column("Key", "X"), column("Key", "Tags", "List", "Element"), column("Value")
	require.Equal(t, []int32{0, 1, 1}, x.RepetitionLevels)
	require.Equal(t, []int32{0, 1, 1}, value.RepetitionLevels)
	elements := map[int64]int{}
	for i, rl := range tags.RepetitionLevels {
		require.Equal(t, rl == 0, i == 0)
		if v, ok := tags.Values[i].(int64); ok {
			elements[v]++
		}
	}
	require.Equal(t, map[int64]int{2: 1, 3: 2}, elements)
	for i := range x.Values {
		require.Equal(t, x.Values[i].(int64)*10, value.Values[i])
	}
}

func TestAppendKeyValue(t *testing.T) {
	encode := func(value any) string { return string(appendKeyValue(nil, value)) }
	for _, tc := range []struct {
		a, b  any
		equal bool
	}{
		{nil, "", false},
		{"ab", "a", false},
		{int32(1), int32(2), false},
		{int64(1), int64(1), true},
		{true, false, false},
		{float32(0), float32(math.Copysign(0, -1)), true},
		{0.0, math.Copysign(0, -1), true},
		{float32(1), float32(1.5), false},
		{[]byte{1}, []byte{1}, true},
		{[]byte{1}, "\x01", false},
	} {
		require.Equal(t, tc.equal, encode(tc.a) == encode(tc.b), "%#v and %#v", tc.a, tc.b)
	}
}

// BenchmarkMarshalJSONMapKeys writes 100 rows of a 50-entry MAP per key kind; nestedN keys hold
// MAPs N levels deep.
// Compare two commits with: go test ./marshal -run '^$' -bench MarshalJSONMapKeys -count 5
func BenchmarkMarshalJSONMapKeys(b *testing.B) {
	for _, tc := range []struct {
		name, key string
		format    func(int) string
	}{
		{"string", `{"Tag":"name=key, type=BYTE_ARRAY, convertedtype=UTF8"}`, func(i int) string { return fmt.Sprintf("key%d", i) }},
		{"int64", `{"Tag":"name=key, type=INT64"}`, func(i int) string { return fmt.Sprint(i) }},
		{"struct", `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=y, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"}]}`, func(i int) string { return fmt.Sprintf(`{"x":%d,"y":"v%d"}`, i, i) }},
		{"nested1", nestedMapKey(1), func(i int) string { return nestedMapKeyName(1, i) }},
		{"nested4", nestedMapKey(4), func(i int) string { return nestedMapKeyName(4, i) }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[` + tc.key + `,{"Tag":"name=value, type=INT32"}]}]}`)
			require.NoError(b, err)
			entries := make([]string, 50)
			for i := range entries {
				entries[i] = fmt.Sprintf("%q:%d", tc.format(i), i)
			}
			rows := slices.Repeat([]any{`{"entries":{` + strings.Join(entries, ",") + `}}`}, 100)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := MarshalJSON(rows, sch); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkMarshalJSONMapKeysAfterLargeMap writes 10000 two-entry MAPs after one 10000-entry MAP
// (abrupt), or after MAPs that shrink from 10000 entries by about 3x each (gradual).
func BenchmarkMarshalJSONMapKeysAfterLargeMap(b *testing.B) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[{"Tag":"name=key, type=BYTE_ARRAY, convertedtype=UTF8"},{"Tag":"name=value, type=INT32"}]}]}`)
	require.NoError(b, err)
	mapRow := func(n int) any {
		entries := make([]string, n)
		for i := range entries {
			entries[i] = fmt.Sprintf(`"key%d":%d`, i, i)
		}
		return `{"entries":{` + strings.Join(entries, ",") + `}}`
	}
	for _, tc := range []struct {
		name  string
		sizes []int
	}{
		{"abrupt", []int{10000}},
		{"gradual", []int{10000, 3000, 1000, 300, 100, 30, 10, 3}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var rows []any
			for _, n := range tc.sizes {
				rows = append(rows, mapRow(n))
			}
			rows = append(rows, slices.Repeat([]any{mapRow(2)}, 10000)...)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := MarshalJSON(rows, sch); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// nestedMapKey is a struct key whose field m is a MAP keyed the same way, depth levels down.
func nestedMapKey(depth int) string {
	if depth == 0 {
		return `{"Tag":"name=key, type=INT64"}`
	}
	return `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=m, type=MAP","Fields":[` + nestedMapKey(depth-1) + `,{"Tag":"name=value, type=INT64"}]}]}`
}

// nestedMapKeyName is the property name of key i for nestedMapKey, with two entries at each level.
func nestedMapKeyName(depth, i int) string {
	if depth == 0 {
		return fmt.Sprint(i)
	}
	return fmt.Sprintf(`{"x":%d,"m":{%q:0,%q:1}}`, i, nestedMapKeyName(depth-1, 0), nestedMapKeyName(depth-1, 1))
}
