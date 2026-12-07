package marshal

import (
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/internal/columnpath"
	"github.com/hangxie/parquet-go/v3/internal/layout"
	"github.com/hangxie/parquet-go/v3/schema"
)

// mapKeyTracker rejects distinct property names that write the same Parquet key,
// such as reordered struct fields, which a reader would otherwise collapse into one entry.
type mapKeyTracker struct {
	columns []*layout.Table
	starts  []int
	values  map[any]string
	seen    map[string]string
	// The most entries values and seen have held: maps keep that room when cleared.
	valuesPeak, seenPeak int
	id                   []byte

	// For a MAP inside a key: where its keys begin, each key's id, and where each ends per column.
	base    []int
	written []writtenKey
	ends    []int
	scratch layout.Table
}

type writtenKey struct {
	id    string
	key   reflect.Value
	index int
}

// mapKeyWriter writes the key at position j of a MAP and everything under it.
type mapKeyWriter func(j int, key reflect.Value, stack []*Node) ([]*Node, error)

// writeMapKeys writes keys in turn and rejects two that write the same key; it may reorder keys.
func (d *jsonRowDecoder) writeMapKeys(keys []reflect.Value, keyPath string, sh *schema.SchemaHandler, res map[string]*layout.Table, stack []*Node, writeKey mapKeyWriter) ([]*Node, error) {
	if len(keys) == 1 {
		return writeKey(0, keys[0], stack)
	}
	tracker := d.keyTracker(keyPath, res, len(keys))
	// Inside another MAP's key, entry order is part of that key, so it cannot be Go map order.
	sorted := d.keyDepth > 0
	for j, key := range keys {
		tracker.begin()
		var err error
		if stack, err = writeKey(j, key, stack); err != nil {
			return nil, err
		}
		if sorted {
			err = tracker.record(key)
		} else {
			err = tracker.add(key.String())
		}
		if err != nil {
			return nil, fmt.Errorf("at %s: %w", columnpath.FromInternal(sh.InPathToExPath, keyPath), err)
		}
	}
	if sorted {
		tracker.reorder(keys)
	}
	return stack, nil
}

// keyTracker returns the tracker for one MAP's keys, reset for a new set of n entries.
func (d *jsonRowDecoder) keyTracker(keyPath string, res map[string]*layout.Table, n int) *mapKeyTracker {
	// A key never contains its own MAP, so a tracker kept per key path is never in use twice.
	if t, ok := d.keyTrackers[keyPath]; ok {
		t.values = resetKeyMap(t.values, &t.valuesPeak, n)
		t.seen = resetKeyMap(t.seen, &t.seenPeak, n)
		t.written, t.ends = t.written[:0], t.ends[:0]
		return t
	}
	var paths []string
	for path := range res {
		if common.IsChildPath(keyPath, path) {
			paths = append(paths, path)
		}
	}
	slices.Sort(paths)
	t := &mapKeyTracker{starts: make([]int, len(paths)), values: map[any]string{}, seen: map[string]string{}}
	for _, path := range paths {
		t.columns = append(t.columns, res[path])
	}
	if d.keyTrackers == nil {
		d.keyTrackers = map[string]*mapKeyTracker{}
	}
	d.keyTrackers[keyPath] = t
	return t
}

// resetKeyMap empties m for n keys, replacing it when it has held many more since it was made.
func resetKeyMap[K comparable](m map[K]string, peak *int, n int) map[K]string {
	// A map keeps the room it grew to, and clearing walks all of it, so one large MAP would tax
	// every small one after it. Comparing with the last MAP alone misses MAPs that shrink slowly.
	*peak = max(*peak, len(m))
	if *peak > 4*n {
		*peak = n
		return make(map[K]string, n)
	}
	clear(m)
	return m
}

// begin marks where the next key's values start in each key column.
func (t *mapKeyTracker) begin() {
	for i, column := range t.columns {
		t.starts[i] = len(column.Values)
	}
}

// add compares what the key named name wrote since begin with the keys before it.
func (t *mapKeyTracker) add(name string) error {
	// One non-null value is the whole key: its definition level is the column's maximum and
	// its repetition level is not compared. Keys of any other shape never equal such a key.
	if len(t.columns) == 1 && len(t.columns[0].Values) == t.starts[0]+1 {
		if value, ok := scalarKeyValue(t.columns[0].Values[t.starts[0]]); ok {
			if prev, ok := t.values[value]; ok {
				return duplicateMapKey(prev, name)
			}
			t.values[value] = name
			return nil
		}
	}
	id := t.identity()
	if prev, ok := t.seen[string(id)]; ok {
		return duplicateMapKey(prev, name)
	}
	t.seen[string(id)] = name
	return nil
}

// record checks the key written since begin like add, and keeps what reorder needs.
func (t *mapKeyTracker) record(key reflect.Value) error {
	if len(t.written) == 0 {
		t.base = append(t.base[:0], t.starts...)
	}
	id := string(t.identity())
	if prev, ok := t.seen[id]; ok {
		return duplicateMapKey(prev, key.String())
	}
	t.seen[id] = key.String()
	t.written = append(t.written, writtenKey{id: id, key: key, index: len(t.written)})
	for _, column := range t.columns {
		t.ends = append(t.ends, len(column.Values))
	}
	return nil
}

// reorder moves the recorded keys' values into the order of their ids, and keys with them.
func (t *mapKeyTracker) reorder(keys []reflect.Value) {
	slices.SortFunc(t.written, func(a, b writtenKey) int { return strings.Compare(a.id, b.id) })
	n, buf := len(t.columns), &t.scratch
	for i, column := range t.columns {
		// Only the first value of each key repeats at the MAP's level: the very first key's
		// at the MAP's own level, every later one's at the level of a further entry.
		firstRL, nextRL := column.RepetitionLevels[t.base[i]], column.RepetitionLevels[t.ends[i]]
		buf.Values, buf.DefinitionLevels, buf.RepetitionLevels = buf.Values[:0], buf.DefinitionLevels[:0], buf.RepetitionLevels[:0]
		for _, w := range t.written {
			from, to := t.base[i], t.ends[w.index*n+i]
			if w.index > 0 {
				from = t.ends[(w.index-1)*n+i]
			}
			buf.RepetitionLevels = append(buf.RepetitionLevels, nextRL)
			buf.RepetitionLevels = append(buf.RepetitionLevels, column.RepetitionLevels[from+1:to]...)
			buf.Values = append(buf.Values, column.Values[from:to]...)
			buf.DefinitionLevels = append(buf.DefinitionLevels, column.DefinitionLevels[from:to]...)
		}
		buf.RepetitionLevels[0] = firstRL
		copy(column.Values[t.base[i]:], buf.Values)
		copy(column.DefinitionLevels[t.base[i]:], buf.DefinitionLevels)
		copy(column.RepetitionLevels[t.base[i]:], buf.RepetitionLevels)
	}
	for j, w := range t.written {
		keys[j] = w.key
	}
}

// identity encodes what the key wrote since begin, except each column's first repetition level.
func (t *mapKeyTracker) identity() []byte {
	id := t.id[:0]
	for i, column := range t.columns {
		for j := t.starts[i]; j < len(column.Values); j++ {
			id = strconv.AppendInt(id, int64(column.DefinitionLevels[j]), 10)
			// The first value repeats at the MAP's level for the first entry only.
			if j > t.starts[i] {
				id = strconv.AppendInt(append(id, '/'), int64(column.RepetitionLevels[j]), 10)
			}
			id = appendKeyValue(append(id, ' '), column.Values[j])
			id = append(id, ';')
		}
		id = append(id, '|')
	}
	t.id = id
	return id
}

func duplicateMapKey(a, b string) error {
	return fmt.Errorf("duplicate MAP key: %q and %q", min(a, b), max(a, b))
}

// scalarKeyValue returns value as a Go map key, or false when appendKeyValue must compare it.
func scalarKeyValue(value any) (any, bool) {
	switch v := value.(type) {
	case string, int32, int64, bool:
		return v, true
	case float32:
		// A NaN never equals itself as a map key, while appendKeyValue matches every NaN.
		return v, v == v
	case float64:
		return v, v == v
	}
	return nil, false
}

func appendKeyValue(id []byte, value any) []byte {
	switch v := value.(type) {
	case nil:
		return append(id, 'n')
	case string:
		id = strconv.AppendInt(append(id, 's'), int64(len(v)), 10)
		return append(append(id, ':'), v...)
	case int32:
		return strconv.AppendInt(append(id, 'i'), int64(v), 10)
	case int64:
		return strconv.AppendInt(append(id, 'i'), v, 10)
	case bool:
		return strconv.AppendBool(append(id, 'b'), v)
	case float32:
		// Go map keys treat the two zeros as equal, so negative zero is written as zero.
		if v == 0 {
			v = 0
		}
		return strconv.AppendFloat(append(id, 'f'), float64(v), 'g', -1, 32)
	case float64:
		if v == 0 {
			v = 0
		}
		return strconv.AppendFloat(append(id, 'f'), v, 'g', -1, 64)
	default:
		return fmt.Appendf(id, "%T %#v", v, v)
	}
}
