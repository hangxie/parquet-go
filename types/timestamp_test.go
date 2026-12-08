package types

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/parquet"
)

func TestConvertTimestampValue_Nil(t *testing.T) {
	result := ConvertTimestampValue(nil, parquet.ConvertedType_TIMESTAMP_MILLIS)
	require.Nil(t, result)
}

func TestConvertTimestampValue_MillisNonInt64(t *testing.T) {
	// non-int64 value should be returned as-is
	result := ConvertTimestampValue("not-an-int", parquet.ConvertedType_TIMESTAMP_MILLIS)
	require.Equal(t, "not-an-int", result)
}

func TestConvertTimestampValue_Millis(t *testing.T) {
	// Epoch in millis = 0 → 1970-01-01T00:00:00Z
	result := ConvertTimestampValue(int64(0), parquet.ConvertedType_TIMESTAMP_MILLIS)
	require.IsType(t, "", result)
	require.Contains(t, result.(string), "1970-01-01")
}

func TestConvertTimestampValue_Micros(t *testing.T) {
	result := ConvertTimestampValue(int64(0), parquet.ConvertedType_TIMESTAMP_MICROS)
	require.IsType(t, "", result)
	require.Contains(t, result.(string), "1970-01-01")
}

func TestConvertTimestampValue_NamedInt64(t *testing.T) {
	type ticks int64
	require.Equal(t, "2023-11-14T22:13:20.123Z", ConvertTimestampValue(ticks(1700000000123), parquet.ConvertedType_TIMESTAMP_MILLIS))
	require.Equal(t, "2023-11-14T22:13:20.123456Z", ConvertTimestampValue(ticks(1700000000123456), parquet.ConvertedType_TIMESTAMP_MICROS))
	type narrow int32
	require.Equal(t, narrow(0), ConvertTimestampValue(narrow(0), parquet.ConvertedType_TIMESTAMP_MILLIS))
}

func TestConvertTimestampValue_UnknownConvertedType(t *testing.T) {
	// For an unsupported ConvertedType, return value unchanged
	result := ConvertTimestampValue(int64(12345), parquet.ConvertedType_INT_8)
	require.Equal(t, int64(12345), result)
}

func TestTimestampWritersRejectWideYears(t *testing.T) {
	physical := parquet.TypePtr(parquet.Type_INT64)
	for _, column := range []struct {
		name      string
		converted *parquet.ConvertedType
		logical   *parquet.LogicalType
		suffix    string
	}{
		{"local millis", nil, createTimestampLogicalType(true, false, false, false), ".000"},
		{"UTC micros", parquet.ConvertedTypePtr(parquet.ConvertedType_TIMESTAMP_MICROS), nil, ".000000Z"},
	} {
		for _, year := range []string{"10000", "-0001", "-1199"} {
			t.Run(column.name+"/"+year, func(t *testing.T) {
				input := year + "-01-01T00:00:00" + column.suffix
				_, err := StrToParquetTypeWithLogical(input, physical, column.converted, column.logical, 0, 0)
				require.ErrorContains(t, err, input)
				_, err = JSONTypeToParquetTypeWithLogical(reflect.ValueOf(input), physical, column.converted, column.logical, 0, 0)
				require.ErrorContains(t, err, input)
			})
		}
	}
}

func TestTimestampMillisWideDates(t *testing.T) {
	for _, tc := range []struct {
		text   string
		millis int64
	}{
		{"2300-01-01T00:00:00.000Z", 10413792000000},
		{"9999-12-31T23:59:59.999Z", 253402300799999},
	} {
		t.Run(tc.text, func(t *testing.T) {
			instant, err := time.Parse(time.RFC3339Nano, tc.text)
			require.NoError(t, err)
			require.Equal(t, tc.millis, TimeToTIMESTAMP_MILLIS(instant, true))
			require.Equal(t, tc.text, TIMESTAMP_MILLISToISO8601(tc.millis, true))
		})
	}
}

func TestTimestampConversions(t *testing.T) {
	loc, err := time.LoadLocation("America/Los_Angeles")
	require.NoError(t, err)
	for _, unit := range []struct {
		name      string
		encode    func(time.Time, bool) int64
		decode    func(int64, bool) time.Time
		ticks     func(time.Time) int64
		precision time.Duration
	}{
		{"millis", TimeToTIMESTAMP_MILLIS, TIMESTAMP_MILLISToTime, time.Time.UnixMilli, time.Millisecond},
		{"micros", TimeToTIMESTAMP_MICROS, TIMESTAMP_MICROSToTime, time.Time.UnixMicro, time.Microsecond},
		{"nanos", TimeToTIMESTAMP_NANOS, TIMESTAMP_NANOSToTime, time.Time.UnixNano, time.Nanosecond},
	} {
		t.Run(unit.name, func(t *testing.T) {
			dates := []time.Time{
				time.Date(2023, 7, 1, 0, 0, 0, 123456789, loc),
				time.Date(1969, 12, 31, 23, 59, 59, 999999999, time.UTC),
			}
			if unit.precision != time.Nanosecond {
				for _, year := range []int{1600, 2300, 9999} {
					dates = append(dates, time.Date(year, 12, 31, 0, 0, 0, 123456789, time.UTC))
				}
			}
			for _, input := range dates {
				for _, adjusted := range []bool{false, true} {
					want := input.UTC()
					if !adjusted {
						want = time.Date(input.Year(), input.Month(), input.Day(), input.Hour(), input.Minute(), input.Second(), input.Nanosecond(), time.UTC)
					}
					ticks := unit.ticks(want)
					require.Equal(t, ticks, unit.encode(input, adjusted), "%v adjusted=%v", input, adjusted)
					require.Equal(t, want.Truncate(unit.precision), unit.decode(ticks, adjusted))
				}
			}
		})
	}
}

// TestTimeToTIMESTAMP_NANOSRange pins the ends of the range the README documents for TimeToTIMESTAMP_NANOS.
func TestTimeToTIMESTAMP_NANOSRange(t *testing.T) {
	first := time.Date(1677, 9, 21, 0, 12, 43, 145224192, time.UTC)
	last := time.Date(2262, 4, 11, 23, 47, 16, 854775807, time.UTC)
	require.Equal(t, time.Unix(0, math.MinInt64).UTC(), first)
	require.Equal(t, time.Unix(0, math.MaxInt64).UTC(), last)
	for _, adjusted := range []bool{false, true} {
		require.Equal(t, int64(math.MinInt64), TimeToTIMESTAMP_NANOS(first, adjusted))
		require.Equal(t, int64(math.MaxInt64), TimeToTIMESTAMP_NANOS(last, adjusted))
		require.Equal(t, last, TIMESTAMP_NANOSToTime(TimeToTIMESTAMP_NANOS(last, adjusted), adjusted))
	}

	// A local timestamp encodes its wall-clock fields, so the range applies to them, not to the instant.
	east, west := time.FixedZone("UTC+1", 3600), time.FixedZone("UTC-1", -3600)
	lastEast := time.Date(2262, 4, 11, 23, 47, 16, 854775807, east)
	firstWest := time.Date(1677, 9, 21, 0, 12, 43, 145224192, west)
	require.Equal(t, int64(math.MaxInt64), TimeToTIMESTAMP_NANOS(lastEast, false))
	require.Equal(t, int64(math.MinInt64), TimeToTIMESTAMP_NANOS(firstWest, false))
	require.Equal(t, int64(math.MaxInt64)-int64(time.Hour), TimeToTIMESTAMP_NANOS(lastEast, true))
	require.Equal(t, int64(math.MinInt64)+int64(time.Hour), TimeToTIMESTAMP_NANOS(firstWest, true))

	// 2262-04-12T00:00:00+01:00 is inside the range as an instant but past it as wall-clock fields.
	pastEast := time.Date(2262, 4, 12, 0, 0, 0, 0, east)
	wallClock := time.Date(pastEast.Year(), pastEast.Month(), pastEast.Day(), pastEast.Hour(), pastEast.Minute(), pastEast.Second(), pastEast.Nanosecond(), time.UTC)
	require.False(t, pastEast.After(last))
	require.True(t, wallClock.After(last))
	require.Equal(t, pastEast.UnixNano(), TimeToTIMESTAMP_NANOS(pastEast, true))

	int64T := parquet.Type_INT64
	got, err := StrToParquetTypeWithLogical("2262-04-12T00:00:00+01:00", &int64T, nil, createTimestampLogicalType(false, false, true, true), 0, 0)
	require.NoError(t, err)
	require.Equal(t, pastEast.UnixNano(), got)
	_, err = StrToParquetTypeWithLogical("2262-04-12T00:00:00+01:00", &int64T, nil, createTimestampLogicalType(false, false, true, false), 0, 0)
	require.ErrorContains(t, err, "outside the range a nanosecond count can hold")
}

// TestTimestampSpellingsAgree covers the two ways a TIMESTAMP can be annotated. The logical
// one kept fmt.Sscanf, so it stored "123abc" as 123 where the converted one rejected it.
func TestTimestampSpellingsAgree(t *testing.T) {
	int64T := parquet.Type_INT64

	units := []struct {
		name  string
		cT    parquet.ConvertedType
		logic *parquet.LogicalType
	}{
		{"MILLIS", parquet.ConvertedType_TIMESTAMP_MILLIS, createTimestampLogicalType(true, false, false, true)},
		{"MICROS", parquet.ConvertedType_TIMESTAMP_MICROS, createTimestampLogicalType(false, true, false, true)},
	}

	for _, unit := range units {
		t.Run(unit.name, func(t *testing.T) {
			cT := parquet.ConvertedTypePtr(unit.cT)

			for _, text := range []string{"123abc", "1.5", "NaN", ""} {
				_, logicalErr := StrToParquetTypeWithLogical(text, &int64T, nil, unit.logic, 0, 0)
				_, convertedErr := StrToParquetTypeWithLogical(text, &int64T, cT, nil, 0, 0)
				require.Error(t, logicalErr, "logical %q", text)
				require.Error(t, convertedErr, "converted %q", text)
			}

			// A value both spellings hold reads the same, in either form.
			for _, text := range []string{"1699999999999", "-1", " 42 ", "2023-12-25T00:00:00Z"} {
				fromLogical, err := StrToParquetTypeWithLogical(text, &int64T, nil, unit.logic, 0, 0)
				require.NoError(t, err, "logical %q", text)
				fromConverted, err := StrToParquetTypeWithLogical(text, &int64T, cT, nil, 0, 0)
				require.NoError(t, err, "converted %q", text)
				require.Equal(t, fromConverted, fromLogical, "%q", text)
			}
		})
	}

	// NANOS has no converted spelling, but its tick count is scanned the same way.
	nanos := createTimestampLogicalType(false, false, true, true)
	_, err := StrToParquetTypeWithLogical("123abc", &int64T, nil, nanos, 0, 0)
	require.ErrorContains(t, err, `parse TIMESTAMP_NANOS "123abc"`)
}

// TestTimestampUnsetUnit covers a TIMESTAMP whose unit union carries no field, as a file
// naming an unknown unit decodes. It says as little as a missing unit, so both behave alike.
func TestTimestampUnsetUnit(t *testing.T) {
	int64T := parquet.Type_INT64

	unsetUnion := parquet.NewLogicalType()
	unsetUnion.TIMESTAMP = &parquet.TimestampType{IsAdjustedToUTC: true, Unit: parquet.NewTimeUnit()}
	nilUnit := parquet.NewLogicalType()
	nilUnit.TIMESTAMP = &parquet.TimestampType{IsAdjustedToUTC: true}

	for name, lT := range map[string]*parquet.LogicalType{"unset union": unsetUnion, "nil unit": nilUnit} {
		t.Run(name, func(t *testing.T) {
			// The bare tick count the column stores is read as the column's own INT64.
			got, err := StrToParquetTypeWithLogical("12345", &int64T, nil, lT, 0, 0)
			require.NoError(t, err)
			require.Equal(t, int64(12345), got)

			// Timestamp text cannot be scaled without a unit, and both spellings say so
			// the same way.
			_, err = StrToParquetTypeWithLogical("2023-12-25T00:00:00Z", &int64T, nil, lT, 0, 0)
			require.ErrorContains(t, err, `parse INT64 "2023-12-25T00:00:00Z"`)
		})
	}
}

// TestTimestampRangeBeyondNanoseconds covers timestamps outside the nanosecond window,
// roughly 1678 to 2262. Scaling every unit from UnixNano wrapped there, storing
// "2300-01-01T00:00:00Z" in a MILLIS column as a count reading back as 1715.
func TestTimestampRangeBeyondNanoseconds(t *testing.T) {
	int64T := parquet.Type_INT64

	units := []struct {
		name string
		cT   parquet.ConvertedType
		lT   *parquet.LogicalType
		want func(time.Time) int64
	}{
		{"MILLIS", parquet.ConvertedType_TIMESTAMP_MILLIS, createTimestampLogicalType(true, false, false, true), time.Time.UnixMilli},
		{"MICROS", parquet.ConvertedType_TIMESTAMP_MICROS, createTimestampLogicalType(false, true, false, true), time.Time.UnixMicro},
	}

	for _, unit := range units {
		t.Run(unit.name, func(t *testing.T) {
			cT := parquet.ConvertedTypePtr(unit.cT)
			for _, text := range []string{
				"2300-01-01T00:00:00Z",      // past the nanosecond ceiling
				"1600-01-01T00:00:00Z",      // before its floor
				"1969-12-31T23:59:59.9995Z", // sub-unit precision below the epoch
				"2023-12-25T00:00:00Z",      // well inside it
			} {
				parsed, err := time.Parse(time.RFC3339Nano, text)
				require.NoError(t, err)

				fromConverted, err := StrToParquetTypeWithLogical(text, &int64T, cT, nil, 0, 0)
				require.NoError(t, err, text)
				require.Equal(t, unit.want(parsed), fromConverted, text)

				fromLogical, err := StrToParquetTypeWithLogical(text, &int64T, nil, unit.lT, 0, 0)
				require.NoError(t, err, text)
				require.Equal(t, fromConverted, fromLogical, text)
			}
		})
	}

	// NANOS genuinely cannot hold those instants, so it reports them instead of wrapping.
	nanos := createTimestampLogicalType(false, false, true, true)
	for _, text := range []string{"2300-01-01T00:00:00Z", "1600-01-01T00:00:00Z"} {
		_, err := StrToParquetTypeWithLogical(text, &int64T, nil, nanos, 0, 0)
		require.ErrorContains(t, err, "outside the range a nanosecond count can hold", text)
	}

	got, err := StrToParquetTypeWithLogical("2023-12-25T00:00:00Z", &int64T, nil, nanos, 0, 0)
	require.NoError(t, err)
	require.Equal(t, int64(1703462400000000000), got)
}
