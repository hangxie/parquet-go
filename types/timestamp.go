package types

import (
	"fmt"
	"math"
	"time"

	"github.com/hangxie/parquet-go/v3/parquet"
)

// timestampTime preserves the wall-clock fields of an unadjusted timestamp in UTC.
func timestampTime(t time.Time, adjustedToUTC bool) time.Time {
	if adjustedToUTC {
		return t
	}
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
}

const localTimestampLayout = "2006-01-02T15:04:05"

func formatTimestamp(t time.Time, layout string, adjustedToUTC bool) string {
	if adjustedToUTC {
		layout += "Z"
	}
	return t.Format(layout)
}

// TimeToTIMESTAMP_MILLIS encodes the instant if adjustedToUTC or the input's wall-clock fields otherwise.
func TimeToTIMESTAMP_MILLIS(t time.Time, adjustedToUTC bool) int64 {
	return timestampTime(t, adjustedToUTC).UnixMilli()
}

// TIMESTAMP_MILLISToTime returns the instant or local wall-clock fields using time.UTC for both.
func TIMESTAMP_MILLISToTime(millis int64, _ bool) time.Time {
	return time.UnixMilli(millis).UTC()
}

// TIMESTAMP_MILLISToISO8601 formats the timestamp with a Z suffix only when adjustedToUTC is true.
func TIMESTAMP_MILLISToISO8601(millis int64, adjustedToUTC bool) string {
	return formatTimestamp(TIMESTAMP_MILLISToTime(millis, adjustedToUTC), localTimestampLayout+".000", adjustedToUTC)
}

// TimeToTIMESTAMP_MICROS encodes the instant if adjustedToUTC or the input's wall-clock fields otherwise.
func TimeToTIMESTAMP_MICROS(t time.Time, adjustedToUTC bool) int64 {
	return timestampTime(t, adjustedToUTC).UnixMicro()
}

// TIMESTAMP_MICROSToTime returns the instant or local wall-clock fields using time.UTC for both.
func TIMESTAMP_MICROSToTime(micros int64, _ bool) time.Time {
	return time.UnixMicro(micros).UTC()
}

// TIMESTAMP_MICROSToISO8601 formats the timestamp with a Z suffix only when adjustedToUTC is true.
func TIMESTAMP_MICROSToISO8601(micros int64, adjustedToUTC bool) string {
	return formatTimestamp(TIMESTAMP_MICROSToTime(micros, adjustedToUTC), localTimestampLayout+".000000", adjustedToUTC)
}

// TimeToTIMESTAMP_NANOS encodes the instant if adjustedToUTC or the input's wall-clock fields otherwise; the result is undefined if what it encodes, read as UTC, is outside 1677-09-21 to 2262-04-11.
func TimeToTIMESTAMP_NANOS(t time.Time, adjustedToUTC bool) int64 {
	return timestampTime(t, adjustedToUTC).UnixNano()
}

// TIMESTAMP_NANOSToTime returns the instant or local wall-clock fields using time.UTC for both.
func TIMESTAMP_NANOSToTime(nanos int64, _ bool) time.Time {
	return time.Unix(0, nanos).UTC()
}

// TIMESTAMP_NANOSToISO8601 formats the timestamp with a Z suffix only when adjustedToUTC is true.
func TIMESTAMP_NANOSToISO8601(nanos int64, adjustedToUTC bool) string {
	return formatTimestamp(TIMESTAMP_NANOSToTime(nanos, adjustedToUTC), localTimestampLayout+".000000000", adjustedToUTC)
}

// ConvertTimestampValue handles timestamp conversion to ISO8601 format.
func ConvertTimestampValue(val any, convertedType parquet.ConvertedType) any {
	if val == nil {
		return nil
	}

	switch convertedType {
	case parquet.ConvertedType_TIMESTAMP_MILLIS:
		if v, ok := valueInt64(val); ok {
			return TIMESTAMP_MILLISToISO8601(v, true)
		}
	case parquet.ConvertedType_TIMESTAMP_MICROS:
		if v, ok := valueInt64(val); ok {
			return TIMESTAMP_MICROSToISO8601(v, true)
		}
	}

	return val
}

func convertTimestampLogicalValue(val any, timestamp *parquet.TimestampType) any {
	if val == nil || timestamp == nil {
		return nil
	}

	v, ok := valueInt64(val)
	if !ok {
		return val
	}

	adjustedToUTC := timestamp.IsAdjustedToUTC
	if timestamp.Unit != nil {
		if timestamp.Unit.IsSetMILLIS() {
			return TIMESTAMP_MILLISToISO8601(v, adjustedToUTC)
		}
		if timestamp.Unit.IsSetMICROS() {
			return TIMESTAMP_MICROSToISO8601(v, adjustedToUTC)
		}
		if timestamp.Unit.IsSetNANOS() {
			return TIMESTAMP_NANOSToISO8601(v, adjustedToUTC)
		}
	}

	return TIMESTAMP_MILLISToISO8601(v, adjustedToUTC)
}

// nanosecondsRepresentable reports whether t is inside the window a nanosecond count can
// address, roughly 1678 to 2262, outside which UnixNano wraps. Only NANOS is that narrow.
func nanosecondsRepresentable(t time.Time) bool {
	return !t.Before(minNanosecondTime) && !t.After(maxNanosecondTime)
}

var (
	minNanosecondTime = time.Unix(0, math.MinInt64)
	maxNanosecondTime = time.Unix(0, math.MaxInt64)
)

// hasTimestampUnit reports whether the annotation names a unit this package can read. A
// thrift union naming an unknown member decodes with no field set, saying as little as nil.
func hasTimestampUnit(ts *parquet.TimestampType) bool {
	return ts != nil && ts.Unit != nil &&
		(ts.Unit.IsSetMILLIS() || ts.Unit.IsSetMICROS() || ts.Unit.IsSetNANOS())
}

// timestampLabel names a TIMESTAMP by its unit, so both spellings report alike.
func timestampLabel(ts *parquet.TimestampType) string {
	switch {
	case ts.Unit.IsSetNANOS():
		return "TIMESTAMP_NANOS"
	case ts.Unit.IsSetMICROS():
		return "TIMESTAMP_MICROS"
	case ts.Unit.IsSetMILLIS():
		return "TIMESTAMP_MILLIS"
	}
	return "TIMESTAMP"
}

func strToTimestampLogical(s string, ts *parquet.TimestampType) (any, error) {
	if hasTimestampUnit(ts) {
		t, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			// A zone-less text has no offset to apply, so a UTC-adjusted column takes it as UTC.
			t, err = time.Parse(localTimestampLayout, s)
		}
		if err == nil {
			t = timestampTime(t, ts.IsAdjustedToUTC)
			switch {
			case ts.Unit.IsSetNANOS():
				if !nanosecondsRepresentable(t) {
					return nil, fmt.Errorf("TIMESTAMP_NANOS %q is outside the range a nanosecond count can hold", s)
				}
				return t.UnixNano(), nil
			case ts.Unit.IsSetMICROS():
				return t.UnixMicro(), nil
			case ts.Unit.IsSetMILLIS():
				return t.UnixMilli(), nil
			}
		}
		return strToTickCount(s, timestampLabel(ts))
	}
	return nil, fmt.Errorf("timestamp unit not set")
}
