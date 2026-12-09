package types

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/hangxie/parquet-go/v3/common"
)

// IntervalToString formats a 12-byte Parquet INTERVAL as months, days and seconds.
func IntervalToString(interval []byte) string {
	return FormatInterval(interval)
}

// FormatInterval formats a 12-byte INTERVAL string or byte slice, returning an empty string for any other length.
func FormatInterval[T ~string | ~[]byte](interval T) string {
	if len(interval) != 12 {
		return ""
	}

	months := binary.LittleEndian.Uint32([]byte(interval[0:4]))
	days := binary.LittleEndian.Uint32([]byte(interval[4:8]))
	milliseconds := binary.LittleEndian.Uint32([]byte(interval[8:12]))

	// Convert milliseconds to seconds with decimals
	seconds := float64(milliseconds) / 1000.0

	// Format as \"XX mon XX day XX.xxx sec\"
	var parts []string
	if months > 0 {
		parts = append(parts, fmt.Sprintf("%d mon", months))
	}
	if days > 0 {
		parts = append(parts, fmt.Sprintf("%d day", days))
	}
	if seconds > 0 || len(parts) == 0 {
		parts = append(parts, fmt.Sprintf("%.3f sec", seconds))
	}

	return strings.Join(parts, " ")
}

// ParseIntervalString parses an interval string like \"2 mon 3 day 4.500 sec\" and returns 12-byte binary
func ParseIntervalString(s string) (string, error) {
	var months, days, millis uint32

	s = strings.TrimSpace(s)
	if s == "" {
		// Return zero interval
		result := make([]byte, 12)
		return string(result), nil
	}

	parts := strings.Fields(s)
	for i := 0; i < len(parts); i += 2 {
		if i+1 >= len(parts) {
			return "", fmt.Errorf("invalid interval format: %s", s)
		}

		value := parts[i]
		unit := strings.ToLower(parts[i+1])

		// Each component is read over its whole field. fmt.Sscanf took what it could and
		// reported nothing for the rest, so "2abc mon" scanned as 2 and "0x10 mon" as 0.
		switch {
		case strings.HasPrefix(unit, "mon"):
			v, err := strconv.ParseUint(value, 10, 32)
			if err != nil {
				return "", fmt.Errorf("invalid months value: %s", value)
			}
			months = uint32(v)
		case strings.HasPrefix(unit, "day"):
			v, err := strconv.ParseUint(value, 10, 32)
			if err != nil {
				return "", fmt.Errorf("invalid days value: %s", value)
			}
			days = uint32(v)
		case strings.HasPrefix(unit, "sec"):
			v, err := strconv.ParseFloat(value, 64)
			if err != nil {
				return "", fmt.Errorf("invalid seconds value: %s", value)
			}
			// converting a negative, NaN or overflowing float to uint32 is undefined in Go
			// and wraps in practice, so reject what the millisecond field cannot hold.
			// Check v before rounding: math.Round(-0.4) is -0, which is not < 0.
			if math.IsNaN(v) || v < 0 {
				return "", fmt.Errorf("seconds out of range: %s", value)
			}
			// round rather than truncate: the second form of an exact millisecond scales
			// back to a hair under it, e.g. 524763.700 sec to 524763699.99999994
			ms := math.Round(v * 1000)
			if ms > math.MaxUint32 {
				return "", fmt.Errorf("seconds out of range: %s", value)
			}
			millis = uint32(ms)
		default:
			return "", fmt.Errorf("unknown interval unit: %s", unit)
		}
	}

	// Convert to binary: months (4 bytes) + days (4 bytes) + milliseconds (4 bytes)
	result := make([]byte, 12)
	binary.LittleEndian.PutUint32(result[0:4], months)
	binary.LittleEndian.PutUint32(result[4:8], days)
	binary.LittleEndian.PutUint32(result[8:12], millis)

	return string(result), nil
}

// convertIntervalValue handles INTERVAL to formatted string conversion.
func convertIntervalValue(val any) (any, error) {
	if val == nil {
		return nil, nil
	}

	b, ok := valueBytes(val)
	if !ok {
		return val, errUnrenderable("INTERVAL", "value is %T, not bytes", val)
	}
	if len(b) != common.IntervalByteLen {
		return val, errUnrenderable("INTERVAL", "is %d bytes, must be %d", len(b), common.IntervalByteLen)
	}
	return IntervalToString(b), nil
}
