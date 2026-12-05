package types

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"strings"
)

// formatDecimal formats an int64 unscaled value with the given scale as a decimal string
func formatDecimal(unscaled int64, scale int) string {
	return formatDecimal128(big.NewInt(unscaled), scale)
}

// formatDecimal128 formats a big.Int unscaled value with the given scale as a decimal string
func formatDecimal128(unscaled *big.Int, scale int) string {
	if scale == 0 {
		return unscaled.String()
	}

	r := new(big.Rat).SetInt(unscaled)
	divisor := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
	r.Quo(r, new(big.Rat).SetInt(divisor))

	result := r.FloatString(scale)

	// Remove trailing zeros after decimal point
	result = strings.TrimRight(result, "0")
	result = strings.TrimRight(result, ".")

	return result
}

// Primitive payload widths exclude the header. Strings and binary have a length prefix.
var primitiveLayouts = [...]struct {
	name  string
	width int
}{
	variantPrimitiveNull:              {"null", 0},
	variantPrimitiveTrue:              {"true", 0},
	variantPrimitiveFalse:             {"false", 0},
	variantPrimitiveInt8:              {"int8", 1},
	variantPrimitiveInt16:             {"int16", 2},
	variantPrimitiveInt32:             {"int32", 4},
	variantPrimitiveInt64:             {"int64", 8},
	variantPrimitiveDouble:            {"double", 8},
	variantPrimitiveDecimal4:          {"decimal4", 5},
	variantPrimitiveDecimal8:          {"decimal8", 9},
	variantPrimitiveDecimal16:         {"decimal16", 17},
	variantPrimitiveDate:              {"date", 4},
	variantPrimitiveTimestampMicro:    {"timestamp", 8},
	variantPrimitiveTimestampNTZMicro: {"timestamp", 8},
	variantPrimitiveFloat:             {"float", 4},
	variantPrimitiveBinary:            {"binary", -1},
	variantPrimitiveString:            {"string", -1},
	variantPrimitiveTimeNTZ:           {"time", 8},
	variantPrimitiveTimestampNano:     {"timestamp", 8},
	variantPrimitiveTimestampNTZNano:  {"timestamp", 8},
	variantPrimitiveUUID:              {"UUID", 16},
}

func primitivePayloadSize(data []byte, primitiveType uint8) (int, error) {
	if int(primitiveType) >= len(primitiveLayouts) {
		return 0, fmt.Errorf("unknown variant primitive type: %d", primitiveType)
	}
	layout := primitiveLayouts[primitiveType]
	if layout.width >= 0 {
		if layout.width > len(data) {
			return 0, fmt.Errorf("not enough data for %s", layout.name)
		}
		return layout.width, nil
	}
	if len(data) < 4 {
		return 0, fmt.Errorf("not enough data for %s length", layout.name)
	}
	size := binary.LittleEndian.Uint32(data)
	if uint64(size) > uint64(len(data)-4) {
		return 0, fmt.Errorf("%s length exceeds data", layout.name)
	}
	return 4 + int(size), nil
}

// renderPrimitive converts a validated primitive payload to its Go representation.
func renderPrimitive(data []byte, primitiveType uint8) any {
	switch primitiveType {
	case variantPrimitiveTrue, variantPrimitiveFalse:
		return primitiveType == variantPrimitiveTrue
	case variantPrimitiveInt8:
		return int8(data[0])
	case variantPrimitiveInt16:
		return int16(binary.LittleEndian.Uint16(data))
	case variantPrimitiveInt32:
		return int32(binary.LittleEndian.Uint32(data))
	case variantPrimitiveInt64:
		return int64(binary.LittleEndian.Uint64(data))
	case variantPrimitiveDouble:
		return math.Float64frombits(binary.LittleEndian.Uint64(data))
	case variantPrimitiveFloat:
		return math.Float32frombits(binary.LittleEndian.Uint32(data))
	case variantPrimitiveDate:
		return ConvertDateLogicalValue(int32(binary.LittleEndian.Uint32(data)))
	case variantPrimitiveTimestampMicro, variantPrimitiveTimestampNTZMicro:
		return TIMESTAMP_MICROSToISO8601(int64(binary.LittleEndian.Uint64(data)), primitiveType == variantPrimitiveTimestampMicro)
	case variantPrimitiveTimestampNano, variantPrimitiveTimestampNTZNano:
		return TIMESTAMP_NANOSToISO8601(int64(binary.LittleEndian.Uint64(data)), primitiveType == variantPrimitiveTimestampNano)
	case variantPrimitiveTimeNTZ:
		micros := int64(binary.LittleEndian.Uint64(data))
		hours := micros / 3600000000
		micros %= 3600000000
		minutes := micros / 60000000
		micros %= 60000000
		return fmt.Sprintf("%02d:%02d:%02d.%06d", hours, minutes, micros/1000000, micros%1000000)
	case variantPrimitiveDecimal4:
		return formatDecimal(int64(int32(binary.LittleEndian.Uint32(data[1:]))), int(data[0]))
	case variantPrimitiveDecimal8:
		return formatDecimal(int64(binary.LittleEndian.Uint64(data[1:])), int(data[0]))
	case variantPrimitiveDecimal16:
		return formatDecimal128(readLittleEndianInt128(data[1:]), int(data[0]))
	case variantPrimitiveUUID:
		return ConvertUUIDValue(data)
	case variantPrimitiveString:
		return string(data[4:])
	case variantPrimitiveBinary:
		return base64.StdEncoding.EncodeToString(data[4:])
	default: // variantPrimitiveNull
		return nil
	}
}
