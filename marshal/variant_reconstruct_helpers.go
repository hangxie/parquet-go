package marshal

import (
	"fmt"

	"github.com/hangxie/parquet-go/v3/types"
)

func toByteSlice(val any, label string) ([]byte, error) {
	if val == nil {
		return nil, nil
	}
	switch v := val.(type) {
	case []byte:
		return v, nil
	case string:
		return []byte(v), nil
	default:
		return nil, fmt.Errorf("unexpected %s type: %T", label, v)
	}
}

var defaultVariantMetadata = []byte{0x01, 0x00, 0x00}

func resolveMetadata(val any, fallback []byte) ([]byte, error) {
	b, err := toByteSlice(val, "metadata")
	if err != nil {
		return nil, fmt.Errorf("resolve variant metadata: %w", err)
	}
	if len(b) > 0 {
		return b, nil
	}
	if len(fallback) > 0 {
		return fallback, nil
	}
	return defaultVariantMetadata, nil
}

type elementMetadata [][]byte

func (m elementMetadata) at(i int) []byte {
	// A single enclosing VARIANT supplies the dictionary for all its repeated children.
	if len(m) == 1 {
		return m[0]
	}
	if i < len(m) {
		return m[i]
	}
	return defaultVariantMetadata
}

func metadataForElements(values []any, inherited elementMetadata) (elementMetadata, error) {
	if len(values) == 0 {
		return inherited, nil
	}
	result := make(elementMetadata, len(values))
	for i, value := range values {
		meta, err := resolveMetadata(value, inherited.at(i))
		if err != nil {
			return nil, fmt.Errorf("variant element %d metadata: %w", i, err)
		}
		result[i] = meta
	}
	return result, nil
}

func isVariantResultNull(v types.Variant) bool {
	return len(v.Value) == 0 || (len(v.Value) == 1 && v.Value[0] == 0)
}

func buildVariantResults(maxLen int, valueValues, typedValueValues []any, metadata elementMetadata) ([]types.Variant, error) {
	results := make([]types.Variant, maxLen)
	for i := range maxLen {
		elMetadata := metadata.at(i)
		var err error
		var elValue []byte
		if i < len(valueValues) && valueValues[i] != nil {
			elValue, err = toByteSlice(valueValues[i], "value")
			if err != nil {
				return nil, fmt.Errorf("variant element %d value: %w", i, err)
			}
		}

		var elTypedValue any
		if i < len(typedValueValues) {
			elTypedValue = typedValueValues[i]
		}

		v, vErr := types.ReconstructVariant(elMetadata, elValue, elTypedValue)
		if vErr != nil {
			results[i] = types.Variant{Metadata: elMetadata, Value: types.EncodeVariantNull()}
		} else {
			results[i] = v
		}
	}
	return results, nil
}

func variantResultsToAny(results []types.Variant, isRepeated bool) (any, error) {
	if isRepeated {
		anyResults := make([]any, len(results))
		for i, v := range results {
			if isVariantResultNull(v) {
				anyResults[i] = nil
			} else {
				anyResults[i] = v
			}
		}
		return anyResults, nil
	}
	v := results[0]
	if isVariantResultNull(v) {
		return nil, nil
	}
	return v, nil
}

func reconstructElementVariant(elementMap map[string]any, metadata []byte) any {
	var elMetadata []byte
	metadataSet := false
	if raw, ok := elementMap["Metadata"]; ok {
		switch v := raw.(type) {
		case []byte:
			elMetadata = v
			metadataSet = true
		case string:
			elMetadata = []byte(v)
			metadataSet = true
		}
	}
	if !metadataSet {
		if len(metadata) > 0 {
			elMetadata = metadata
		} else {
			elMetadata = defaultVariantMetadata
		}
	}
	elValue, _ := elementMap["Value"].([]byte)
	elTypedValue := elementMap["Typed_value"]
	v, _ := types.ReconstructVariant(elMetadata, elValue, elTypedValue)
	return v
}

func elementFromMap(elementMap map[string]any, metadata []byte) any {
	_, hasMetadata := elementMap["Metadata"]
	_, hasValue := elementMap["Value"]
	_, hasTypedValue := elementMap["Typed_value"]
	if hasMetadata || hasValue || hasTypedValue {
		return reconstructElementVariant(elementMap, metadata)
	}
	if len(elementMap) == 1 {
		for name, v := range elementMap {
			if name == "Value" || name == "Typed_value" {
				return v
			}
			return elementMap
		}
	}
	return elementMap
}
