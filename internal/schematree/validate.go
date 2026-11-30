package schematree

import (
	"fmt"

	"github.com/hangxie/parquet-go/v3/parquet"
)

// Validate checks that the elements describe exactly one complete root subtree.
func Validate(elements []*parquet.SchemaElement) error {
	if len(elements) == 0 {
		return fmt.Errorf("malformed schema: empty schema")
	}
	// Each element fills one pending slot and opens a slot for each child.
	// Use int64 because several int32 child counts can exceed the int32 range.
	pending := int64(1)
	for i, element := range elements {
		if element == nil {
			return fmt.Errorf("malformed schema: element %d is nil", i)
		}
		if pending == 0 {
			return fmt.Errorf("malformed schema: element %d (%q) is outside the root subtree", i, element.Name)
		}
		children := element.GetNumChildren()
		if children < 0 {
			return fmt.Errorf("malformed schema: element %d (%q) has negative num_children %d", i, element.Name, children)
		}
		pending += int64(children) - 1
	}
	if pending != 0 {
		return fmt.Errorf("malformed schema: %d unfulfilled child slots at end of schema", pending)
	}
	return nil
}
