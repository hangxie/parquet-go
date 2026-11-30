package schematree

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-go/v3/common"
	"github.com/hangxie/parquet-go/v3/parquet"
)

func TestValidate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		elements []*parquet.SchemaElement
		want     string
	}{
		{"empty", nil, "empty schema"},
		{"nil-element", []*parquet.SchemaElement{nil}, "element 0 is nil"},
		{"outside-root", []*parquet.SchemaElement{{}, {}}, "outside the root subtree"},
		{"negative", []*parquet.SchemaElement{{NumChildren: common.ToPtr(int32(-1))}}, "negative num_children"},
		{"missing-child", []*parquet.SchemaElement{{NumChildren: common.ToPtr(int32(2))}, {}}, "1 unfulfilled child"},
		{"complete", []*parquet.SchemaElement{{NumChildren: common.ToPtr(int32(1))}, {}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := Validate(tc.elements)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}
}
