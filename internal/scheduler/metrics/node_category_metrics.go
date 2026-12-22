package metrics

import (
	"slices"
	"sort"
	"strings"

	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
)

const (
	taintCategoryUnspecified = ""
	taintCategoryUser        = "user"
	taintCategoryUnknown     = "unknown"
	nodeCategoryNone         = "none"
)

// CategoriseNodeByTaints classifies reported taint metadata for node metrics:
//   - If any admin taints exist, it returns their unique categories (as configured
//     in the executor's taint categorisation) sorted and joined by ",".
//   - Otherwise, it returns "user" if any taint has the user category or is
//     user-facing with no category.
//   - Otherwise, it returns "none". Unknown taints are ignored.
func CategoriseNodeByTaints(taints []internaltypes.NodeTaint) string {
	hasUserTaints := false
	var adminCategories []string
	for _, taint := range taints {
		switch category := taint.GetCategory(); {
		case category == taintCategoryUser || (category == taintCategoryUnspecified && taint.GetUserFacing()):
			hasUserTaints = true
		case category != taintCategoryUnspecified && category != taintCategoryUnknown:
			// Any other non-empty category is administrator-defined.
			adminCategories = append(adminCategories, category)
		default:
			// Unknown taints do not contribute to the group type.
		}
	}

	if len(adminCategories) > 0 {
		sort.Strings(adminCategories)
		return strings.Join(slices.Compact(adminCategories), ",")
	}
	if hasUserTaints {
		return taintCategoryUser
	}

	return nodeCategoryNone
}
