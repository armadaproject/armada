package label

import (
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
)

// MatchNodeSelectorTerms reports whether nodeLabels match nodeSelector, which
// callers build once with nodeaffinity.NewLazyErrorNodeSelector and reuse.
func MatchNodeSelectorTerms(nodeLabels map[string]string, nodeSelector *nodeaffinity.LazyErrorNodeSelector) (bool, error) {
	return nodeSelector.Match(
		&v1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Labels: nodeLabels,
			},
		},
	)
}
