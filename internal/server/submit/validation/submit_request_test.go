package validation

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/pointer"

	"github.com/armadaproject/armada/internal/common/constants"
	armadaresource "github.com/armadaproject/armada/internal/common/resource"
	"github.com/armadaproject/armada/internal/server/configuration"
	"github.com/armadaproject/armada/pkg/api"
)

func TestValidateHasPodSpec(t *testing.T) {
	tests := map[string]struct {
		req           *api.JobSubmitRequestItem
		expectSuccess bool
	}{
		"single podspec in podspec field": {
			req: &api.JobSubmitRequestItem{
				PodSpec: &v1.PodSpec{},
			},
			expectSuccess: true,
		},
		"single podspec in podspecs field": {
			req: &api.JobSubmitRequestItem{
				PodSpecs: []*v1.PodSpec{{}},
			},
			expectSuccess: true,
		},
		"multiple podspecs in podspecs field": {
			req: &api.JobSubmitRequestItem{
				PodSpecs: []*v1.PodSpec{{}, {}},
			},
			expectSuccess: false,
		},
		"podspecs and podspec": {
			req: &api.JobSubmitRequestItem{
				PodSpec:  &v1.PodSpec{},
				PodSpecs: []*v1.PodSpec{{}},
			},
			expectSuccess: false,
		},
		"no podspec": {
			req:           &api.JobSubmitRequestItem{},
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateHasPodSpec(tc.req, configuration.SubmissionConfig{})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateAffinity(t *testing.T) {
	tests := map[string]struct {
		req           *api.JobSubmitRequestItem
		expectSuccess bool
	}{
		"No affinity": {
			req: &api.JobSubmitRequestItem{
				PodSpec: &v1.PodSpec{},
			},
			expectSuccess: true,
		},
		"valid affinity": {
			req: &api.JobSubmitRequestItem{
				PodSpec: podSpecFromNodeSelector(v1.NodeSelectorRequirement{
					Key:      "bar",
					Operator: v1.NodeSelectorOpIn,
					Values:   []string{"bar"},
				}),
			},
			expectSuccess: true,
		},
		"invalid affinity": {
			req: &api.JobSubmitRequestItem{
				PodSpec: podSpecFromNodeSelector(v1.NodeSelectorRequirement{
					Key:      "/keys_cant_start_with_a_slash",
					Operator: v1.NodeSelectorOpIn,
					Values:   []string{"bar"},
				}),
			},
			expectSuccess: false,
		},
		"PreferredDuringSchedulingIgnoredDuringExecution not allowed": {
			req: &api.JobSubmitRequestItem{
				PodSpec: &v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							PreferredDuringSchedulingIgnoredDuringExecution: []v1.PreferredSchedulingTerm{
								{},
							},
						},
					},
				},
			},
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateAffinity(tc.req, configuration.SubmissionConfig{})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateGangs(t *testing.T) {
	tests := map[string]struct {
		jobRequests   []*api.JobSubmitRequestItem
		expectSuccess bool
	}{
		"no gang jobs": {
			jobRequests:   []*api.JobSubmitRequestItem{{}, {}},
			expectSuccess: true,
		},
		"complete gang job of cardinality 1 with no minimum cardinality provided": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(1),
					},
				},
			},
			expectSuccess: true,
		},
		"empty gangId": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "",
						constants.GangCardinalityAnnotation: strconv.Itoa(1),
					},
				},
			},
			expectSuccess: false,
		},
		"set fail fast flag - true": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(2),
						constants.FailFastAnnotation:        "true",
					},
				},
			},
			expectSuccess: true,
		},
		"set fail fast flag - false": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(2),
						constants.FailFastAnnotation:        "false",
					},
				},
			},
			expectSuccess: false,
		},
		"complete gang job of cardinality 3": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(3),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(3),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(3),
					},
				},
			},
			expectSuccess: true,
		},
		"two complete gangs": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "bar",
						constants.GangCardinalityAnnotation: strconv.Itoa(2),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(3),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(3),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(3),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "bar",
						constants.GangCardinalityAnnotation: strconv.Itoa(2),
					},
				},
			},
			expectSuccess: true,
		},
		"one complete and one incomplete gang are passed through": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "bar",
						constants.GangCardinalityAnnotation: strconv.Itoa(2),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(3),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(3),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "bar",
						constants.GangCardinalityAnnotation: strconv.Itoa(2),
					},
				},
			},
			expectSuccess: true,
		},
		"missing cardinality": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "bar",
						constants.GangCardinalityAnnotation: strconv.Itoa(2),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation: "bar",
					},
				},
			},
			expectSuccess: false,
		},
		"invalid cardinality": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "bar",
						constants.GangCardinalityAnnotation: "not an int",
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation: "not an int",
					},
				},
			},
			expectSuccess: false,
		},
		"zero cardinality": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "bar",
						constants.GangCardinalityAnnotation: "0",
					},
				},
			},
			expectSuccess: false,
		},
		"negative cardinality": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "bar",
						constants.GangCardinalityAnnotation: "-1",
					},
				},
			},
			expectSuccess: false,
		},
		"inconsistent cardinality": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "bar",
						constants.GangCardinalityAnnotation: strconv.Itoa(2),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(3),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(3),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "bar",
						constants.GangCardinalityAnnotation: strconv.Itoa(2),
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "foo",
						constants.GangCardinalityAnnotation: strconv.Itoa(2),
					},
				},
			},
			expectSuccess: false,
		},
		"inconsistent PriorityClassName": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "bar",
						constants.GangCardinalityAnnotation: strconv.Itoa(2),
					},
					PodSpec: &v1.PodSpec{
						PriorityClassName: "baz",
					},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:          "bar",
						constants.GangCardinalityAnnotation: strconv.Itoa(2),
					},
					PodSpec: &v1.PodSpec{
						PriorityClassName: "zab",
					},
				},
			},
			expectSuccess: false,
		},
		"inconsistent NodeUniformityLabel": {
			jobRequests: []*api.JobSubmitRequestItem{
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:                  "bar",
						constants.GangCardinalityAnnotation:         strconv.Itoa(2),
						constants.GangNodeUniformityLabelAnnotation: "foo",
					},
					PodSpec: &v1.PodSpec{},
				},
				{
					Annotations: map[string]string{
						constants.GangIdAnnotation:                  "bar",
						constants.GangCardinalityAnnotation:         strconv.Itoa(2),
						constants.GangNodeUniformityLabelAnnotation: "bar",
					},
					PodSpec: &v1.PodSpec{},
				},
			},
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateGangs(
				&api.JobSubmitRequest{JobRequestItems: tc.jobRequests},
				configuration.SubmissionConfig{})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateIngresses(t *testing.T) {
	tests := map[string]struct {
		req           *api.JobSubmitRequestItem
		expectSuccess bool
	}{
		"no ingress": {
			req:           &api.JobSubmitRequestItem{},
			expectSuccess: true,
		},
		"valid ingress": {
			req: &api.JobSubmitRequestItem{
				Ingress: []*api.IngressConfig{
					{
						Type: api.IngressType_Ingress,
						Ports: []uint32{
							5,
						},
					},
				},
			},
			expectSuccess: true,
		},
		"multiple ingress": {
			req: &api.JobSubmitRequestItem{
				Ingress: []*api.IngressConfig{
					{
						Type: api.IngressType_Ingress,
						Ports: []uint32{
							5,
						},
					},
					{
						Type: api.IngressType_Ingress,
						Ports: []uint32{
							6,
						},
					},
				},
			},
			expectSuccess: true,
		},
		"multiple ports": {
			req: &api.JobSubmitRequestItem{
				Ingress: []*api.IngressConfig{
					{
						Type: api.IngressType_Ingress,
						Ports: []uint32{
							5, 6,
						},
					},
				},
			},
			expectSuccess: true,
		},
		"no ports": {
			req: &api.JobSubmitRequestItem{
				Ingress: []*api.IngressConfig{
					{
						Type:  api.IngressType_Ingress,
						Ports: []uint32{},
					},
				},
			},
			expectSuccess: false,
		},
		"duplicate ports": {
			req: &api.JobSubmitRequestItem{
				Ingress: []*api.IngressConfig{
					{
						Type: api.IngressType_Ingress,
						Ports: []uint32{
							5, 6, 5,
						},
					},
				},
			},
			expectSuccess: false,
		},
		"duplicate ports on different ingresses": {
			req: &api.JobSubmitRequestItem{
				Ingress: []*api.IngressConfig{
					{
						Type: api.IngressType_Ingress,
						Ports: []uint32{
							5,
						},
					},
					{
						Type: api.IngressType_Ingress,
						Ports: []uint32{
							5,
						},
					},
				},
			},
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateIngresses(tc.req, configuration.SubmissionConfig{})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateNamespace(t *testing.T) {
	tests := map[string]struct {
		req           *api.JobSubmitRequestItem
		expectSuccess bool
	}{
		"good namespace": {
			req: &api.JobSubmitRequestItem{
				Namespace: "my-namespace",
			},
			expectSuccess: true,
		},
		"missing namespace": {
			req:           &api.JobSubmitRequestItem{},
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateHasNamespace(tc.req, configuration.SubmissionConfig{})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateHasJobSetId(t *testing.T) {
	tests := map[string]struct {
		req           *api.JobSubmitRequest
		expectSuccess bool
	}{
		"no job set id": {
			req:           &api.JobSubmitRequest{},
			expectSuccess: false,
		},
		"has any job set id": {
			req: &api.JobSubmitRequest{
				JobSetId: "job_set_id",
			},
			expectSuccess: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateHasJobSetId(tc.req, configuration.SubmissionConfig{})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateJobSetIdLength(t *testing.T) {
	tests := map[string]struct {
		req           *api.JobSubmitRequest
		expectSuccess bool
	}{
		"job set id of 1023 chars valid": {
			req: &api.JobSubmitRequest{
				JobSetId: strings.Repeat("a", 1023),
			},
			expectSuccess: true,
		},
		"job set id of 1024 chars invalid": {
			req: &api.JobSubmitRequest{
				JobSetId: strings.Repeat("a", 1024),
			},
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateJobSetIdLength(tc.req, configuration.SubmissionConfig{})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateJobSetIdStorable(t *testing.T) {
	tests := map[string]struct {
		req           *api.JobSubmitRequest
		expectSuccess bool
	}{
		"plain job set id valid": {
			req:           &api.JobSubmitRequest{JobSetId: "job_set_id"},
			expectSuccess: true,
		},
		"job set id with NUL byte invalid": {
			req:           &api.JobSubmitRequest{JobSetId: "job\x00set"},
			expectSuccess: false,
		},
		"job set id with invalid UTF-8 invalid": {
			req:           &api.JobSubmitRequest{JobSetId: "job\xffset"},
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateJobSetIdStorable(tc.req, configuration.SubmissionConfig{})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidatePriceBand(t *testing.T) {
	tests := map[string]struct {
		req           *api.JobSubmitRequestItem
		expectSuccess bool
	}{
		"no price band": {
			req:           &api.JobSubmitRequestItem{},
			expectSuccess: true,
		},
		"valid price band - lowercase": {
			req: &api.JobSubmitRequestItem{
				Annotations: map[string]string{constants.JobPriceBand: "a"},
			},
			expectSuccess: true,
		},
		"valid price band - uppercase": {
			req: &api.JobSubmitRequestItem{
				Annotations: map[string]string{constants.JobPriceBand: "A"},
			},
			expectSuccess: true,
		},
		"invalid price band": {
			req: &api.JobSubmitRequestItem{
				Annotations: map[string]string{constants.JobPriceBand: "z"},
			},
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validatePriceBand(tc.req, configuration.SubmissionConfig{})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidatePodSpecSize(t *testing.T) {
	defaultPodSpec := &v1.PodSpec{
		Volumes: []v1.Volume{
			{
				Name: "foo",
			},
		},
	}

	defaultPodSpecSize := uint(defaultPodSpec.Size())

	tests := map[string]struct {
		req            *api.JobSubmitRequestItem
		expectSuccess  bool
		maxPodSpecSize uint
	}{
		"valid podspec in podspec": {
			req:            &api.JobSubmitRequestItem{PodSpec: defaultPodSpec},
			maxPodSpecSize: defaultPodSpecSize,
			expectSuccess:  true,
		},
		"valid podspec in podspecs": {
			req:            &api.JobSubmitRequestItem{PodSpecs: []*v1.PodSpec{defaultPodSpec}},
			maxPodSpecSize: defaultPodSpecSize,
			expectSuccess:  true,
		},
		"invalid podspec in podspec": {
			req:            &api.JobSubmitRequestItem{PodSpec: defaultPodSpec},
			maxPodSpecSize: defaultPodSpecSize - 1,
			expectSuccess:  false,
		},
		"invalid podspec in podspecs": {
			req:            &api.JobSubmitRequestItem{PodSpecs: []*v1.PodSpec{defaultPodSpec}},
			maxPodSpecSize: defaultPodSpecSize - 1,
			expectSuccess:  false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validatePodSpecSize(tc.req, configuration.SubmissionConfig{MaxPodSpecSizeBytes: tc.maxPodSpecSize})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidatePorts(t *testing.T) {
	tests := map[string]struct {
		req           *api.JobSubmitRequestItem
		expectSuccess bool
	}{
		"no ports": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				Containers: []v1.Container{
					{},
				},
			}},
			expectSuccess: true,
		},
		"single port": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				Containers: []v1.Container{
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 80},
						},
					},
				},
			}},
			expectSuccess: true,
		},
		"multiple ports": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				Containers: []v1.Container{
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 80},
							{ContainerPort: 8080},
						},
					},
				},
			}},
			expectSuccess: true,
		},
		"multiple containers": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				Containers: []v1.Container{
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 80},
						},
					},
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 8080},
						},
					},
				},
			}},
			expectSuccess: true,
		},
		"duplicate port": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				Containers: []v1.Container{
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 80},
							{ContainerPort: 80},
						},
					},
				},
			}},
			expectSuccess: false,
		},
		"duplicate port over multiple containers": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				Containers: []v1.Container{
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 80},
						},
					},
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 80},
						},
					},
				},
			}},
			expectSuccess: false,
		},
		"init container with unique port": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				InitContainers: []v1.Container{
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 8080},
						},
					},
				},
				Containers: []v1.Container{
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 80},
						},
					},
				},
			}},
			expectSuccess: true,
		},
		"duplicate port between init container and container": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				InitContainers: []v1.Container{
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 80},
						},
					},
				},
				Containers: []v1.Container{
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 80},
						},
					},
				},
			}},
			expectSuccess: false,
		},
		"duplicate port across multiple init containers": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				InitContainers: []v1.Container{
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 80},
						},
					},
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 80},
						},
					},
				},
				Containers: []v1.Container{{}},
			}},
			expectSuccess: false,
		},
		"init containers only with unique ports": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				InitContainers: []v1.Container{
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 80},
						},
					},
					{
						Ports: []v1.ContainerPort{
							{ContainerPort: 8080},
						},
					},
				},
				Containers: []v1.Container{{}},
			}},
			expectSuccess: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validatePorts(tc.req, configuration.SubmissionConfig{})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidatePriorityClasses(t *testing.T) {
	defaultAllowedPriorityClasses := map[string]bool{
		"pc1": true,
	}

	tests := map[string]struct {
		req             *api.JobSubmitRequestItem
		priorityClasses map[string]bool
		expectSuccess   bool
	}{
		"empty priority class": {
			req:             &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{}},
			priorityClasses: defaultAllowedPriorityClasses,
			expectSuccess:   true,
		},
		"valid priority class": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				PriorityClassName: "pc1",
			}},
			priorityClasses: defaultAllowedPriorityClasses,
			expectSuccess:   true,
		},
		"invalid priority class": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				PriorityClassName: "notValid",
			}},
			priorityClasses: defaultAllowedPriorityClasses,
			expectSuccess:   false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validatePriorityClasses(tc.req, configuration.SubmissionConfig{
				AllowedPriorityClassNames: tc.priorityClasses,
			})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateClientId(t *testing.T) {
	tests := map[string]struct {
		req           *api.JobSubmitRequestItem
		expectSuccess bool
	}{
		"no client id": {
			req:           &api.JobSubmitRequestItem{},
			expectSuccess: true,
		},
		"client id of  100 chars is fine": {
			req: &api.JobSubmitRequestItem{
				ClientId: strings.Repeat("a", 100),
			},
			expectSuccess: true,
		},
		"client id over 100 chars is forbidden": {
			req: &api.JobSubmitRequestItem{
				ClientId: strings.Repeat("a", 101),
			},
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateClientId(tc.req, configuration.SubmissionConfig{})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateQueue(t *testing.T) {
	tests := map[string]struct {
		req           *api.JobSubmitRequest
		expectSuccess bool
	}{
		"good queue": {
			req: &api.JobSubmitRequest{
				Queue: "my-queue",
			},
			expectSuccess: true,
		},
		"missing queue": {
			req:           &api.JobSubmitRequest{},
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateHasQueue(tc.req, configuration.SubmissionConfig{})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateResources(t *testing.T) {
	oneCpu := v1.ResourceList{
		v1.ResourceCPU: resource.MustParse("1"),
	}

	twoCpu := v1.ResourceList{
		v1.ResourceCPU: resource.MustParse("2"),
	}

	negativeOneCpu := v1.ResourceList{
		v1.ResourceCPU: resource.MustParse("-1"),
	}

	tests := map[string]struct {
		containers                           []v1.Container
		minJobResources                      v1.ResourceList
		maxOversubscriptionByResourceRequest map[string]float64
		expectSuccess                        bool
	}{
		"Requests Missing": {
			containers: []v1.Container{{
				Resources: v1.ResourceRequirements{
					Limits: oneCpu,
				},
			}},
			expectSuccess: false,
		},
		"Limits Missing": {
			containers: []v1.Container{{
				Resources: v1.ResourceRequirements{
					Requests: oneCpu,
				},
			}},
			expectSuccess: false,
		},
		"Limits Less Than Request": {
			containers: []v1.Container{{
				Resources: v1.ResourceRequirements{
					Requests: twoCpu,
					Limits:   oneCpu,
				},
			}},
			expectSuccess: false,
			maxOversubscriptionByResourceRequest: map[string]float64{
				"cpu": 2.0,
			},
		},
		"Limits And Requests specify different resources": {
			containers: []v1.Container{{
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{
						v1.ResourceCPU: resource.MustParse("1"),
					},
					Limits: v1.ResourceList{
						v1.ResourceCPU:    resource.MustParse("1"),
						v1.ResourceMemory: resource.MustParse("2Gi"),
					},
				},
			}},
			expectSuccess: false,
			maxOversubscriptionByResourceRequest: map[string]float64{
				"cpu":    2.0,
				"memory": 2.0,
			},
		},
		"Requests and limits different with MaxResourceOversubscriptionByResourceRequest undefined": {
			containers: []v1.Container{{
				Resources: v1.ResourceRequirements{
					Requests: oneCpu,
					Limits:   twoCpu,
				},
			}},
			expectSuccess: false,
		},
		"Requests and limits different, passes MaxResourceOversubscriptionByResourceRequest": {
			containers: []v1.Container{{
				Resources: v1.ResourceRequirements{
					Requests: oneCpu,
					Limits:   twoCpu,
				},
			}},
			maxOversubscriptionByResourceRequest: map[string]float64{
				"cpu": 2.0,
			},
			expectSuccess: true,
		},
		"Requests and limits different, fails MaxResourceOversubscriptionByResourceRequest": {
			containers: []v1.Container{{
				Resources: v1.ResourceRequirements{
					Requests: oneCpu,
					Limits:   twoCpu,
				},
			}},
			expectSuccess: false,
			maxOversubscriptionByResourceRequest: map[string]float64{
				"cpu": 1.9,
			},
		},
		"Negative resources request": {
			containers: []v1.Container{{
				Resources: v1.ResourceRequirements{
					Requests: negativeOneCpu,
					Limits:   oneCpu,
				},
			}},
			expectSuccess: false,
		},
		"Negative resource limit": {
			containers: []v1.Container{{
				Resources: v1.ResourceRequirements{
					Requests: oneCpu,
					Limits:   negativeOneCpu,
				},
			}},
			expectSuccess: false,
		},
		"Negative resources": {
			containers: []v1.Container{{
				Resources: v1.ResourceRequirements{
					Requests: negativeOneCpu,
					Limits:   negativeOneCpu,
				},
			}},
			expectSuccess: false,
		},
		"Request and limits the same": {
			containers: []v1.Container{{
				Resources: v1.ResourceRequirements{
					Requests: oneCpu,
					Limits:   oneCpu,
				},
			}},
			expectSuccess: true,
		},
		"Request and limits the same with two containers": {
			containers: []v1.Container{
				{
					Resources: v1.ResourceRequirements{
						Requests: oneCpu,
						Limits:   oneCpu,
					},
				},
				{
					Resources: v1.ResourceRequirements{
						Requests: twoCpu,
						Limits:   twoCpu,
					},
				},
			},
			expectSuccess: true,
		},
	}
	for name, tc := range tests {
		runTest := func(name string, req *api.JobSubmitRequestItem) {
			t.Run(name, func(t *testing.T) {
				submitConfg := configuration.SubmissionConfig{}
				if tc.maxOversubscriptionByResourceRequest != nil {
					submitConfg.MaxOversubscriptionByResourceRequest = tc.maxOversubscriptionByResourceRequest
				}
				err := validateResources(req, submitConfg)
				if tc.expectSuccess {
					assert.NoError(t, err)
				} else {
					assert.Error(t, err)
				}
			})
		}

		// Run the tests for a request with main containers, a request with init containers and a request containing both
		runTest(name+" - main containers", reqWithContainers(nil, tc.containers))
		runTest(name+" - init containers", reqWithContainers(tc.containers, nil))
		runTest(name+" - combined containers", reqWithContainers(tc.containers, tc.containers))
	}
}

func TestValidatePodLevelResourcesEnabled(t *testing.T) {
	oneCpu := v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}

	tests := map[string]struct {
		req             *api.JobSubmitRequestItem
		podLevelEnabled bool
		expectSuccess   bool
	}{
		"no pod-level block, feature disabled": {
			req:           &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{Containers: []v1.Container{{Name: "main"}}}},
			expectSuccess: true,
		},
		"pod-level block rejected when feature disabled": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				Containers: []v1.Container{{Name: "main"}},
				Resources:  &v1.ResourceRequirements{Requests: oneCpu, Limits: oneCpu},
			}},
			expectSuccess: false,
		},
		"pod-level block accepted when feature enabled": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				Containers: []v1.Container{{Name: "main"}},
				Resources:  &v1.ResourceRequirements{Requests: oneCpu, Limits: oneCpu},
			}},
			podLevelEnabled: true,
			expectSuccess:   true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validatePodLevelResourcesEnabled(tc.req, configuration.SubmissionConfig{
				PodLevelResources: tc.podLevelEnabled,
			})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.EqualError(t, err, "pod-level resources (podSpec.resources) are not enabled on this server")
			}
		})
	}
}

func TestValidateResources_PodLevel(t *testing.T) {
	oneCpu := v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}
	twoCpu := v1.ResourceList{v1.ResourceCPU: resource.MustParse("2")}
	negativeCpu := v1.ResourceList{v1.ResourceCPU: resource.MustParse("-1")}

	emptyContainer := []v1.Container{{Name: "main"}}

	req := func(podResources *v1.ResourceRequirements, containers []v1.Container) *api.JobSubmitRequestItem {
		return &api.JobSubmitRequestItem{
			PodSpec: &v1.PodSpec{
				Containers: containers,
				Resources:  podResources,
			},
		}
	}

	tests := map[string]struct {
		req             *api.JobSubmitRequestItem
		podLevelEnabled bool
		expectSuccess   bool
	}{
		"pod-level-only accepted when feature enabled": {
			req:             req(&v1.ResourceRequirements{Requests: oneCpu, Limits: oneCpu}, emptyContainer),
			podLevelEnabled: true,
			expectSuccess:   true,
		},
		"pod-level-only rejected when feature disabled": {
			req:             req(&v1.ResourceRequirements{Requests: oneCpu, Limits: oneCpu}, emptyContainer),
			podLevelEnabled: false,
			expectSuccess:   false,
		},
		"empty container with NO pod-level still rejected even when enabled": {
			req:             req(nil, emptyContainer),
			podLevelEnabled: true,
			expectSuccess:   false,
		},
		"pod-level with limits < requests rejected": {
			req:             req(&v1.ResourceRequirements{Requests: twoCpu, Limits: oneCpu}, emptyContainer),
			podLevelEnabled: true,
			expectSuccess:   false,
		},
		"pod-level negative request rejected": {
			req:             req(&v1.ResourceRequirements{Requests: negativeCpu, Limits: negativeCpu}, emptyContainer),
			podLevelEnabled: true,
			expectSuccess:   false,
		},
		"pod-level empty block rejected": {
			req:             req(&v1.ResourceRequirements{}, emptyContainer),
			podLevelEnabled: true,
			expectSuccess:   false,
		},
		"container-only still valid with feature enabled": {
			req: req(nil, []v1.Container{{
				Name:      "main",
				Resources: v1.ResourceRequirements{Requests: oneCpu, Limits: oneCpu},
			}}),
			podLevelEnabled: true,
			expectSuccess:   true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := configuration.SubmissionConfig{PodLevelResources: tc.podLevelEnabled}
			err := validateResources(tc.req, cfg)
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateResources_PodLevelKubernetesParity(t *testing.T) {
	always := v1.ContainerRestartPolicyAlways
	cpu := func(s string) v1.ResourceList { return v1.ResourceList{v1.ResourceCPU: resource.MustParse(s)} }
	rl := func(name, q string) v1.ResourceList {
		return v1.ResourceList{v1.ResourceName(name): resource.MustParse(q)}
	}
	container := func(name, q string) v1.Container {
		return v1.Container{Name: name, Resources: v1.ResourceRequirements{Requests: cpu(q), Limits: cpu(q)}}
	}
	sidecar := func(name, q string) v1.Container {
		c := container(name, q)
		c.RestartPolicy = &always
		return c
	}
	req := func(pod *v1.ResourceRequirements, containers, initContainers []v1.Container) *api.JobSubmitRequestItem {
		return &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
			Containers:     containers,
			InitContainers: initContainers,
			Resources:      pod,
		}}
	}
	emptyContainer := []v1.Container{{Name: "main"}}

	tests := map[string]struct {
		req                                  *api.JobSubmitRequestItem
		maxOversubscriptionByResourceRequest map[string]float64
		expectSuccess                        bool
		expectErrSubstr                      string
	}{
		"cpu and memory accepted at the pod level": {
			req: req(&v1.ResourceRequirements{
				Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
				Limits:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi")},
			}, emptyContainer, nil),
			expectSuccess: true,
		},
		"extended resource request rejected at the pod level": {
			req:             req(&v1.ResourceRequirements{Requests: rl("nvidia.com/gpu", "8"), Limits: rl("nvidia.com/gpu", "8")}, emptyContainer, nil),
			expectSuccess:   false,
			expectErrSubstr: "unsupported request nvidia.com/gpu",
		},
		"ephemeral-storage request rejected at the pod level": {
			req:             req(&v1.ResourceRequirements{Requests: rl("ephemeral-storage", "8Gi"), Limits: rl("ephemeral-storage", "8Gi")}, emptyContainer, nil),
			expectSuccess:   false,
			expectErrSubstr: "unsupported request ephemeral-storage",
		},
		"hugepages-only block accepted by the current Kubernetes dependency": {
			req: req(&v1.ResourceRequirements{
				Requests: rl("hugepages-2Mi", "80Mi"),
				Limits:   rl("hugepages-2Mi", "80Mi"),
			}, emptyContainer, nil),
			expectSuccess: true,
		},
		"unsupported resource in limits only rejected": {
			req: req(&v1.ResourceRequirements{
				Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")},
				Limits:   rl("ephemeral-storage", "8Gi"),
			}, emptyContainer, nil),
			expectSuccess:   false,
			expectErrSubstr: "unsupported limit ephemeral-storage",
		},
		"claims rejected at the pod level": {
			req: req(&v1.ResourceRequirements{
				Requests: cpu("1"),
				Limits:   cpu("1"),
				Claims:   []v1.ResourceClaim{{Name: "gpu-claim"}},
			}, emptyContainer, nil),
			expectSuccess:   false,
			expectErrSubstr: "may not define claims",
		},
		"empty claims slice rejected at the pod level": {
			req: req(&v1.ResourceRequirements{
				Requests: cpu("1"),
				Limits:   cpu("1"),
				Claims:   []v1.ResourceClaim{},
			}, emptyContainer, nil),
			expectSuccess:   false,
			expectErrSubstr: "may not define claims",
		},
		"pod-level request below single container request rejected": {
			req:             req(&v1.ResourceRequirements{Requests: cpu("2"), Limits: cpu("2")}, []v1.Container{container("main", "5")}, nil),
			expectSuccess:   false,
			expectErrSubstr: "aggregate container requests of 5",
		},
		"pod-level request below summed container requests rejected": {
			req: req(&v1.ResourceRequirements{Requests: cpu("4"), Limits: cpu("4")},
				[]v1.Container{container("a", "3"), container("b", "3")}, nil),
			expectSuccess:   false,
			expectErrSubstr: "aggregate container requests of 6",
		},
		"pod-level request equal to summed container requests accepted": {
			req: req(&v1.ResourceRequirements{Requests: cpu("6"), Limits: cpu("6")},
				[]v1.Container{container("a", "3"), container("b", "3")}, nil),
			expectSuccess: true,
		},
		"pod-level request ignoring a native sidecar rejected": {
			req: req(&v1.ResourceRequirements{Requests: cpu("1"), Limits: cpu("1")},
				[]v1.Container{container("main", "1")}, []v1.Container{sidecar("side", "2")}),
			expectSuccess:   false,
			expectErrSubstr: "aggregate container requests of 3",
		},
		"pod-level request covering a native sidecar accepted": {
			req: req(&v1.ResourceRequirements{Requests: cpu("3"), Limits: cpu("3")},
				[]v1.Container{container("main", "1")}, []v1.Container{sidecar("side", "2")}),
			expectSuccess: true,
		},
		"pod-level request below a classic init container request rejected": {
			req: req(&v1.ResourceRequirements{Requests: cpu("2"), Limits: cpu("2")},
				[]v1.Container{container("main", "1")}, []v1.Container{container("init", "4")}),
			expectSuccess:   false,
			expectErrSubstr: "aggregate container requests of 4",
		},
		"pod-level request covering a classic init container accepted": {
			req: req(&v1.ResourceRequirements{Requests: cpu("4"), Limits: cpu("4")},
				[]v1.Container{container("main", "1")}, []v1.Container{container("init", "4")}),
			expectSuccess: true,
		},
		"container request for a resource absent from the pod-level block ignored": {
			req: req(&v1.ResourceRequirements{
				Requests: v1.ResourceList{v1.ResourceMemory: resource.MustParse("1Gi")},
				Limits:   v1.ResourceList{v1.ResourceMemory: resource.MustParse("1Gi")},
			}, []v1.Container{container("main", "9")}, nil),
			expectSuccess: true,
		},
		"container limit above the pod-level limit rejected": {
			req: req(&v1.ResourceRequirements{Requests: cpu("4"), Limits: cpu("4")},
				[]v1.Container{{Name: "main", Resources: v1.ResourceRequirements{Requests: cpu("2"), Limits: cpu("5")}}}, nil),
			expectSuccess:   false,
			expectErrSubstr: "must be less than or equal to the pod-level limit",
		},
		"classic init container limit above the pod-level limit rejected": {
			req: req(&v1.ResourceRequirements{Requests: cpu("4"), Limits: cpu("4")},
				[]v1.Container{container("main", "1")},
				[]v1.Container{{Name: "init", Resources: v1.ResourceRequirements{Requests: cpu("2"), Limits: cpu("5")}}}),
			maxOversubscriptionByResourceRequest: map[string]float64{"cpu": 4},
			expectSuccess:                        false,
			expectErrSubstr:                      `container "init" cpu limit (5) must be less than or equal to the pod-level limit`,
		},
		"native sidecar limit above the pod-level limit rejected": {
			req: req(&v1.ResourceRequirements{Requests: cpu("4"), Limits: cpu("4")},
				[]v1.Container{container("main", "1")},
				[]v1.Container{{Name: "side", RestartPolicy: &always, Resources: v1.ResourceRequirements{Requests: cpu("2"), Limits: cpu("5")}}}),
			maxOversubscriptionByResourceRequest: map[string]float64{"cpu": 4},
			expectSuccess:                        false,
			expectErrSubstr:                      `container "side" cpu limit (5) must be less than or equal to the pod-level limit`,
		},
		"init container limit equal to the pod-level limit accepted": {
			req: req(&v1.ResourceRequirements{Requests: cpu("4"), Limits: cpu("4")},
				[]v1.Container{container("main", "1")},
				[]v1.Container{{Name: "init", Resources: v1.ResourceRequirements{Requests: cpu("2"), Limits: cpu("4")}}}),
			maxOversubscriptionByResourceRequest: map[string]float64{"cpu": 4},
			expectSuccess:                        true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := configuration.SubmissionConfig{PodLevelResources: true, MaxOversubscriptionByResourceRequest: tc.maxOversubscriptionByResourceRequest}
			err := validateResources(tc.req, cfg)
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
				assert.ErrorContains(t, err, tc.expectErrSubstr)
			}
		})
	}
}

func TestValidateResources_HugePages(t *testing.T) {
	rl := func(kv ...string) v1.ResourceList {
		list := v1.ResourceList{}
		for i := 0; i < len(kv); i += 2 {
			list[v1.ResourceName(kv[i])] = resource.MustParse(kv[i+1])
		}
		return list
	}
	same := func(kv ...string) v1.ResourceRequirements {
		return v1.ResourceRequirements{Requests: rl(kv...), Limits: rl(kv...)}
	}

	tests := map[string]struct {
		resources       v1.ResourceRequirements
		expectErrSubstr string
	}{
		"hugepages with cpu accepted": {
			resources: same("cpu", "1", "hugepages-2Mi", "1Gi"),
		},
		"hugepages with memory accepted": {
			resources: same("memory", "1Gi", "hugepages-1Gi", "2Gi"),
		},
		"zero hugepages accepted": {
			resources: same("cpu", "1", "hugepages-2Mi", "0"),
		},
		"value that is not a multiple of the page size rejected": {
			resources:       same("cpu", "1", "hugepages-2Mi", "3Mi"),
			expectErrSubstr: "hugepages-2Mi (3Mi) that is not a multiple of the page size",
		},
		"page size that is not a quantity rejected": {
			resources:       same("cpu", "1", "hugepages-large", "2Mi"),
			expectErrSubstr: "hugepages-large (2Mi) that is not a multiple of the page size",
		},
		"limit above the request rejected when the config allows oversubscription": {
			resources: v1.ResourceRequirements{
				Requests: rl("cpu", "1", "hugepages-2Mi", "1Gi"),
				Limits:   rl("cpu", "1", "hugepages-2Mi", "2Gi"),
			},
			expectErrSubstr: "hugepages-2Mi with a request (1Gi) that is not equal to the limit (2Gi)",
		},
	}

	for name, tc := range tests {
		cfg := configuration.SubmissionConfig{
			PodLevelResources:                    true,
			MaxOversubscriptionByResourceRequest: map[string]float64{"hugepages-2Mi": 2},
		}
		for block, spec := range map[string]*v1.PodSpec{
			"container":      {Containers: []v1.Container{{Name: "main", Resources: tc.resources}}},
			"init container": {InitContainers: []v1.Container{{Name: "init", Resources: tc.resources}}},
			"pod level":      {Containers: []v1.Container{{Name: "main"}}, Resources: &tc.resources},
		} {
			t.Run(name+" - "+block, func(t *testing.T) {
				err := validateResources(&api.JobSubmitRequestItem{PodSpec: spec}, cfg)
				if tc.expectErrSubstr == "" {
					assert.NoError(t, err)
				} else {
					assert.ErrorContains(t, err, tc.expectErrSubstr)
				}
			})
		}
	}
}

func TestValidateResources_HugePagesNeedCPUOrMemory(t *testing.T) {
	rl := func(kv ...string) v1.ResourceList {
		list := v1.ResourceList{}
		for i := 0; i < len(kv); i += 2 {
			list[v1.ResourceName(kv[i])] = resource.MustParse(kv[i+1])
		}
		return list
	}
	same := func(kv ...string) v1.ResourceRequirements {
		return v1.ResourceRequirements{Requests: rl(kv...), Limits: rl(kv...)}
	}
	hugePagesOnly := same("hugepages-2Mi", "1Gi")
	oneCpu := same("cpu", "1")

	tests := map[string]struct {
		spec             *v1.PodSpec
		defaultJobLimits armadaresource.ComputeResources
		expectErrSubstr  string
	}{
		"container with only hugepages rejected": {
			spec:            &v1.PodSpec{Containers: []v1.Container{{Name: "main", Resources: hugePagesOnly}}},
			expectErrSubstr: "container main defines hugepages without cpu or memory",
		},
		"init container with only hugepages rejected": {
			spec: &v1.PodSpec{
				Containers:     []v1.Container{{Name: "main", Resources: oneCpu}},
				InitContainers: []v1.Container{{Name: "init", Resources: hugePagesOnly}},
			},
			expectErrSubstr: "container init defines hugepages without cpu or memory",
		},
		"default cpu accepted": {
			spec:             &v1.PodSpec{Containers: []v1.Container{{Name: "main", Resources: hugePagesOnly}}},
			defaultJobLimits: armadaresource.ComputeResources{"cpu": resource.MustParse("1")},
		},
		"default memory accepted": {
			spec:             &v1.PodSpec{Containers: []v1.Container{{Name: "main", Resources: hugePagesOnly}}},
			defaultJobLimits: armadaresource.ComputeResources{"memory": resource.MustParse("1Gi")},
		},
		"default for a different resource rejected": {
			spec:             &v1.PodSpec{Containers: []v1.Container{{Name: "main", Resources: hugePagesOnly}}},
			defaultJobLimits: armadaresource.ComputeResources{"ephemeral-storage": resource.MustParse("1Gi")},
			expectErrSubstr:  "container main defines hugepages without cpu or memory",
		},
		"default that the pod-level block replaces rejected": {
			spec: &v1.PodSpec{
				Containers: []v1.Container{{Name: "main", Resources: hugePagesOnly}},
				Resources:  &oneCpu,
			},
			defaultJobLimits: armadaresource.ComputeResources{"cpu": resource.MustParse("1")},
			expectErrSubstr:  "container main defines hugepages without cpu or memory",
		},
		"pod-level block with only hugepages accepted": {
			spec: &v1.PodSpec{
				Containers: []v1.Container{{Name: "main", Resources: oneCpu}},
				Resources:  &hugePagesOnly,
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := configuration.SubmissionConfig{PodLevelResources: true, DefaultJobLimits: tc.defaultJobLimits}
			err := validateResources(&api.JobSubmitRequestItem{PodSpec: tc.spec}, cfg)
			if tc.expectErrSubstr == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, tc.expectErrSubstr)
			}
		})
	}
}

func TestValidateResources_PodLevelMinJobResources(t *testing.T) {
	fourCpuMin := v1.ResourceList{v1.ResourceCPU: resource.MustParse("4")}
	cpu := func(s string) v1.ResourceList { return v1.ResourceList{v1.ResourceCPU: resource.MustParse(s)} }

	req := func(pod *v1.ResourceRequirements, containers []v1.Container) *api.JobSubmitRequestItem {
		return &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{Containers: containers, Resources: pod}}
	}
	container5 := []v1.Container{{Name: "main", Resources: v1.ResourceRequirements{Requests: cpu("5"), Limits: cpu("5")}}}
	container2 := []v1.Container{{Name: "main", Resources: v1.ResourceRequirements{Requests: cpu("2"), Limits: cpu("2")}}}

	tests := map[string]struct {
		req             *api.JobSubmitRequestItem
		expectSuccess   bool
		expectErrSubstr string
	}{
		"container total meets minimum, pod-level block covers it": {
			req:           req(&v1.ResourceRequirements{Requests: cpu("5"), Limits: cpu("5")}, container5),
			expectSuccess: true,
		},
		"container total above a lower pod-level request rejected": {
			req:             req(&v1.ResourceRequirements{Requests: cpu("2"), Limits: cpu("2")}, container5),
			expectSuccess:   false,
			expectErrSubstr: "aggregate container requests",
		},
		"pod-level below minimum with empty container rejected": {
			req:           req(&v1.ResourceRequirements{Requests: cpu("2"), Limits: cpu("2")}, []v1.Container{{Name: "main"}}),
			expectSuccess: false,
		},
		"container below minimum covered by pod-level block, accepted": {
			req:           req(&v1.ResourceRequirements{Requests: cpu("4"), Limits: cpu("4")}, container2),
			expectSuccess: true,
		},
		"fractional pod-level cpu below minimum rejected": {
			req:           req(&v1.ResourceRequirements{Requests: cpu("3500m"), Limits: cpu("3500m")}, []v1.Container{{Name: "main"}}),
			expectSuccess: false,
		},
		"fractional container cpu below minimum rejected": {
			req: req(nil, []v1.Container{{
				Name:      "main",
				Resources: v1.ResourceRequirements{Requests: cpu("3500m"), Limits: cpu("3500m")},
			}}),
			expectSuccess: false,
		},
		"container cpu below minimum not covered by pod-level block rejected": {
			req: req(
				&v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceMemory: resource.MustParse("1Gi")},
					Limits:   v1.ResourceList{v1.ResourceMemory: resource.MustParse("1Gi")},
				},
				container2,
			),
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := configuration.SubmissionConfig{PodLevelResources: true, MinJobResources: fourCpuMin}
			err := validateResources(tc.req, cfg)
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
				if tc.expectErrSubstr != "" {
					assert.ErrorContains(t, err, tc.expectErrSubstr)
				}
			}
		})
	}
}

func TestValidateResources_MinJobResourcesAgreeOnUnrequestedResource(t *testing.T) {
	tests := map[string]struct {
		requested     v1.ResourceList
		minimum       v1.ResourceList
		expectSuccess bool
	}{
		"cpu-only job with a memory minimum": {
			requested:     v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")},
			minimum:       v1.ResourceList{v1.ResourceMemory: resource.MustParse("1Mi")},
			expectSuccess: true,
		},
		"cpu-only job with a GPU minimum": {
			requested:     v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")},
			minimum:       v1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
			expectSuccess: true,
		},
		"requested memory below minimum": {
			requested: v1.ResourceList{v1.ResourceMemory: resource.MustParse("512Ki")},
			minimum:   v1.ResourceList{v1.ResourceMemory: resource.MustParse("1Mi")},
		},
		"explicit zero memory below minimum": {
			requested: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("0")},
			minimum:   v1.ResourceList{v1.ResourceMemory: resource.MustParse("1Mi")},
		},
		"requested memory meets minimum": {
			requested:     v1.ResourceList{v1.ResourceMemory: resource.MustParse("1Mi")},
			minimum:       v1.ResourceList{v1.ResourceMemory: resource.MustParse("1Mi")},
			expectSuccess: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := configuration.SubmissionConfig{PodLevelResources: true, MinJobResources: tc.minimum}
			for _, podLevel := range []bool{false, true} {
				t.Run(strconv.FormatBool(podLevel), func(t *testing.T) {
					resources := v1.ResourceRequirements{Requests: tc.requested, Limits: tc.requested.DeepCopy()}
					spec := &v1.PodSpec{Containers: []v1.Container{{Name: "main"}}}
					if podLevel {
						spec.Resources = &resources
					} else {
						spec.Containers[0].Resources = resources
					}
					err := validateResources(&api.JobSubmitRequestItem{PodSpec: spec}, cfg)
					if tc.expectSuccess {
						assert.NoError(t, err)
					} else {
						assert.ErrorContains(t, err, "below server minimum")
					}
				})
			}
		})
	}
}

func TestValidateTerminationGracePeriod(t *testing.T) {
	defaultMinPeriod := 30 * time.Second
	defaultMaxPeriod := 300 * time.Second

	tests := map[string]struct {
		req            *api.JobSubmitRequestItem
		minGracePeriod time.Duration
		maxGracePeriod time.Duration
		expectSuccess  bool
	}{
		"no period specified": {
			req:            &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{}},
			minGracePeriod: defaultMinPeriod,
			maxGracePeriod: defaultMaxPeriod,
			expectSuccess:  true,
		},
		"zero period specified": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				TerminationGracePeriodSeconds: pointer.Int64(0),
			}},
			minGracePeriod: defaultMinPeriod,
			maxGracePeriod: defaultMaxPeriod,
			expectSuccess:  true,
		},
		"valid TerminationGracePeriod": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				TerminationGracePeriodSeconds: pointer.Int64(60),
			}},
			minGracePeriod: defaultMinPeriod,
			maxGracePeriod: defaultMaxPeriod,
			expectSuccess:  true,
		},
		"TerminationGracePeriod too low": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				TerminationGracePeriodSeconds: pointer.Int64(10),
			}},
			minGracePeriod: defaultMinPeriod,
			maxGracePeriod: defaultMaxPeriod,
			expectSuccess:  false,
		},
		"TerminationGracePeriod too high": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				TerminationGracePeriodSeconds: pointer.Int64(700),
			}},
			minGracePeriod: defaultMinPeriod,
			maxGracePeriod: defaultMaxPeriod,
			expectSuccess:  false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateTerminationGracePeriod(tc.req, configuration.SubmissionConfig{
				MinTerminationGracePeriod: tc.minGracePeriod,
				MaxTerminationGracePeriod: tc.maxGracePeriod,
			})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateInitContainerCpu(t *testing.T) {
	tests := map[string]struct {
		initContainers []v1.Container
		disableCheck   bool
		expectSuccess  bool
	}{
		"no init containers": {
			initContainers: []v1.Container{},
			expectSuccess:  true,
		},
		"init container with no resource requests": {
			initContainers: []v1.Container{
				{},
			},
			expectSuccess: true,
		},
		"init container that doesn't specify cpu": {
			initContainers: []v1.Container{
				{
					Resources: v1.ResourceRequirements{
						Limits: map[v1.ResourceName]resource.Quantity{
							"memory": resource.MustParse("1Gi"),
						},
						Requests: map[v1.ResourceName]resource.Quantity{
							"memory": resource.MustParse("1Gi"),
						},
					},
				},
			},
			expectSuccess: true,
		},
		"init container with fractional cpu": {
			initContainers: []v1.Container{
				{
					Resources: v1.ResourceRequirements{
						Limits: map[v1.ResourceName]resource.Quantity{
							"cpu": resource.MustParse("900m"),
						},
						Requests: map[v1.ResourceName]resource.Quantity{
							"cpu": resource.MustParse("900m"),
						},
					},
				},
			},
			expectSuccess: true,
		},
		"check disabled": {
			initContainers: []v1.Container{
				{
					Resources: v1.ResourceRequirements{
						Limits: map[v1.ResourceName]resource.Quantity{
							"cpu": resource.MustParse("1"),
						},
						Requests: map[v1.ResourceName]resource.Quantity{
							"cpu": resource.MustParse("900m"),
						},
					},
				},
			},
			disableCheck:  true,
			expectSuccess: true,
		},
		"limits with integer cpu": {
			initContainers: []v1.Container{
				{
					Resources: v1.ResourceRequirements{
						Limits: map[v1.ResourceName]resource.Quantity{
							"cpu": resource.MustParse("1"),
						},
						Requests: map[v1.ResourceName]resource.Quantity{
							"cpu": resource.MustParse("900m"),
						},
					},
				},
			},
			expectSuccess: false,
		},
		"requests with integer cpu": {
			initContainers: []v1.Container{
				{
					Resources: v1.ResourceRequirements{
						Limits: map[v1.ResourceName]resource.Quantity{
							"cpu": resource.MustParse("900m"),
						},
						Requests: map[v1.ResourceName]resource.Quantity{
							"cpu": resource.MustParse("1"),
						},
					},
				},
			},
			expectSuccess: false,
		},
		"cpu specified as millis": {
			initContainers: []v1.Container{
				{
					Resources: v1.ResourceRequirements{
						Limits: map[v1.ResourceName]resource.Quantity{
							"cpu": resource.MustParse("1000m"),
						},
						Requests: map[v1.ResourceName]resource.Quantity{
							"cpu": resource.MustParse("1000m"),
						},
					},
				},
			},
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateInitContainerCpu(&api.JobSubmitRequestItem{
				PodSpec: &v1.PodSpec{
					InitContainers: tc.initContainers,
				},
			}, configuration.SubmissionConfig{
				AssertInitContainersRequestFractionalCpu: !tc.disableCheck,
			})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidateRestrictedTolerations(t *testing.T) {
	tests := map[string]struct {
		req                   *api.JobSubmitRequestItem
		restrictedTolerations []string
		expectSuccess         bool
	}{
		"no tolerations": {
			req:           &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{}},
			expectSuccess: true,
		},
		"denied toleration": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				Tolerations: []v1.Toleration{
					{
						Key:    "whale",
						Value:  "true",
						Effect: v1.TaintEffectNoSchedule,
					},
				},
			}},
			restrictedTolerations: []string{"whale"},
			expectSuccess:         false,
		},
		"allowed toleration": {
			req: &api.JobSubmitRequestItem{PodSpec: &v1.PodSpec{
				Tolerations: []v1.Toleration{
					{
						Key:    "whale",
						Value:  "true",
						Effect: v1.TaintEffectNoSchedule,
					},
				},
			}},
			restrictedTolerations: []string{"notWhale"},
			expectSuccess:         true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateTolerations(tc.req, configuration.SubmissionConfig{
				RestrictedTolerationKeys: tc.restrictedTolerations,
			})
			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func reqWithContainers(initContainers []v1.Container, containers []v1.Container) *api.JobSubmitRequestItem {
	return &api.JobSubmitRequestItem{
		PodSpec: &v1.PodSpec{
			InitContainers: initContainers,
			Containers:     containers,
		},
	}
}

func podSpecFromNodeSelector(requirement v1.NodeSelectorRequirement) *v1.PodSpec {
	return &v1.PodSpec{
		Affinity: &v1.Affinity{
			NodeAffinity: &v1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
					NodeSelectorTerms: []v1.NodeSelectorTerm{
						{
							MatchExpressions: []v1.NodeSelectorRequirement{requirement},
						},
					},
				},
				PreferredDuringSchedulingIgnoredDuringExecution: nil,
			},
		},
	}
}
