package configuration

import (
	"strings"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonconfig "github.com/armadaproject/armada/internal/common/config"
	"github.com/armadaproject/armada/internal/common/constants"
)

func TestWellKnownTaintsEscapedKeyAndReservation(t *testing.T) {
	config := KubernetesConfiguration{
		TaintCategorisation: TaintCategorisationConfiguration{
			WellKnownTaints: WellKnownTaintsConfiguration{
				Keys: []string{`example\.com/dedicated\+gpu`},
				Admin: []WellKnownTaintAdminConfiguration{{
					Category: "platform", Keys: []string{constants.ReservationTaintKey},
				}},
			},
		},
	}
	matcher, err := config.NewWellKnownTaints()
	require.NoError(t, err)
	taint, matched := matcher.MatchWellKnownTaint("example.com/dedicated+gpu")
	require.True(t, matched)
	assert.Equal(t, UserWellKnownTaintCategory, taint.Category)
	assert.True(t, taint.UserFacing)
	_, matched = matcher.MatchWellKnownTaint("example.com/dedicatedXgpu")
	assert.False(t, matched)
	taint, matched = matcher.MatchWellKnownTaint(constants.ReservationTaintKey)
	require.True(t, matched)
	assert.Empty(t, taint.Category)
	assert.True(t, taint.UserFacing)
}

func TestWellKnownTaintsConfigDecoding(t *testing.T) {
	v := viper.NewWithOptions(viper.KeyDelimiter("::"))
	v.SetConfigType("yaml")
	err := v.ReadConfig(strings.NewReader(`
kubernetes:
  taintCategorisation:
    categoriseUnknownTaints: true
    wellKnownTaints:
      keys:
        - example.com/user
      admin:
        - category: platform
          keys:
            - example.com/maintenance
`))
	require.NoError(t, err)
	var config ExecutorConfiguration
	require.NoError(t, v.Unmarshal(&config, commonconfig.CustomHooks...))
	assert.True(t, config.Kubernetes.TaintCategorisation.CategoriseUnknownTaints)
	matcher, err := config.Kubernetes.NewWellKnownTaints()
	require.NoError(t, err)

	for _, tc := range []struct {
		key        string
		category   string
		userFacing bool
	}{
		{key: "example.com/user", category: "user", userFacing: true},
		{key: "example.com/maintenance", category: "platform"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			taint, ok := matcher.MatchWellKnownTaint(tc.key)
			require.True(t, ok)
			assert.Equal(t, tc.category, taint.Category)
			assert.Equal(t, tc.userFacing, taint.UserFacing)
		})
	}
}

func TestWellKnownTaintsLiteralAndRegexMatching(t *testing.T) {
	for _, scope := range []string{"user", "admin"} {
		t.Run(scope, func(t *testing.T) {
			for _, tc := range []struct {
				name    string
				pattern string
				matches map[string]bool
			}{
				{
					name: "literal dotted key", pattern: "example.com/maintenance",
					matches: map[string]bool{
						"example.com/maintenance":        true,
						"example.com/maintenancex":       false,
						"prefix-example.com/maintenance": false,
						"exampleXcom/maintenance":        false,
					},
				},
				{
					name: "explicit suffix regex", pattern: `example\.com/maintenance.*`,
					matches: map[string]bool{
						"example.com/maintenance":        true,
						"example.com/maintenancex":       true,
						"prefix-example.com/maintenance": false,
						"exampleXcom/maintenance":        false,
					},
				},
				{
					name: "numeric suffix regex", pattern: `example\.com/maintenance[0-9]+`,
					matches: map[string]bool{
						"example.com/maintenance12":  true,
						"example.com/maintenance":    false,
						"example.com/maintenance12x": false,
					},
				},
				{
					name: "alternation matches complete keys", pattern: "foo|bar",
					matches: map[string]bool{
						"foo":   true,
						"bar":   true,
						"foox":  false,
						"xbar":  false,
						"xfoox": false,
					},
				},
				{
					name: "anchors explicitly select regex semantics", pattern: "^example.com/maintenance$",
					matches: map[string]bool{
						"example.com/maintenance":  true,
						"exampleXcom/maintenance":  true,
						"example.com/maintenancex": false,
					},
				},
				{
					name: "escaped dot selects regex semantics", pattern: `example\.com/maintenance`,
					matches: map[string]bool{
						"example.com/maintenance":  true,
						"exampleXcom/maintenance":  false,
						"example.com/maintenancex": false,
					},
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					config := KubernetesConfiguration{}
					category := UserWellKnownTaintCategory
					if scope == "user" {
						config.TaintCategorisation.WellKnownTaints.Keys = []string{tc.pattern}
					} else {
						category = "platform"
						config.TaintCategorisation.WellKnownTaints.Admin = []WellKnownTaintAdminConfiguration{{Category: category, Keys: []string{tc.pattern}}}
					}
					matcher, err := config.NewWellKnownTaints()
					require.NoError(t, err)
					for key, expectedMatch := range tc.matches {
						taint, ok := matcher.MatchWellKnownTaint(key)
						assert.Equal(t, expectedMatch, ok, "unexpected match result for %q", key)
						if expectedMatch {
							assert.Equal(t, category, taint.Category)
							assert.Equal(t, scope == "user", taint.UserFacing)
						}
					}
				})
			}
		})
	}
}
