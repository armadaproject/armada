package configuration

import (
	"fmt"
	"math"
	"strings"

	"github.com/go-playground/validator/v10"
	v1 "k8s.io/api/core/v1"

	"github.com/armadaproject/armada/internal/common/config"
	log "github.com/armadaproject/armada/internal/common/logging"
	armadamaps "github.com/armadaproject/armada/internal/common/maps"
)

const (
	invalidDefaultGroup   = "default group must be a direct child group of the hierarchy root"
	groupNamedAfterPool   = "group name must not match the pool name"
	duplicateChildName    = "queue and group names must be unique within a pool hierarchy"
	missingGroupShare     = "child group must have an explicit share in its parent"
	unknownShareName      = "share must reference a queue or child group declared at this level"
	invalidHierarchyShare = "share must be greater than 0 and at most 1"
	excessHierarchyShare  = "shares at one level must not add up to more than 1"
)

func (c *Configuration) Mutate() (config.Config, error) {
	c.Observability.ApplyResourceDefaults("scheduler")

	if c.MaxSchedulingDuration > 0 {
		log.Warnf("use of top level MaxSchedulingDuration has been deprecated - please use scheduling.MaxSchedulingDuration. Applying MaxSchedulingDuration to scheduling.MaxSchedulingDuration")
		c.Scheduling.MaxSchedulingDuration = c.MaxSchedulingDuration
	}

	if c.NewJobsSchedulingTimeout > 0 {
		log.Warnf("use of top level NewJobsSchedulingTimeout has been deprecated - please use scheduling.MaxNewJobSchedulingDuration. Applying NewJobsSchedulingTimeout to scheduling.MaxNewJobSchedulingDuration")
		c.Scheduling.MaxNewJobSchedulingDuration = c.NewJobsSchedulingTimeout
	}

	if c.Scheduling.RetryPolicy.Enabled && c.Scheduling.RetryPolicy.GlobalMaxRetries == 0 {
		log.Warnf("scheduling.retryPolicy.enabled is true but globalMaxRetries is 0: the retry engine is active but will never grant a retry (kill-switch semantics). Set globalMaxRetries above 0 to allow policy retries.")
	}

	for _, pool := range c.Scheduling.Pools {
		if len(pool.AwayPools) > 0 {
			log.Warnf(
				"pool %s uses deprecated awayPools %v - please replace it with crossPoolScheduling: {pools: %v, eligibility: [{priorityClass: <name>}, ...]}, "+
					"listing a rule for each priority class whose jobs may use these pools' nodes (awayPools allows every job), "+
					"and listing these pools before %s in scheduling.pools",
				pool.Name, pool.GetCrossPoolSchedulingPools(), pool.GetCrossPoolSchedulingPools(), pool.Name)
		}
		if hierarchy := pool.ExperimentalHierarchicalQueues; hierarchy != nil {
			hierarchy.DefaultGroup = strings.ToLower(hierarchy.DefaultGroup)
			hierarchy.Hierarchy = lowercaseHierarchyNames(hierarchy.Hierarchy)
		}
	}
	return c, nil
}

func lowercaseHierarchyNames(group QueueHierarchyGroup) QueueHierarchyGroup {
	for i, name := range group.Queues {
		group.Queues[i] = strings.ToLower(name)
	}
	if len(group.Shares) > 0 {
		group.Shares = armadamaps.MapKeys(group.Shares, strings.ToLower)
	}
	if len(group.Groups) > 0 {
		group.Groups = armadamaps.Map(group.Groups, strings.ToLower, lowercaseHierarchyNames)
	}
	return group
}

func (c *Configuration) Validate() error {
	validate := validator.New()
	validate.RegisterStructValidation(SchedulingConfigValidation, SchedulingConfig{})
	return validate.Struct(c)
}

func SchedulingConfigValidation(sl validator.StructLevel) {
	c := sl.Current().Interface().(SchedulingConfig)

	for i, pool := range c.Pools {
		if pool.CrossPoolScheduling != nil {
			validateCrossPoolScheduling(sl, c, i)
		}
		if hierarchy := pool.ExperimentalHierarchicalQueues; hierarchy != nil {
			validateQueueHierarchy(sl, pool.Name, hierarchy, fmt.Sprintf("Pools[%d].ExperimentalHierarchicalQueues", i))
		}
		// The preemption rate limit relies on rescheduling evicted jobs before new jobs, which the
		// market-driven scheduler does not support. Reject the combination rather than silently no-op.
		if pool.FairsharePreemptionRateLimit != nil && pool.ExperimentalMarketScheduling != nil && pool.ExperimentalMarketScheduling.Enabled {
			fieldName := fmt.Sprintf("Pools[%d].FairsharePreemptionRateLimit", i)
			sl.ReportError(pool.FairsharePreemptionRateLimit, fieldName, "", PreemptionRateLimitWithMarketSchedulingErrorMessage, "")
		}
	}

	wellKnownNodeTypes := make(map[string]bool)
	for i, wellKnownNodeType := range c.WellKnownNodeTypes {
		if wellKnownNodeTypes[wellKnownNodeType.Name] {
			fieldName := fmt.Sprintf("WellKnownNodeTypes[%d].Name", i)
			sl.ReportError(wellKnownNodeType.Name, fieldName, "", DuplicateWellKnownNodeTypeErrorMessage, "")
		}
		wellKnownNodeTypes[wellKnownNodeType.Name] = true
	}

	for priorityClassName, priorityClass := range c.PriorityClasses {
		if len(priorityClass.AwayNodeTypes) > 0 && !priorityClass.Preemptible {
			fieldName := fmt.Sprintf("Preemption.PriorityClasses[%s].Preemptible", priorityClassName)
			sl.ReportError(priorityClass.Preemptible, fieldName, "", AwayNodeTypesWithoutPreemptionErrorMessage, "")
		}

		for i, awayNodeType := range priorityClass.AwayNodeTypes {
			if awayNodeType.WellKnownNodeTypeName != "" && !wellKnownNodeTypes[awayNodeType.WellKnownNodeTypeName] {
				fieldName := fmt.Sprintf("Preemption.PriorityClasses[%s].AwayNodeTypes[%d].WellKnownNodeTypeName", priorityClassName, i)
				sl.ReportError(awayNodeType.WellKnownNodeTypeName, fieldName, "", UnknownWellKnownNodeTypeErrorMessage, "")
			}

			for j, entry := range awayNodeType.NodeTypes {
				if !wellKnownNodeTypes[entry.Name] {
					fieldName := fmt.Sprintf("Preemption.PriorityClasses[%s].AwayNodeTypes[%d].NodeTypes[%d].Name", priorityClassName, i, j)
					sl.ReportError(entry.Name, fieldName, "", UnknownWellKnownNodeTypeErrorMessage, "")
				}

				for k, cond := range entry.Conditions {
					validOps := map[string]bool{">": true, "<": true, "==": true}
					if !validOps[string(cond.Operator)] {
						fieldName := fmt.Sprintf("Preemption.PriorityClasses[%s].AwayNodeTypes[%d].WellKnownNodeTypes[%d].Conditions[%d].Operator", priorityClassName, i, j, k)
						sl.ReportError(cond.Operator, fieldName, "", InvalidAwayNodeTypeConditionOperatorErrorMessage, "")
					}
				}
			}
		}
	}
}

func validateCrossPoolScheduling(sl validator.StructLevel, c SchedulingConfig, poolIndex int) {
	pool := c.Pools[poolIndex]
	crossPool := pool.CrossPoolScheduling
	path := fmt.Sprintf("Pools[%d].CrossPoolScheduling", poolIndex)

	if len(pool.AwayPools) > 0 {
		sl.ReportError(pool.AwayPools, fmt.Sprintf("Pools[%d].AwayPools", poolIndex), "", AwayPoolsWithCrossPoolSchedulingErrorMessage, "")
	}

	if len(crossPool.Pools) == 0 {
		sl.ReportError(crossPool.Pools, path+".Pools", "", CrossPoolSchedulingWithoutPoolsErrorMessage, "")
	}
	poolsScheduledEarlier := make(map[string]bool, poolIndex)
	for _, earlierPool := range c.Pools[:poolIndex] {
		poolsScheduledEarlier[earlierPool.Name] = true
	}
	listedPools := make(map[string]bool, len(crossPool.Pools))
	for i, name := range crossPool.Pools {
		if !poolsScheduledEarlier[name] || listedPools[name] {
			sl.ReportError(name, fmt.Sprintf("%s.Pools[%d]", path, i), "", CrossPoolSchedulingInvalidPoolErrorMessage, "")
		}
		listedPools[name] = true
	}

	for i, toleration := range crossPool.Tolerations {
		validOperator := toleration.Operator == v1.TolerationOpEqual || (toleration.Operator == v1.TolerationOpExists && toleration.Value == "")
		if toleration.Key == "" || !validOperator || toleration.Effect != v1.TaintEffectNoSchedule || toleration.TolerationSeconds != nil {
			sl.ReportError(toleration, fmt.Sprintf("%s.Tolerations[%d]", path, i), "", CrossPoolSchedulingInvalidTolerationErrorMessage, "")
		}
	}

	if len(crossPool.Eligibility) == 0 {
		sl.ReportError(crossPool.Eligibility, path+".Eligibility", "", CrossPoolSchedulingWithoutEligibilityErrorMessage, "")
	}
	for i, rule := range crossPool.Eligibility {
		if _, ok := c.PriorityClasses[rule.PriorityClass]; !ok {
			sl.ReportError(rule.PriorityClass, fmt.Sprintf("%s.Eligibility[%d].PriorityClass", path, i), "", CrossPoolSchedulingUnknownPriorityClassErrorMessage, "")
		}
	}
}

func validateQueueHierarchy(sl validator.StructLevel, poolName string, hierarchy *HierarchicalQueuesConfig, path string) {
	if hierarchy.Enabled || hierarchy.DefaultGroup != "" {
		if _, ok := hierarchy.Hierarchy.Groups[hierarchy.DefaultGroup]; !ok {
			sl.ReportError(hierarchy.DefaultGroup, path+".DefaultGroup", "", invalidDefaultGroup, "")
		}
	}
	validateQueueHierarchyGroup(sl, poolName, hierarchy.Hierarchy, path+".Hierarchy", make(map[string]bool))
}

func validateQueueHierarchyGroup(sl validator.StructLevel, poolName string, group QueueHierarchyGroup, path string, poolNames map[string]bool) {
	// Names are unique across the pool, but a share can only refer to a direct child.
	childNames := make(map[string]bool)
	declareChild := func(name, field string) {
		if poolNames[name] {
			sl.ReportError(name, field, "", duplicateChildName, "")
		}
		poolNames[name] = true
		childNames[name] = true
	}

	for i, name := range group.Queues {
		declareChild(name, fmt.Sprintf("%s.Queues[%d]", path, i))
	}
	for name, child := range group.Groups {
		childPath := fmt.Sprintf("%s.Groups[%s]", path, name)
		if strings.EqualFold(name, poolName) {
			sl.ReportError(name, childPath, "", groupNamedAfterPool, "")
		}
		declareChild(name, childPath)
		if _, ok := group.Shares[name]; !ok {
			sl.ReportError(name, childPath, "", missingGroupShare, "")
		}
		validateQueueHierarchyGroup(sl, poolName, child, childPath, poolNames)
	}

	total := 0.0
	for name, share := range group.Shares {
		field := fmt.Sprintf("%s.Shares[%s]", path, name)
		if !childNames[name] {
			sl.ReportError(name, field, "", unknownShareName, "")
		}
		if math.IsNaN(share) || share <= 0 || share > 1 {
			sl.ReportError(fmt.Sprint(share), field, "", invalidHierarchyShare, "")
			continue
		}
		total += share
	}
	// Decimal fractions that sum to 1 may round slightly above it in float64.
	if total > 1+1e-9 {
		sl.ReportError(fmt.Sprint(total), path+".Shares", "", excessHierarchyShare, "")
	}
}
