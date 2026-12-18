package internaltypes

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	k8sResource "k8s.io/apimachinery/pkg/api/resource"
)

func TestEqual(t *testing.T) {
	factory := testFactory()

	a := testResourceList(factory, "1", "1Gi")
	b := testResourceList(factory, "1", "1Gi")
	c := testResourceList(factory, "1", "2Gi")
	assert.True(t, a.Equal(b))
	assert.True(t, a.Equal(a))
	assert.False(t, a.Equal(c))
	assert.False(t, c.Equal(a))
}

func TestEqual_HandlesEmptyCorrectly(t *testing.T) {
	factory := testFactory()

	a := testResourceList(factory, "1", "1Gi")
	e1 := ResourceList{}
	e2 := ResourceList{}

	assert.True(t, e1.Equal(e2))
	assert.True(t, e1.Equal(e1))

	assert.False(t, a.Equal(e1))
	assert.False(t, e1.Equal(a))
}

func TestGetRawByName(t *testing.T) {
	factory := testFactory()
	a := testResourceList(factory, "1", "1Gi")

	cpu, err := a.GetRawByName("cpu")
	assert.Nil(t, err)
	assert.Equal(t, int64(1000), cpu)

	_, err = a.GetRawByName("missing")
	assert.NotNil(t, err)
}

func TestGetRawByName_HandlesEmptyCorrectly(t *testing.T) {
	empty := ResourceList{}
	_, err := empty.GetRawByName("cpu")
	assert.NotNil(t, err)
}

func TestGetRawByNameZeroIfMissing(t *testing.T) {
	factory := testFactory()
	a := testResourceList(factory, "1", "1Gi")

	assert.Equal(t, int64(1000), a.GetRawByNameZeroIfMissing("cpu"))
	assert.Equal(t, int64(0), a.GetRawByNameZeroIfMissing("missing"))
}

func TestGetRawByNameZeroIfMissing_HandlesEmptyCorrectly(t *testing.T) {
	empty := ResourceList{}
	assert.Equal(t, int64(0), empty.GetRawByNameZeroIfMissing("missing"))
}

func TestGetByNameZeroIfMissing(t *testing.T) {
	factory := testFactory()
	a := testResourceList(factory, "1", "1Gi")

	assert.Equal(t, *k8sResource.NewScaledQuantity(1000, k8sResource.Milli), a.GetByNameZeroIfMissing("cpu"))
	assert.Equal(t, k8sResource.Quantity{}, a.GetByNameZeroIfMissing("missing"))
}

func TestGetByNameZeroIfMissing_HandlesEmptyCorrectly(t *testing.T) {
	empty := ResourceList{}
	assert.Equal(t, k8sResource.Quantity{}, empty.GetByNameZeroIfMissing("missing"))
}

func TestGetAll(t *testing.T) {
	factory := testFactory()
	a := testResourceList(factory, "1", "1Gi")

	zero := *k8sResource.NewScaledQuantity(0, k8sResource.Scale(0))
	zeroMillis := *k8sResource.NewScaledQuantity(0, k8sResource.Milli)
	expected := []Resource{
		{Name: "memory", Value: *k8sResource.NewScaledQuantity(1024*1024*1024, k8sResource.Scale(0)), Scale: k8sResource.Scale(0), Type: Kubernetes},
		{Name: "ephemeral-storage", Value: zero, Scale: k8sResource.Scale(0), Type: Kubernetes},
		{Name: "cpu", Value: *k8sResource.NewScaledQuantity(1000, k8sResource.Milli), Scale: k8sResource.Milli, Type: Kubernetes},
		{Name: "nvidia.com/gpu", Value: zeroMillis, Scale: k8sResource.Milli, Type: Kubernetes},
		{Name: "external-storage-connections", Value: zero, Scale: k8sResource.Scale(0), Type: Floating},
		{Name: "external-storage-bytes", Value: zero, Scale: k8sResource.Scale(0), Type: Floating},
	}

	assert.Equal(t, expected, a.GetAll())
}

func TestGetAll_HandlesEmptyCorrectly(t *testing.T) {
	empty := ResourceList{}
	assert.Equal(t, 0, len(empty.GetAll()))
}

func TestToMap(t *testing.T) {
	factory := testFactory()
	a := testResourceList(factory, "1", "1Gi")
	expected := map[string]k8sResource.Quantity{
		"memory":                       *k8sResource.NewScaledQuantity(1024*1024*1024, k8sResource.Scale(0)),
		"ephemeral-storage":            *k8sResource.NewScaledQuantity(0, k8sResource.Scale(0)),
		"cpu":                          *k8sResource.NewScaledQuantity(1000, k8sResource.Milli),
		"nvidia.com/gpu":               *k8sResource.NewScaledQuantity(0, k8sResource.Milli),
		"external-storage-connections": *k8sResource.NewScaledQuantity(0, k8sResource.Scale(0)),
		"external-storage-bytes":       *k8sResource.NewScaledQuantity(0, k8sResource.Scale(0)),
	}
	assert.Equal(t, expected, a.ToMap())
}

func TestToMap_HandlesEmptyCorrectly(t *testing.T) {
	empty := ResourceList{}
	assert.Equal(t, map[string]k8sResource.Quantity{}, empty.ToMap())
}

func TestAllZero(t *testing.T) {
	factory := testFactory()
	assert.True(t, testResourceList(factory, "0", "0").AllZero())
	assert.False(t, testResourceList(factory, "1", "0").AllZero())
	assert.False(t, testResourceList(factory, "1", "1").AllZero())
	assert.False(t, testResourceList(factory, "0", "-1").AllZero())
}

func TestAllZero_HandlesEmptyCorrectly(t *testing.T) {
	empty := ResourceList{}
	assert.True(t, empty.AllZero())
}

func TestFloorAtZero(t *testing.T) {
	factory := testFactory()

	assert.Equal(t, testResourceList(factory, "0", "1Ki"), testResourceList(factory, "-1", "1Ki").FloorAtZero())
}

func TestFloorAtZero_HandlesEmptyCorrectly(t *testing.T) {
	assert.Equal(t, ResourceList{}, ResourceList{}.FloorAtZero())
}

func TestHasNegativeValues(t *testing.T) {
	factory := testFactory()
	assert.False(t, testResourceList(factory, "0", "0").HasNegativeValues())
	assert.False(t, testResourceList(factory, "1", "0").HasNegativeValues())
	assert.True(t, testResourceList(factory, "-1", "1").HasNegativeValues())
	assert.True(t, testResourceList(factory, "-1", "-1").HasNegativeValues())
}

func TestHasNegativeValues_HandlesEmptyCorrectly(t *testing.T) {
	empty := ResourceList{}
	assert.False(t, empty.HasNegativeValues())
}

func TestIsEmpty(t *testing.T) {
	factory := testFactory()

	nonZero := testResourceList(factory, "1", "1")
	zero := testResourceList(factory, "0", "0")
	empty := ResourceList{}

	assert.False(t, nonZero.IsEmpty())
	assert.False(t, zero.IsEmpty())
	assert.True(t, empty.IsEmpty())
}

func TestExceedsAvailable(t *testing.T) {
	factory := testFactory()

	message, _, _, exceeds := testResourceList(factory, "1", "1").ExceedsAvailable(testResourceList(factory, "2", "1"))
	assert.Equal(t, "", message)
	assert.False(t, exceeds)

	message, availableReturned, requiredReturned, exceeds := testResourceList(factory, "10", "1").ExceedsAvailable(testResourceList(factory, "5", "2"))
	assert.Equal(t, "cpu", message)
	assert.True(t, exceeds)
	assert.Equal(t, k8sResource.NewScaledQuantity(10000, k8sResource.Milli), &requiredReturned)
	assert.Equal(t, k8sResource.NewScaledQuantity(5000, k8sResource.Milli), &availableReturned)
}

func TestExceedsAvailable_HandlesEmptyCorrectly(t *testing.T) {
	factory := testFactory()
	empty := ResourceList{}
	notEmpty := testResourceList(factory, "1", "1Ki")
	notEmptyNegative := testResourceList(factory, "-1", "-1Ki")

	message, _, _, exceeds := empty.ExceedsAvailable(empty)
	assert.Equal(t, "", message)
	assert.False(t, exceeds)

	message, _, _, exceeds = empty.ExceedsAvailable(notEmpty)
	assert.Equal(t, "", message)
	assert.False(t, exceeds)

	message, availableReturned, requiredReturned, exceeds := notEmpty.ExceedsAvailable(empty)
	assert.Equal(t, "memory", message)
	assert.True(t, exceeds)
	assert.Equal(t, k8sResource.NewScaledQuantity(1024, 0), &requiredReturned)
	assert.Equal(t, k8sResource.Quantity{}, availableReturned)

	message, _, _, exceeds = notEmptyNegative.ExceedsAvailable(empty)
	assert.Equal(t, "", message)
	assert.False(t, exceeds)

	message, availableReturned, requiredReturned, exceeds = empty.ExceedsAvailable(notEmptyNegative)
	assert.Equal(t, "memory", message)
	assert.True(t, exceeds)
	assert.Equal(t, k8sResource.NewScaledQuantity(-1024, 0), &availableReturned)
	assert.Equal(t, k8sResource.Quantity{}, requiredReturned)
}

func TestOfType(t *testing.T) {
	factory := testFactory()

	rl := factory.FromJobResourceListIgnoreUnknown(map[string]k8sResource.Quantity{
		"cpu":                          k8sResource.MustParse("2"),
		"external-storage-connections": k8sResource.MustParse("100"),
	})

	assert.Equal(t,
		factory.FromJobResourceListIgnoreUnknown(map[string]k8sResource.Quantity{
			"cpu": k8sResource.MustParse("2"),
		}),
		rl.OfType(Kubernetes))

	assert.Equal(t,
		factory.FromJobResourceListIgnoreUnknown(map[string]k8sResource.Quantity{
			"external-storage-connections": k8sResource.MustParse("100"),
		}),
		rl.OfType(Floating))
}

func TestOfType_HandlesEmptyCorrectly(t *testing.T) {
	assert.Equal(t, ResourceList{}, ResourceList{}.OfType(Kubernetes))
	assert.Equal(t, ResourceList{}, ResourceList{}.OfType(Floating))
}

func TestCap(t *testing.T) {
	factory := testFactory()

	assert.Equal(t, testResourceList(factory, "1", "2Ki"), testResourceList(factory, "1", "2Ki").Cap(testResourceList(factory, "2", "4Ki")))
	assert.Equal(t, testResourceList(factory, "1", "1Ki"), testResourceList(factory, "1", "4Ki").Cap(testResourceList(factory, "2", "1Ki")))
}

func TestCap_HandlesEmptyCorrectly(t *testing.T) {
	factory := testFactory()

	assert.Equal(t, testResourceList(factory, "1", "1Ki"), testResourceList(factory, "1", "1Ki").Cap(ResourceList{}))
	assert.Equal(t, ResourceList{}, ResourceList{}.Cap(testResourceList(factory, "1", "1Ki")))
	assert.Equal(t, ResourceList{}, ResourceList{}.Cap(ResourceList{}))
}

func TestExceeds(t *testing.T) {
	factory := testFactory()

	assert.False(t, testResourceList(factory, "0", "0Ki").Exceeds(testResourceList(factory, "0", "0Ki")))
	assert.False(t, testResourceList(factory, "1", "1Ki").Exceeds(testResourceList(factory, "1", "1Ki")))
	assert.True(t, testResourceList(factory, "2", "1Ki").Exceeds(testResourceList(factory, "1", "1Ki")))
	assert.False(t, testResourceList(factory, "1", "1Ki").Exceeds(testResourceList(factory, "2", "1Ki")))
}

func TestExceeds_HandlesEmptyCorrectly(t *testing.T) {
	factory := testFactory()

	assert.True(t, testResourceList(factory, "1", "1Ki").Exceeds(ResourceList{}))
	assert.False(t, ResourceList{}.Exceeds(testResourceList(factory, "1", "1Ki")))
	assert.False(t, ResourceList{}.Exceeds(ResourceList{}))
}

func TestAdd(t *testing.T) {
	factory := testFactory()

	assert.Equal(t, testResourceList(factory, "3", "6Ki"), testResourceList(factory, "1", "2Ki").Add(testResourceList(factory, "2", "4Ki")))
	assert.Equal(t, testResourceList(factory, "-1", "-2Ki"), testResourceList(factory, "1", "2Ki").Add(testResourceList(factory, "-2", "-4Ki")))
}

func TestAdd_HandlesEmptyCorrectly(t *testing.T) {
	factory := testFactory()

	assert.Equal(t, testResourceList(factory, "1", "1Ki"), testResourceList(factory, "1", "1Ki").Add(ResourceList{}))
	assert.Equal(t, testResourceList(factory, "1", "1Ki"), ResourceList{}.Add(testResourceList(factory, "1", "1Ki")))
	assert.Equal(t, ResourceList{}, ResourceList{}.Add(ResourceList{}))
}

func TestSubtract(t *testing.T) {
	factory := testFactory()

	assert.Equal(t, testResourceList(factory, "1", "1Ki"), testResourceList(factory, "2", "2Ki").Subtract(testResourceList(factory, "1", "1Ki")))
	assert.Equal(t, testResourceList(factory, "-1", "-1Ki"), testResourceList(factory, "1", "1Ki").Subtract(testResourceList(factory, "2", "2Ki")))
}

func TestSubtract_HandlesEmptyCorrectly(t *testing.T) {
	factory := testFactory()

	assert.Equal(t, testResourceList(factory, "1", "1Ki"), testResourceList(factory, "1", "1Ki").Subtract(ResourceList{}))
	assert.Equal(t, testResourceList(factory, "-1", "-1Ki"), ResourceList{}.Subtract(testResourceList(factory, "1", "1Ki")))
	assert.Equal(t, ResourceList{}, ResourceList{}.Subtract(ResourceList{}))
}

func TestMultiply(t *testing.T) {
	factory := testFactory()

	assert.Equal(t,
		testResourceList(factory, "100", "150Ki"),
		testResourceList(factory, "400", "200Ki").Multiply(
			testResourceFractionList(factory, 0.25, 0.75, 1)))
	assert.Equal(t,
		testResourceList(factory, "0", "0"),
		testResourceList(factory, "0", "200Ki").Multiply(
			testResourceFractionList(factory, 0.25, 0, 1)))
	assert.Equal(t,
		testResourceList(factory, "2", "100Ki"),
		testResourceList(factory, "2", "100Ki").Multiply(
			testResourceFractionList(factory, 1, 1, 1)))
	assert.Equal(t,
		testResourceList(factory, "-100", "150Ki"),
		testResourceList(factory, "400", "-200Ki").Multiply(
			testResourceFractionList(factory, -0.25, -0.75, 1)))
}

func TestMultiply_HandlesInfinityCorrectly(t *testing.T) {
	factory := testFactory()

	result1 := testResourceList(factory, "100", "100Ki").Multiply(testResourceFractionList(factory, 0.75, math.Inf(1), 1))
	assert.Equal(t, int64(75000), result1.GetRawByNameZeroIfMissing("cpu"))
	assert.Equal(t, int64(math.MaxInt64), result1.GetRawByNameZeroIfMissing("memory"))

	result2 := testResourceList(factory, "100", "0").Multiply(testResourceFractionList(factory, 0.75, math.Inf(1), 1))
	assert.Equal(t, int64(math.MaxInt64), result2.GetRawByNameZeroIfMissing("memory"))

	result3 := testResourceList(factory, "100", "-100Ki").Multiply(testResourceFractionList(factory, 0.75, math.Inf(1), 1))
	assert.Equal(t, int64(math.MinInt64), result3.GetRawByNameZeroIfMissing("memory"))
}

func TestMultiply_HandlesMinusInfinityCorrectly(t *testing.T) {
	factory := testFactory()

	result1 := testResourceList(factory, "100", "100Ki").Multiply(testResourceFractionList(factory, 0.75, math.Inf(-1), 1))
	assert.Equal(t, int64(75000), result1.GetRawByNameZeroIfMissing("cpu"))
	assert.Equal(t, int64(math.MinInt64), result1.GetRawByNameZeroIfMissing("memory"))

	result2 := testResourceList(factory, "100", "0").Multiply(testResourceFractionList(factory, 0.75, math.Inf(-1), 1))
	assert.Equal(t, int64(math.MinInt64), result2.GetRawByNameZeroIfMissing("memory"))

	result3 := testResourceList(factory, "100", "-100Ki").Multiply(testResourceFractionList(factory, 0.75, math.Inf(-1), 1))
	assert.Equal(t, int64(math.MaxInt64), result3.GetRawByNameZeroIfMissing("memory"))
}

func TestMultiply_HandlesEmptyCorrectly(t *testing.T) {
	factory := testFactory()

	assert.Equal(t, ResourceList{}, ResourceList{}.Multiply(ResourceFractionList{}))
	assert.Equal(t, ResourceList{}, ResourceList{}.Multiply(testResourceFractionList(factory, 1, 1, 1)))
	assert.Equal(t, ResourceList{}, testResourceList(factory, "1", "1Ki").Multiply(ResourceFractionList{}))
}

func TestDivideZeroOnError(t *testing.T) {
	factory := testFactory()

	expected := testResourceFractionList(factory, 0.5, 0.25, 0)
	actual := testResourceList(factory, "2", "2Ki").DivideZeroOnError(testResourceList(factory, "4", "8Ki"))
	assert.Equal(t, expected, actual)
}

func TestDDivideZeroOnError_HandlesZeroDenominatorCorrectly(t *testing.T) {
	factory := testFactory()

	expected := testResourceFractionList(factory, 2, 0, 0)
	actual := testResourceList(factory, "2", "2Ki").DivideZeroOnError(testResourceList(factory, "1", "0Ki"))
	assert.Equal(t, expected, actual)
}

func TestDivideZeroOnError_HandlesEmptyCorrectly(t *testing.T) {
	factory := testFactory()

	assert.Equal(t, ResourceFractionList{}, testResourceList(factory, "1", "1Ki").DivideZeroOnError(ResourceList{}))
	assert.Equal(t, ResourceFractionList{}, ResourceList{}.DivideZeroOnError(testResourceList(factory, "1", "1Ki")))
	assert.Equal(t, ResourceFractionList{}, ResourceList{}.DivideZeroOnError(ResourceList{}))
}

func TestNegate(t *testing.T) {
	factory := testFactory()

	assert.Equal(t, testResourceList(factory, "-1", "-1Ki"), testResourceList(factory, "1", "1Ki").Negate())
	assert.Equal(t, testResourceList(factory, "1", "1Ki"), testResourceList(factory, "-1", "-1Ki").Negate())
}

func TestNegate_HandlesEmptyCorrectly(t *testing.T) {
	assert.Equal(t, ResourceList{}, ResourceList{}.Negate())
}

func TestString(t *testing.T) {
	factory := testFactory()

	assert.Equal(t, "(memory=102400,cpu=100)", testResourceList(factory, "100", "100Ki").String())
	assert.Equal(t, "(memory=102400)", testResourceList(factory, "0", "100Ki").String())
	assert.Equal(t, "()", testResourceList(factory, "0", "0").String())
}

func TestString_HandlesEmptyCorrectly(t *testing.T) {
	assert.Equal(t, "(empty)", ResourceList{}.String())
}

func TestResourceListAccumulator(t *testing.T) {
	factory := testFactory()
	acc := testResourceList(factory, "1", "1Gi").Accumulator()
	acc.Add(testResourceList(factory, "2", "2Gi"))
	assert.Equal(t, testResourceList(factory, "3", "3Gi"), acc.ToResourceList())

	emptyAcc := ResourceList{}.Accumulator()
	emptyAcc.Add(testResourceList(factory, "1", "1Gi"))
	assert.Equal(t, testResourceList(factory, "1", "1Gi"), emptyAcc.ToResourceList())
	assert.Equal(t, ResourceList{}, (&ResourceListAccumulator{}).ToResourceList())
}

func testResourceList(factory *ResourceListFactory, cpu string, memory string) ResourceList {
	return factory.FromJobResourceListIgnoreUnknown(map[string]k8sResource.Quantity{
		"cpu":    k8sResource.MustParse(cpu),
		"memory": k8sResource.MustParse(memory),
	})
}

func testResourceFractionList(factory *ResourceListFactory, cpu float64, memory float64, defaultValue float64) ResourceFractionList {
	return factory.MakeResourceFractionList(map[string]float64{
		"cpu":    cpu,
		"memory": memory,
	}, defaultValue)
}
