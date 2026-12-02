// Package mappingtest checks functions that copy one struct into another, such as the conversion of a job as Lookout reads
// it into the job of an API.
//
// Such a function is written by hand, field by field, and nothing makes it keep up with the structs: a field that is
// added to the one and forgotten in the function does not fail to compile or to run, it is just never there. The checks
// here find that, by what the function does and not by what it says.
package mappingtest

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"
)

// T is what the checks need of a test. A *testing.T is one.
type T interface {
	Helper()
	Errorf(format string, args ...any)
}

// Options says what is not the same for every field.
type Options struct {
	// Ignore are the fields that are not mapped, with the reason that they are not. A reason is required, as a field that
	// is ignored for no reason is how a forgotten field looks.
	Ignore map[string]string
	// Values are two different values for the fields that cannot hold any value, such as one that is the name of a
	// state: the first is what the field has, and the second is what it is changed to. The values are of the type of the
	// field. Only the fields of the struct itself are looked up, not those of the structs in it.
	Values map[string][2]any
}

// EveryInputFieldIsUsed checks that each field of the input of convert changes what it returns: it fills the input with
// values, changes one field at a time, and reports the fields that the output does not notice. Such a field is one that
// is read and then not used.
func EveryInputFieldIsUsed[In, Out any](t T, convert func(*In) *Out, opts Options) {
	t.Helper()
	structType := reflect.TypeOf(*new(In))
	if structType.Kind() != reflect.Struct {
		t.Errorf("%s is not a struct", structType)
		return
	}
	if !ignoresAreExplained(t, structType, opts) {
		return
	}
	baseline := convert(filled[In](0, opts))

	var unused []string
	for i := 0; i < structType.NumField(); i++ {
		field := structType.Field(i)
		if !field.IsExported() || isGeneratedBookkeeping(field.Name) || opts.Ignore[field.Name] != "" {
			continue
		}
		changed := filled[In](0, opts)
		target := reflect.ValueOf(changed).Elem().Field(i)
		if values, ok := opts.Values[field.Name]; ok {
			target.Set(reflect.ValueOf(values[1]).Convert(field.Type))
		} else {
			fillDifferently(target)
		}
		if reflect.DeepEqual(baseline, convert(changed)) {
			unused = append(unused, field.Name)
		}
	}
	if len(unused) > 0 {
		t.Errorf("%s of %s do not change what %T has: a field that is not copied is a field that is lost",
			plural("field", unused), structType, *new(Out))
		for _, name := range unused {
			t.Errorf("  %s.%s is not used", structType.Name(), name)
		}
	}
}

// EveryOutputFieldIsSet checks that each field of what convert returns has a value when its input has a value for
// everything: a field of the output that nothing sets is one that was added and not filled in.
func EveryOutputFieldIsSet[In, Out any](t T, convert func(*In) *Out, opts Options) {
	t.Helper()
	outType := reflect.TypeOf(*new(Out))
	if outType.Kind() != reflect.Struct {
		t.Errorf("%s is not a struct", outType)
		return
	}
	if !ignoresAreExplained(t, outType, opts) {
		return
	}
	out := reflect.ValueOf(convert(filled[In](0, opts))).Elem()

	var unset []string
	for i := 0; i < outType.NumField(); i++ {
		field := outType.Field(i)
		if !field.IsExported() || isGeneratedBookkeeping(field.Name) || opts.Ignore[field.Name] != "" {
			continue
		}
		if out.Field(i).IsZero() {
			unset = append(unset, field.Name)
		}
	}
	if len(unset) > 0 {
		t.Errorf("%s of %s are not set, though the input has everything: they were added and not filled in",
			plural("field", unset), outType)
		for _, name := range unset {
			t.Errorf("  %s.%s is not set", outType.Name(), name)
		}
	}
}

func plural(word string, names []string) string {
	if len(names) == 1 {
		return word
	}
	return word + "s"
}

// ignoresAreExplained fails for a field that is ignored for no reason, or that the struct does not have, which is a field
// that was removed or renamed and is still being ignored.
func ignoresAreExplained(t T, structType reflect.Type, opts Options) bool {
	t.Helper()
	ok := true
	names := make([]string, 0, len(opts.Ignore))
	for name := range opts.Ignore {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if _, exists := structType.FieldByName(name); !exists {
			t.Errorf("%s is ignored, and %s has no such field", name, structType)
			ok = false
		} else if strings.TrimSpace(opts.Ignore[name]) == "" {
			t.Errorf("%s of %s is ignored without a reason", name, structType)
			ok = false
		}
	}
	return ok
}

// isGeneratedBookkeeping is the fields that generated protobuf code adds for itself, which are not data.
func isGeneratedBookkeeping(name string) bool { return strings.HasPrefix(name, "XXX_") }

var timeType = reflect.TypeOf(time.Time{})

// filled is a pointer to a struct that has a value in every field, and the values of Options where it has them. What it
// checks is that a field is used, not that it is used for the right field of the output: two fields that are swapped are
// not noticed by this, and need a test that compares the output with what it should be.
func filled[S any](seed int, opts Options) *S {
	p := new(S)
	v := reflect.ValueOf(p).Elem()
	for i := 0; i < v.NumField(); i++ {
		field := v.Type().Field(i)
		if !field.IsExported() || isGeneratedBookkeeping(field.Name) {
			continue
		}
		if values, ok := opts.Values[field.Name]; ok {
			v.Field(i).Set(reflect.ValueOf(values[0]).Convert(field.Type))
			continue
		}
		fill(v.Field(i), seed+i*10)
	}
	return p
}

// fillDifferently changes v to a value that is not the one it has, whatever that is: a small number is the same for some
// seeds, so seeds are tried until the value is not.
func fillDifferently(v reflect.Value) {
	before := reflect.New(v.Type()).Elem()
	before.Set(v)
	for seed := 1; seed < 50; seed++ {
		fill(v, seed)
		if !reflect.DeepEqual(before.Interface(), v.Interface()) {
			return
		}
	}
	panic(fmt.Sprintf("no other value was found for a %s", v.Type()))
}

// fill gives v a value that is not its zero value, and that depends on seed.
func fill(v reflect.Value, seed int) {
	switch v.Kind() {
	case reflect.String:
		v.SetString(fmt.Sprintf("value-%d", seed))
	case reflect.Bool:
		v.SetBool(seed%2 == 0)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(int64(seed%7 + 1)) // small, as the number may be one of an enum
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(uint64(seed%7 + 1))
	case reflect.Float32, reflect.Float64:
		v.SetFloat(float64(seed) + 0.5)
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(v.Elem(), seed)
	case reflect.Slice:
		slice := reflect.MakeSlice(v.Type(), 1, 1)
		fill(slice.Index(0), seed)
		v.Set(slice)
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		key, value := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
		fill(key, seed)
		fill(value, seed)
		m.SetMapIndex(key, value)
		v.Set(m)
	case reflect.Struct:
		if v.Type().ConvertibleTo(timeType) { // a time, or a type that is one, such as a date of a swagger model
			at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC).Add(time.Duration(seed) * time.Hour)
			v.Set(reflect.ValueOf(at).Convert(v.Type()))
			return
		}
		for i := 0; i < v.NumField(); i++ {
			field := v.Type().Field(i)
			if field.IsExported() && !isGeneratedBookkeeping(field.Name) {
				fill(v.Field(i), seed+i)
			}
		}
	}
}
