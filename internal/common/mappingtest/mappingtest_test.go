package mappingtest

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// recorder is a T that remembers what was reported, so that the checks can be tested for failing.
type recorder struct{ reported []string }

func (r *recorder) Helper() {}
func (r *recorder) Errorf(format string, args ...any) {
	r.reported = append(r.reported, fmt.Sprintf(format, args...))
}
func (r *recorder) all() string { return strings.Join(r.reported, "\n") }

type Source struct {
	Name     string
	Count    int64
	Enabled  bool
	Note     *string
	Code     *int32
	At       time.Time
	Maybe    *time.Time
	Labels   map[string]string
	Children []*Child
	State    string
	unused   int // not exported, so not looked at
}

type Child struct{ Id string }

type Target struct {
	Name     string
	Count    int64
	Enabled  bool
	Note     string
	Code     *int32
	At       time.Time
	Maybe    *time.Time
	Labels   map[string]string
	Children []string
	State    int
}

// A conversion that copies everything.
func complete(s *Source) *Target {
	_ = s.unused // read, and never copied: it is not exported, so the checks do not look at it
	t := &Target{Name: s.Name, Count: s.Count, Enabled: s.Enabled, Code: s.Code, At: s.At, Maybe: s.Maybe, Labels: s.Labels}
	if s.Note != nil {
		t.Note = *s.Note
	}
	for _, c := range s.Children {
		t.Children = append(t.Children, c.Id)
	}
	if s.State == "ready" {
		t.State = 1
	} else if s.State == "done" {
		t.State = 2
	}
	return t
}

var states = map[string][2]any{"State": {"ready", "done"}}

func TestACompleteConversionPasses(t *testing.T) {
	r := &recorder{}

	EveryInputFieldIsUsed(r, complete, Options{Values: states})
	EveryOutputFieldIsSet(r, complete, Options{Values: states})

	assert.Empty(t, r.reported)
}

func TestAFieldThatIsNotCopiedIsFound(t *testing.T) {
	// One for each kind of field, as how a field is changed depends on what it is.
	forgets := map[string]func(*Source, *Target){
		"Name":     func(s *Source, t *Target) { t.Name = "" },
		"Count":    func(s *Source, t *Target) { t.Count = 0 },
		"Enabled":  func(s *Source, t *Target) { t.Enabled = false },
		"Note":     func(s *Source, t *Target) { t.Note = "" },
		"Code":     func(s *Source, t *Target) { t.Code = nil },
		"At":       func(s *Source, t *Target) { t.At = time.Time{} },
		"Maybe":    func(s *Source, t *Target) { t.Maybe = nil },
		"Labels":   func(s *Source, t *Target) { t.Labels = nil },
		"Children": func(s *Source, t *Target) { t.Children = nil },
		"State":    func(s *Source, t *Target) { t.State = 0 },
	}
	for field, forget := range forgets {
		t.Run(field, func(t *testing.T) {
			r := &recorder{}
			lossy := func(s *Source) *Target {
				out := complete(s)
				forget(s, out)
				return out
			}

			EveryInputFieldIsUsed(r, lossy, Options{Values: states})

			assert.Contains(t, r.all(), "Source."+field+" is not used")
			assert.Equal(t, 2, len(r.reported), "only that field is reported: %v", r.reported)
		})
	}
}

func TestAFieldOfTheOutputThatIsNeverSetIsFound(t *testing.T) {
	r := &recorder{}
	neverSetsCount := func(s *Source) *Target {
		out := complete(s)
		out.Count = 0
		return out
	}

	EveryOutputFieldIsSet(r, neverSetsCount, Options{Values: states})

	assert.Contains(t, r.all(), "Target.Count is not set")
	assert.NotContains(t, r.all(), "Target.Name")
}

func TestAFieldThatIsIgnoredWithAReasonIsNotReported(t *testing.T) {
	r := &recorder{}
	ignoresNote := func(s *Source) *Target {
		out := complete(s)
		out.Note = ""
		return out
	}
	opts := Options{Values: states, Ignore: map[string]string{"Note": "the note is not shown"}}

	EveryInputFieldIsUsed(r, ignoresNote, opts)
	EveryOutputFieldIsSet(r, ignoresNote, opts)

	assert.Empty(t, r.reported)
}

func TestIgnoringAFieldNeedsAReasonAndAFieldThatIsThere(t *testing.T) {
	r := &recorder{}
	EveryInputFieldIsUsed(r, complete, Options{Values: states, Ignore: map[string]string{"Note": "  "}})
	assert.Contains(t, r.all(), "Note of mappingtest.Source is ignored without a reason")

	r = &recorder{}
	EveryOutputFieldIsSet(r, complete, Options{Values: states, Ignore: map[string]string{"Gone": "it was removed"}})
	assert.Contains(t, r.all(), "Gone is ignored, and mappingtest.Target has no such field")
}

// A field that can only hold some values is not found to be used unless it is given values that the function tells apart.
func TestAFieldWithADomainNeedsValues(t *testing.T) {
	r := &recorder{}

	EveryInputFieldIsUsed(r, complete, Options{}) // State is "value-N", which is no state: it is 0 either way

	assert.Contains(t, r.all(), "Source.State is not used")
}

// A type that is a time, such as the date of a swagger model, is filled like one, not field by field.
func TestATypeThatIsATimeIsFilledAsATime(t *testing.T) {
	type date time.Time
	type withDate struct{ Created date }
	type out struct{ Created time.Time }
	convert := func(s *withDate) *out { return &out{Created: time.Time(s.Created)} }
	r := &recorder{}

	EveryInputFieldIsUsed(r, convert, Options{})
	EveryOutputFieldIsSet(r, convert, Options{})

	assert.Empty(t, r.reported)
}
