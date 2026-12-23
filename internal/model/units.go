package model

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/govengers/builder/internal/glob"
)

// UnitKind is how a recipe's run is cut into units (B119): Go's test binaries in W11; Bun and
// Playwright come with W13.
type UnitKind string

// The kinds of units.
const UnitKindGo UnitKind = "go"

// UnitKinds are every kind of units, in the order the generated clients list them.
func UnitKinds() []UnitKind { return []UnitKind{UnitKindGo} }

// The flags a recipe's units may carry (B119): -race for the build, -shuffle=on and -short for
// the run; nothing else, so a tree still chooses nothing that judges it (B13).
const (
	UnitFlagRace    = "-race"
	UnitFlagShuffle = "-shuffle=on"
	UnitFlagShort   = "-short"
)

// UnitFlags are every flag a recipe's units may carry.
func UnitFlags() []string { return []string{UnitFlagRace, UnitFlagShuffle, UnitFlagShort} }

// The bounds of a units declaration; the database bounds its stored size.
const (
	maximumUnitPatterns  = 50
	maximumUnitTags      = 20
	maximumUnitInputs    = 50
	maximumUnitPathBytes = 4096
	maximumUnitTagBytes  = 64
	// maximumUnitsBytes bounds a declaration's canonical JSON, as the column's CHECK does (00032).
	maximumUnitsBytes  = 64 << 10
	defaultUnitTimeout = 600 * time.Second
)

var unitTagPattern = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.]*$`)

// validUnitPattern: a package pattern relative to /workspace (B119, B120), "." or "./dir", either
// optionally followed by "/...": every segment a directory name as Go takes one, in any script,
// neither empty nor "." nor "..", without whitespace, and valid UTF-8 without NUL.
func validUnitPattern(pattern string) bool {
	if !storableText(pattern) || strings.ContainsFunc(pattern, unicode.IsSpace) {
		return false
	}
	rest, found := strings.CutPrefix(pattern, ".")
	if !found {
		return false
	}
	rest = strings.TrimSuffix(rest, "/...")
	if rest == "" {
		return true
	}
	segments, found := strings.CutPrefix(rest, "/")
	if !found {
		return false
	}
	return !slices.ContainsFunc(strings.Split(segments, "/"), func(segment string) bool { return segment == "" || segment == "." || segment == ".." })
}

// Units is the declaration of a recipe whose run is cut into units (B119): the packages to test,
// the build tags, the closed flags, one unit's timeout, per package pattern the paths of the tree
// its tests read beyond its closure (B121), the packages whose units may replay an earlier result
// (Reuse: the recipe's owner states that everything their tests read beyond the closure is logged
// or named in Inputs) and the packages whose units never replay (B122).
type Units struct {
	Kind     UnitKind
	Packages []string
	Tags     []string
	Flags    []string
	Timeout  time.Duration
	Inputs   map[string][]string
	Reuse    []string
	Uncached []string
}

// canonicalUnits is the declaration's one encoding: fields in a fixed order, every list sorted
// and the inputs' map keys sorted by encoding/json, so equal declarations encode equally.
type canonicalUnits struct {
	Kind           UnitKind            `json:"kind"`
	Packages       []string            `json:"packages"`
	Tags           []string            `json:"tags"`
	Flags          []string            `json:"flags"`
	TimeoutSeconds int64               `json:"timeoutSeconds"`
	Inputs         map[string][]string `json:"inputs"`
	Reuse          []string            `json:"reuse,omitempty"` // left out when empty: a declaration without it encodes as before
	Uncached       []string            `json:"uncached"`
}

// Canonical is the declaration's canonical JSON (B130): what a run copies, what B74's key
// compares and what its ordering lock hashes; two declarations that differ only in the order of
// their lists encode equally.
func (u Units) Canonical() string {
	sorted := func(values []string) []string {
		out := slices.Clone(values)
		if out == nil {
			out = []string{}
		}
		slices.Sort(out)
		return out
	}
	inputs := make(map[string][]string, len(u.Inputs))
	for pattern, globs := range u.Inputs {
		inputs[pattern] = sorted(globs)
	}
	encoded, err := json.Marshal(canonicalUnits{
		Kind: u.Kind, Packages: sorted(u.Packages), Tags: sorted(u.Tags), Flags: sorted(u.Flags),
		TimeoutSeconds: int64(u.Timeout / time.Second), Inputs: inputs, Reuse: sorted(u.Reuse), Uncached: sorted(u.Uncached),
	})
	if err != nil {
		panic("model: a units declaration is always encodable: " + err.Error())
	}
	return string(encoded)
}

// UnitsCanonical answers the recipe's canonical units declaration, "" for a command recipe.
func (r Recipe) UnitsCanonical() string {
	if r.Units == nil {
		return ""
	}
	return r.Units.Canonical()
}

// ParseUnits reads a declaration from its canonical JSON (a stored copy).
func ParseUnits(encoded []byte) (*Units, error) {
	var stored canonicalUnits
	if err := json.Unmarshal(encoded, &stored); err != nil {
		return nil, err
	}
	return &Units{
		Kind: stored.Kind, Packages: stored.Packages, Tags: stored.Tags, Flags: stored.Flags,
		Timeout: time.Duration(stored.TimeoutSeconds) * time.Second, Inputs: stored.Inputs, Reuse: stored.Reuse, Uncached: stored.Uncached,
	}, nil
}

// WithDefaults answers the declaration with an unset timeout at 600 s, or the recipe's
// timeout when that is shorter (one unit never outlasts its run).
func (u Units) WithDefaults(recipeTimeout time.Duration) Units {
	if u.Timeout == 0 {
		u.Timeout = min(defaultUnitTimeout, recipeTimeout)
	}
	return u
}

// withRecipeDefaults answers recipes with every units declaration's unset timeout filled in
// (Units.WithDefaults) and every part's defaults (withPartDefaults); the caller's recipes stay as
// they are.
func withRecipeDefaults(recipes []Recipe) []Recipe {
	filled := slices.Clone(recipes)
	for index, recipe := range filled {
		filled[index] = withPartDefaults(recipe)
		if recipe.Units != nil {
			units := recipe.Units.WithDefaults(recipe.Timeout)
			filled[index].Units = &units
		}
	}
	return filled
}

// validateUnits names the broken rules of a recipe's units declaration under field (B119).
func validateUnits(broken violations, field string, units Units, recipeTimeout time.Duration) {
	if units.Kind != UnitKindGo {
		broken.add(field+".kind", "go")
	}
	if len(units.Packages) == 0 || len(units.Packages) > maximumUnitPatterns || !validPatterns(units.Packages) {
		broken.add(field+".packages", "1 to 50 unique patterns, each \".\" or \"./dir\", optionally ending in \"/...\"")
	}
	switch {
	case slices.Contains(units.Tags, "race"):
		broken.add(field+".tags", "not race: the flag -race builds with the race detector, and its tag alone would not")
	case len(units.Tags) > maximumUnitTags || slices.ContainsFunc(units.Tags, func(tag string) bool {
		return len(tag) > maximumUnitTagBytes || !unitTagPattern.MatchString(tag)
	}) || hasDuplicates(units.Tags):
		broken.add(field+".tags", "at most 20 unique build tags of letters, digits, '_' and '.', each at most 64 bytes")
	}
	if slices.ContainsFunc(units.Flags, func(flag string) bool { return !slices.Contains(UnitFlags(), flag) }) || hasDuplicates(units.Flags) {
		broken.add(field+".flags", "unique flags of "+strings.Join(UnitFlags(), ", "))
	}
	if units.Timeout < time.Second || units.Timeout > recipeTimeout || units.Timeout%time.Second != 0 {
		broken.add(field+".timeoutSeconds", "1 to the recipe's timeoutSeconds: one unit's bound, the recipe's is the run's")
	}
	if len(units.Inputs) > maximumUnitPatterns {
		broken.add(field+".inputs", "at most 50 package patterns")
	}
	for pattern, globs := range units.Inputs {
		if !validUnitPattern(pattern) || len(globs) == 0 || len(globs) > maximumUnitInputs || !validInputGlobs(globs) {
			broken.add(field+".inputs["+strconv.Quote(pattern)+"]", inputsRule(globs,
				"a package pattern with 1 to 50 unique paths of the tree, each a path.Match pattern relative to /workspace, without '..' or a leading '/', optionally ending in \"/...\" for the subtree"))
		}
	}
	if len(units.Reuse) > maximumUnitPatterns || !validPatterns(units.Reuse) {
		broken.add(field+".reuse", "at most 50 unique package patterns")
	}
	if len(units.Uncached) > maximumUnitPatterns || !validPatterns(units.Uncached) {
		broken.add(field+".uncached", "at most 50 unique package patterns")
	}
	if len(units.Canonical()) > maximumUnitsBytes {
		broken.add(field, "at most 64 KiB as stored")
	}
}

func validPatterns(patterns []string) bool {
	return !hasDuplicates(patterns) && !slices.ContainsFunc(patterns, func(pattern string) bool { return !validUnitPattern(pattern) })
}

// validInputGlobs: the dialect of package glob (B119's inputs), each at most 4096 bytes, unique.
func validInputGlobs(globs []string) bool {
	return !hasDuplicates(globs) && !slices.ContainsFunc(globs, func(pattern string) bool {
		return len(pattern) > maximumUnitPathBytes || !glob.Valid(pattern)
	})
}

// inputsRule is what a refused list of inputs is told: the segment that is no pattern by itself,
// when one is not (the match is segment by segment, so a class or an escape cannot reach over a
// "/"), else rule.
func inputsRule(patterns []string, rule string) string {
	for _, pattern := range patterns {
		segments, _ := glob.Split(pattern)
		for _, segment := range segments {
			if segment != "" && segment != "." && segment != ".." && !glob.Valid(segment) {
				return fmt.Sprintf("the segment %q of %q is no path.Match pattern on its own: a class or an escape cannot reach over a '/'", segment, pattern)
			}
		}
	}
	return rule
}

func hasDuplicates(values []string) bool {
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		if seen[value] {
			return true
		}
		seen[value] = true
	}
	return false
}
