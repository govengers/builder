package model

import (
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// RecipeKind says how much a recipe runs: `check` the quick gate, `full` everything (B13).
type RecipeKind string

// The kinds of a recipe.
const (
	RecipeKindCheck RecipeKind = "check"
	RecipeKindFull  RecipeKind = "full"
)

// RecipeKinds are every kind, in the order the generated clients list them.
func RecipeKinds() []RecipeKind { return []RecipeKind{RecipeKindCheck, RecipeKindFull} }

// The bounds of a project and its recipes; the database checks the same (DAT-007).
const (
	maximumImageLength     = 255
	maximumOriginURLLength = 2048
	maximumRecipes         = 50
	maximumArguments       = 100
	maximumArgumentLength  = 4096
	maximumRecipeTimeout   = 24 * time.Hour
	maximumSettingBranch   = 255 // the database's bound of a default branch and of a pattern
	maximumProtected       = 20
	maximumWarmRecipes     = 5
)

var (
	// projectNamePattern is the slug of a project (B60): its git URL and its API name.
	projectNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	recipeNamePattern  = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	// reservedProjectNames are the words livewire serves beside a resource's item route.
	reservedProjectNames = []string{"distinct", "export", "presence", "history"}
	originSchemes        = []string{"https", "http", "ssh", "git"}
)

// Recipe is what the server runs to judge a tree (B13): a command, an argument list, never a
// shell line, or units the run is cut into (B119), exactly one of the two, with the run's timeout.
type Recipe struct {
	Name    string
	Command []string // nil for a recipe with units
	Units   *Units   // nil for a recipe with a command
	Timeout time.Duration
	Kind    RecipeKind
}

// Project is a repository builder runs recipes for. Its name is a slug that never changes; it
// appears only in the git URL and the API, storage uses the id (B60).
type Project struct {
	ID        uuid.UUID
	Name      string
	Image     string
	OriginURL *string
	Recipes   []Recipe
	OriginSettings
	// OriginGeneration is raised by every change of the origin, its default branch, its protected
	// branches or its credential; OriginURLGeneration only by a change of the origin's URL, which
	// names the origin the mirror holds (B110, B111).
	OriginGeneration    int64
	OriginURLGeneration int64
	CreatedBy           uuid.UUID
	UpdatedBy           uuid.UUID
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

// Recipe answers the project's recipe of that name.
func (p Project) Recipe(name string) (Recipe, bool) {
	index := slices.IndexFunc(p.Recipes, func(recipe Recipe) bool { return recipe.Name == name })
	if index < 0 {
		return Recipe{}, false
	}
	return p.Recipes[index], true
}

// OriginSettings are the settings of B110 beside the origin's URL. DefaultBranch is required
// with a mirrored origin; ProtectedBranches empty protects the default branch alone; WarmRecipes
// are allowed only while the default branch is protected.
type OriginSettings struct {
	DefaultBranch     *string
	ProtectedBranches []string
	WarmRecipes       []string
}

// Mirrored says whether the project's origin is one the server mirrors: an https URL (B110).
// The schemes http, ssh and git stay storable but are not mirrored.
func (p Project) Mirrored() bool {
	return p.OriginURL != nil && MirroredOrigin(*p.OriginURL)
}

// MirroredOrigin says whether an origin URL is one the server mirrors: its parsed scheme is https,
// in whatever case it was written.
func MirroredOrigin(originURL string) bool {
	parsed, err := url.Parse(originURL)
	return err == nil && parsed.Scheme == "https"
}

// Protected answers the patterns that protect branches: the default branch alone when none are
// set (B110).
func (p Project) Protected() []BranchPattern {
	if len(p.ProtectedBranches) == 0 {
		if p.DefaultBranch == nil {
			return nil
		}
		return []BranchPattern{BranchPattern(*p.DefaultBranch)}
	}
	patterns := make([]BranchPattern, 0, len(p.ProtectedBranches))
	for _, pattern := range p.ProtectedBranches {
		patterns = append(patterns, BranchPattern(pattern))
	}
	return patterns
}

// SameSettings says whether two projects have the same image, origin and recipes.
func (p Project) SameSettings(other Project) bool {
	return len(p.Changes(other)) == 0
}

// FieldChange is one changed field of a project, with its value before and after, for the
// audit (INT-002).
type FieldChange struct {
	Field  string
	Before any
	After  any
}

// Changes answers the fields that differ from before to p: image, origin URL and recipes.
func (p Project) Changes(before Project) []FieldChange {
	var changes []FieldChange
	if p.Image != before.Image {
		changes = append(changes, FieldChange{Field: "image", Before: before.Image, After: p.Image})
	}
	if !sameOrigin(p.OriginURL, before.OriginURL) {
		changes = append(changes, FieldChange{Field: "originUrl", Before: before.OriginURL, After: p.OriginURL})
	}
	if !slices.EqualFunc(p.Recipes, before.Recipes, sameRecipe) {
		changes = append(changes, FieldChange{Field: "recipes", Before: before.Recipes, After: p.Recipes})
	}
	if !sameOrigin(p.DefaultBranch, before.DefaultBranch) {
		changes = append(changes, FieldChange{Field: "defaultBranch", Before: before.DefaultBranch, After: p.DefaultBranch})
	}
	if !slices.Equal(p.ProtectedBranches, before.ProtectedBranches) {
		changes = append(changes, FieldChange{Field: "protectedBranches", Before: before.ProtectedBranches, After: p.ProtectedBranches})
	}
	if !slices.Equal(p.WarmRecipes, before.WarmRecipes) {
		changes = append(changes, FieldChange{Field: "warmRecipes", Before: before.WarmRecipes, After: p.WarmRecipes})
	}
	return changes
}

// WithGenerations answers p with the generations a change from before raises (B110): the origin
// generation for a change of the URL, the default branch or the protected branches, the URL
// generation for a change of the URL alone.
func (p Project) WithGenerations(before Project) Project {
	p.OriginGeneration, p.OriginURLGeneration = before.OriginGeneration, before.OriginURLGeneration
	urlChanged := !sameOrigin(p.OriginURL, before.OriginURL)
	if urlChanged || !sameOrigin(p.DefaultBranch, before.DefaultBranch) || !slices.Equal(p.ProtectedBranches, before.ProtectedBranches) {
		p.OriginGeneration++
	}
	if urlChanged {
		p.OriginURLGeneration++
	}
	return p
}

func sameOrigin(left, right *string) bool {
	return (left == nil) == (right == nil) && (left == nil || *left == *right)
}

func sameRecipe(left, right Recipe) bool {
	return left.Name == right.Name && slices.Equal(left.Command, right.Command) && sameUnits(left.Units, right.Units) &&
		left.Timeout == right.Timeout && left.Kind == right.Kind
}

func sameUnits(left, right *Units) bool {
	return (left == nil) == (right == nil) && (left == nil || left.Canonical() == right.Canonical())
}

// NewProject is a project to create.
type NewProject struct {
	Name      string
	Image     string
	OriginURL *string
	Recipes   []Recipe
	OriginSettings
}

// WithDefaults answers the project with its recipes' defaults filled in: a units declaration's
// unset timeout (B119).
func (p NewProject) WithDefaults() NewProject {
	p.Recipes = withUnitDefaults(p.Recipes)
	return p
}

// Validate names the fields of the project that break a rule.
func (p NewProject) Validate() error {
	broken := violations{}
	if !projectNamePattern.MatchString(p.Name) || slices.Contains(reservedProjectNames, p.Name) {
		broken.add("name", "a slug: lower-case letters, digits and '-', at most 63, starting with a letter or digit")
	}
	validateSettings(broken, p.Image, p.OriginURL, p.Recipes)
	validateOriginSettings(broken, p.OriginURL, p.OriginSettings, p.Recipes, true)
	return broken.err()
}

// ProjectChange changes the fields it carries; ClearOriginURL removes the origin, Recipes
// replaces every recipe.
type ProjectChange struct {
	Image          *string
	OriginURL      *string
	ClearOriginURL bool     // also clears the default branch, the protected branches and the warm recipes
	Recipes        []Recipe // nil keeps the recipes
	DefaultBranch  *string  // an empty one clears it
	// ProtectedBranches and WarmRecipes replace the lists when not nil; an empty list clears.
	ProtectedBranches []string
	WarmRecipes       []string
}

// Apply answers the project with the change applied, checked; the caller's project stays as it
// is.
func (c ProjectChange) Apply(project Project) (Project, error) {
	changed := project
	if c.Image != nil {
		changed.Image = *c.Image
	}
	if c.OriginURL != nil {
		changed.OriginURL = c.OriginURL
	}
	if c.Recipes != nil {
		changed.Recipes = withUnitDefaults(c.Recipes)
	}
	switch {
	case c.DefaultBranch != nil && *c.DefaultBranch == "":
		changed.DefaultBranch = nil // cleared; an https origin then asks for one again
	case c.DefaultBranch != nil:
		changed.DefaultBranch = c.DefaultBranch
	}
	if c.ProtectedBranches != nil {
		changed.ProtectedBranches = slices.Clone(c.ProtectedBranches)
	}
	if c.WarmRecipes != nil {
		changed.WarmRecipes = slices.Clone(c.WarmRecipes)
	}
	if c.ClearOriginURL {
		changed.OriginURL, changed.OriginSettings = nil, OriginSettings{}
	}
	broken := violations{}
	if c.ClearOriginURL && (c.OriginURL != nil || c.DefaultBranch != nil || c.ProtectedBranches != nil || c.WarmRecipes != nil) {
		broken.add("clearOriginUrl", "not together with originUrl, defaultBranch, protectedBranches or warmRecipes")
	}
	validateSettings(broken, changed.Image, changed.OriginURL, changed.Recipes)
	// A project of an older server keeps its https origin without a default branch until a change
	// touches the origin: it is then not mirrored, and its status says why.
	validateOriginSettings(broken, changed.OriginURL, changed.OriginSettings, changed.Recipes, c.OriginURL != nil || c.DefaultBranch != nil)
	return changed, broken.err()
}

// validateOriginSettings checks B110's settings beside the URL.
func validateOriginSettings(broken violations, originURL *string, settings OriginSettings, recipes []Recipe, requireDefault bool) {
	mirrored := originURL != nil && MirroredOrigin(*originURL)
	switch {
	case requireDefault && mirrored && settings.DefaultBranch == nil:
		broken.add("defaultBranch", "required with an https origin")
	case settings.DefaultBranch != nil && (len(*settings.DefaultBranch) > maximumSettingBranch || !ValidBranchName(*settings.DefaultBranch) ||
		strings.HasPrefix(*settings.DefaultBranch, "refs/")):
		broken.add("defaultBranch", "a branch name git accepts, without refs/heads/, at most 255 bytes")
	case originURL == nil && settings.DefaultBranch != nil:
		broken.add("defaultBranch", "only with an origin")
	}
	if len(settings.ProtectedBranches) > maximumProtected {
		broken.add("protectedBranches", "at most 20")
	}
	for index, pattern := range settings.ProtectedBranches {
		if len(pattern) > maximumSettingBranch || ValidateBranchPattern(pattern) != nil || slices.Index(settings.ProtectedBranches, pattern) != index {
			broken.add("protectedBranches["+strconv.Itoa(index)+"]", "unique, a branch name without refs/heads/ with at most one *, at most 255 bytes")
		}
	}
	validateWarmRecipes(broken, settings, recipes)
}

// validateWarmRecipes: at most 5 of the project's recipes, only while the default branch is
// protected (B110: whoever may push there makes the server run them, B115).
func validateWarmRecipes(broken violations, settings OriginSettings, recipes []Recipe) {
	if len(settings.WarmRecipes) == 0 {
		return
	}
	if len(settings.WarmRecipes) > maximumWarmRecipes {
		broken.add("warmRecipes", "at most 5")
	}
	project := Project{OriginSettings: settings, Recipes: recipes}
	protected := settings.DefaultBranch != nil && slices.ContainsFunc(project.Protected(), func(pattern BranchPattern) bool {
		return pattern.Matches(*settings.DefaultBranch)
	})
	if !protected {
		broken.add("warmRecipes", "only while the default branch matches a protected pattern")
	}
	for index, name := range settings.WarmRecipes {
		if _, found := project.Recipe(name); !found || slices.Index(settings.WarmRecipes, name) != index {
			broken.add("warmRecipes["+strconv.Itoa(index)+"]", "unique, a recipe of the project")
		}
	}
}

func validateSettings(broken violations, image string, originURL *string, recipes []Recipe) {
	// A leading '-' would read as a flag of the runtime's command line.
	if image == "" || len(image) > maximumImageLength || !storableText(image) || strings.ContainsFunc(image, isSpace) || strings.HasPrefix(image, "-") {
		broken.add("image", "an image reference of valid UTF-8 without spaces and not starting with '-', at most 255 bytes")
	}
	if originURL != nil && !validOriginURL(*originURL) {
		broken.add("originUrl", "an https, http, ssh or git URL with a host, without credentials, query or fragment")
	}
	validateRecipes(broken, recipes)
}

func validOriginURL(text string) bool {
	if len(text) > maximumOriginURLLength {
		return false
	}
	if !storableText(text) {
		return false
	}
	parsed, err := url.Parse(text)
	// No user info: a credential in the URL would be stored in clear and readable by every key. No
	// query and no fragment (B110), which the relay refuses too, and a port within 1 to 65535.
	return err == nil && slices.Contains(originSchemes, parsed.Scheme) && parsed.Host != "" && parsed.User == nil &&
		parsed.RawQuery == "" && !parsed.ForceQuery && parsed.Fragment == "" && !strings.Contains(text, "#") && validPort(parsed.Port())
}

// validPort: no port, or one within 1 to 65535.
func validPort(port string) bool {
	if port == "" {
		return true
	}
	number, err := strconv.Atoi(port)
	return err == nil && number >= 1 && number <= 65535
}

func validateRecipes(broken violations, recipes []Recipe) {
	if len(recipes) > maximumRecipes {
		broken.add("recipes", "at most 50")
	}
	seen := make(map[string]bool, len(recipes))
	for index, recipe := range recipes {
		field := "recipes[" + strconv.Itoa(index) + "]"
		if !recipeNamePattern.MatchString(recipe.Name) || seen[recipe.Name] {
			broken.add(field+".name", "unique, lower-case letters, digits and '-', at most 63")
		}
		seen[recipe.Name] = true
		switch {
		case recipe.Units != nil && recipe.Command != nil:
			broken.add(field, "exactly one of command and units")
		case recipe.Units != nil && recipe.Kind == RecipeKindFull:
			broken.add(field+".units", "only for a recipe of kind check: a full recipe's verdict may read the world")
		case recipe.Units != nil:
			validateUnits(broken, field+".units", *recipe.Units, recipe.Timeout)
		case !validCommand(recipe.Command):
			broken.add(field+".command", "1 to 100 arguments of valid UTF-8 without NUL, the first not empty, each at most 4096 bytes; or units instead")
		}
		if recipe.Timeout < time.Second || recipe.Timeout > maximumRecipeTimeout || recipe.Timeout%time.Second != 0 {
			broken.add(field+".timeoutSeconds", "1 to 86400")
		}
		if recipe.Kind != RecipeKindCheck && recipe.Kind != RecipeKindFull {
			broken.add(field+".kind", "check or full")
		}
	}
}

func validCommand(command []string) bool {
	if len(command) == 0 || len(command) > maximumArguments || command[0] == "" {
		return false
	}
	return !slices.ContainsFunc(command, func(argument string) bool {
		return len(argument) > maximumArgumentLength || !storableText(argument)
	})
}

func isSpace(character rune) bool {
	return character == ' ' || character == '\t' || character == '\n' || character == '\r'
}
