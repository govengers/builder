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
)

var (
	// projectNamePattern is the slug of a project (B60): its git URL and its API name.
	projectNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	recipeNamePattern  = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	// reservedProjectNames are the words livewire serves beside a resource's item route.
	reservedProjectNames = []string{"distinct", "export", "presence", "history"}
	originSchemes        = []string{"https", "http", "ssh", "git"}
)

// Recipe is a command the server runs to judge a tree (B13): an argument list, never a shell
// line, with a timeout.
type Recipe struct {
	Name    string
	Command []string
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
	CreatedBy uuid.UUID
	UpdatedBy uuid.UUID
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Recipe answers the project's recipe of that name.
func (p Project) Recipe(name string) (Recipe, bool) {
	index := slices.IndexFunc(p.Recipes, func(recipe Recipe) bool { return recipe.Name == name })
	if index < 0 {
		return Recipe{}, false
	}
	return p.Recipes[index], true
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
	return changes
}

func sameOrigin(left, right *string) bool {
	return (left == nil) == (right == nil) && (left == nil || *left == *right)
}

func sameRecipe(left, right Recipe) bool {
	return left.Name == right.Name && slices.Equal(left.Command, right.Command) && left.Timeout == right.Timeout && left.Kind == right.Kind
}

// NewProject is a project to create.
type NewProject struct {
	Name      string
	Image     string
	OriginURL *string
	Recipes   []Recipe
}

// Validate names the fields of the project that break a rule.
func (p NewProject) Validate() error {
	broken := violations{}
	if !projectNamePattern.MatchString(p.Name) || slices.Contains(reservedProjectNames, p.Name) {
		broken.add("name", "a slug: lower-case letters, digits and '-', at most 63, starting with a letter or digit")
	}
	validateSettings(broken, p.Image, p.OriginURL, p.Recipes)
	return broken.err()
}

// ProjectChange changes the fields it carries; ClearOriginURL removes the origin, Recipes
// replaces every recipe.
type ProjectChange struct {
	Image          *string
	OriginURL      *string
	ClearOriginURL bool
	Recipes        []Recipe // nil keeps the recipes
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
	if c.ClearOriginURL {
		changed.OriginURL = nil
	}
	if c.Recipes != nil {
		changed.Recipes = slices.Clone(c.Recipes)
	}
	broken := violations{}
	if c.OriginURL != nil && c.ClearOriginURL {
		broken.add("clearOriginUrl", "not together with originUrl")
	}
	validateSettings(broken, changed.Image, changed.OriginURL, changed.Recipes)
	return changed, broken.err()
}

func validateSettings(broken violations, image string, originURL *string, recipes []Recipe) {
	// A leading '-' would read as a flag of the runtime's command line.
	if image == "" || len(image) > maximumImageLength || !storableText(image) || strings.ContainsFunc(image, isSpace) || strings.HasPrefix(image, "-") {
		broken.add("image", "an image reference of valid UTF-8 without spaces and not starting with '-', at most 255 bytes")
	}
	if originURL != nil && !validOriginURL(*originURL) {
		broken.add("originUrl", "an https, http, ssh or git URL with a host and without credentials")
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
	// No user info: a credential in the URL would be stored in clear and readable by every key.
	return err == nil && slices.Contains(originSchemes, parsed.Scheme) && parsed.Host != "" && parsed.User == nil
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
		if !validCommand(recipe.Command) {
			broken.add(field+".command", "1 to 100 arguments of valid UTF-8 without NUL, the first not empty, each at most 4096 bytes")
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
