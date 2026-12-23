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
	maximumRunningLimit    = 1000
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
	Parts   []Part   // nil for a recipe that is not split (B135)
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
	// MaximumRunning is the most runs of the project that execute at once (B139), nil for no limit.
	MaximumRunning *int
	// OriginGeneration is raised by every change of the origin, its default branch, its protected
	// branches or its credential; OriginURLGeneration only by a change of the origin's URL, which
	// names the origin the mirror holds (B110, B111).
	OriginGeneration    int64
	OriginURLGeneration int64
	// Secrets are the sealed credential and webhook secrets (B110), never answered.
	Secrets   OriginSecrets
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

// OriginSettings are the settings of B110 beside the origin's URL. DefaultBranch is required
// with a mirrored origin; ProtectedBranches empty protects the default branch alone; WarmRecipes
// are allowed only while the default branch is protected.
type OriginSettings struct {
	DefaultBranch     *string
	ProtectedBranches []string
	WarmRecipes       []string
}

// OriginSecrets are a project's origin secrets, sealed with govengers/auth's seal (EVT-006): the
// credential of a private origin, bound to its scheme, host and port (CredentialOrigin), and the
// webhook secret with the former one, valid until FormerWebhookSecretUntil (B110).
type OriginSecrets struct {
	Credential               *string
	CredentialSetAt          *time.Time
	CredentialClearedAt      *time.Time
	CredentialClearedReason  *string
	WebhookSecret            *string
	WebhookSecretRotatedAt   *time.Time
	FormerWebhookSecret      *string
	FormerWebhookSecretUntil *time.Time
}

// SealedSecret is one sealed origin secret of a project, which the start opens to prove that
// SEAL_KEYS holds the key it names (B116).
type SealedSecret struct {
	KeyID     string
	Project   uuid.UUID
	OriginURL *string
	Webhook   bool // a webhook secret; the credential otherwise
	Former    bool // a former webhook secret, which the server can do without (B110)
	Value     string
}

// The reasons a credential was cleared (B110).
const (
	CredentialClearedByAdmin      = "cleared by an admin"       //nolint:gosec // G101: a reason, no credential
	CredentialClearedOriginChange = "the origin's host changed" //nolint:gosec // G101: a reason, no credential
)

// CredentialOrigin is what a credential is bound to: the origin's scheme, host and port, the
// default port written out, so that any change of them clears it (B110). It answers "" for no
// origin or one that does not parse.
func CredentialOrigin(originURL *string) string {
	if originURL == nil {
		return ""
	}
	parsed, err := url.Parse(*originURL)
	if err != nil || parsed.Host == "" {
		return ""
	}
	port := parsed.Port()
	if port == "" {
		port = map[string]string{"https": "443", "http": "80", "ssh": "22", "git": "9418"}[parsed.Scheme]
	}
	return parsed.Scheme + "://" + strings.ToLower(parsed.Hostname()) + ":" + port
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

// WithoutCredential answers the secrets with the credential cleared for reason; a cleared
// credential stays as it was.
func (s OriginSecrets) WithoutCredential(reason string, clearedAt time.Time) OriginSecrets {
	if s.Credential == nil {
		return s
	}
	s.Credential, s.CredentialSetAt, s.CredentialClearedAt, s.CredentialClearedReason = nil, nil, &clearedAt, &reason
	return s
}

func (s OriginSecrets) withoutCredential(reason string) OriginSecrets {
	return s.WithoutCredential(reason, time.Now())
}

// WithoutWebhookSecrets drops the webhook secret and the former one: the origin they were made for
// is gone, or another host now (B110).
func (s OriginSecrets) WithoutWebhookSecrets() OriginSecrets {
	s.WebhookSecret, s.WebhookSecretRotatedAt, s.FormerWebhookSecret, s.FormerWebhookSecretUntil = nil, nil, nil, nil
	return s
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
	if !samePointed(p.MaximumRunning, before.MaximumRunning) {
		changes = append(changes, FieldChange{Field: "maximumRunning", Before: before.MaximumRunning, After: p.MaximumRunning})
	}
	// The audit names a secret's change by its state, never its value (EVT-006).
	if !sameOrigin(p.Secrets.Credential, before.Secrets.Credential) {
		changes = append(changes, FieldChange{Field: "originCredential", Before: credentialState(before.Secrets), After: credentialState(p.Secrets)})
	}
	if !sameOrigin(p.Secrets.WebhookSecret, before.Secrets.WebhookSecret) {
		changes = append(changes, FieldChange{Field: "originWebhookSecret", Before: before.Secrets.WebhookSecretRotatedAt, After: p.Secrets.WebhookSecretRotatedAt})
	}
	return changes
}

// credentialState is the audited state of a credential: whether it is set, or why it was cleared.
func credentialState(secrets OriginSecrets) map[string]any {
	state := map[string]any{"set": secrets.Credential != nil}
	if secrets.CredentialClearedReason != nil {
		state["reason"] = *secrets.CredentialClearedReason
	}
	return state
}

// WithGenerations answers p with the generations a change from before raises (B110): the origin
// generation for a change of the URL, the default branch or the protected branches, the URL
// generation for a change of the URL alone.
func (p Project) WithGenerations(before Project) Project {
	p.OriginGeneration, p.OriginURLGeneration = before.OriginGeneration, before.OriginURLGeneration
	urlChanged := !sameOrigin(p.OriginURL, before.OriginURL)
	if urlChanged || !sameOrigin(p.DefaultBranch, before.DefaultBranch) || !slices.Equal(p.ProtectedBranches, before.ProtectedBranches) ||
		!sameOrigin(p.Secrets.Credential, before.Secrets.Credential) {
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

func samePointed(left, right *int) bool {
	return (left == nil) == (right == nil) && (left == nil || *left == *right)
}

func sameRecipe(left, right Recipe) bool {
	return left.Name == right.Name && slices.Equal(left.Command, right.Command) && sameUnits(left.Units, right.Units) &&
		(left.Parts == nil) == (right.Parts == nil) && CanonicalParts(left.Parts) == CanonicalParts(right.Parts) &&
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
	p.Recipes = withRecipeDefaults(p.Recipes)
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
	// Credential sets the origin's credential, which the service seals; ClearCredential removes it.
	Credential      *OriginCredential
	ClearCredential bool
	// MaximumRunning sets the most runs executing at once, ClearMaximumRunning removes the limit
	// (B139).
	MaximumRunning      *int
	ClearMaximumRunning bool
	// ClearWebhookSecret removes the webhook secret and the former one, so an installation can
	// leave SEAL_KEYS once no project holds a sealed value (B110).
	ClearWebhookSecret bool
}

func credentialPart(value string) bool {
	return value != "" && len(value) <= 1024 && storableText(value) && !strings.ContainsAny(value, "\r\n")
}

// OriginCredential is a private origin's credential as an admin writes it: sent to the origin as
// HTTP basic authentication by the relay alone (B110, B111).
type OriginCredential struct {
	User  string
	Token string
}

// Validate checks a credential: each part 1 to 1024 bytes of valid UTF-8 without a line break,
// the user without ':' (HTTP basic authentication).
func (c OriginCredential) Validate() error {
	broken := violations{}
	if !credentialPart(c.User) || strings.Contains(c.User, ":") {
		broken.add("originCredential.user", "1 to 1024 bytes of valid UTF-8 without ':' or a line break")
	}
	if !credentialPart(c.Token) {
		broken.add("originCredential.token", "1 to 1024 bytes of valid UTF-8 without a line break")
	}
	return broken.err()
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
		changed.Recipes = withRecipeDefaults(c.Recipes)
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
	if c.MaximumRunning != nil {
		changed.MaximumRunning = c.MaximumRunning
	}
	if c.ClearMaximumRunning {
		changed.MaximumRunning = nil
	}
	if c.ClearOriginURL {
		changed.OriginURL, changed.OriginSettings = nil, OriginSettings{}
	}
	if c.ClearOriginURL || c.ClearWebhookSecret {
		changed.Secrets = changed.Secrets.WithoutWebhookSecrets() // a later origin gets a secret of its own
	}
	if c.ClearCredential || c.ClearOriginURL {
		changed.Secrets = changed.Secrets.withoutCredential(CredentialClearedByAdmin)
	}
	if c.Credential != nil && c.ClearCredential {
		return changed, &ValidationError{Fields: map[string]string{"clearOriginCredential": "not together with originCredential"}}
	}
	broken := violations{}
	if c.ClearOriginURL && (c.OriginURL != nil || c.DefaultBranch != nil || c.ProtectedBranches != nil || c.WarmRecipes != nil) {
		broken.add("clearOriginUrl", "not together with originUrl, defaultBranch, protectedBranches or warmRecipes")
	}
	validateMaximumRunning(broken, c.MaximumRunning, c.ClearMaximumRunning)
	validateSettings(broken, changed.Image, changed.OriginURL, changed.Recipes)
	// A project of an older server keeps its https origin without a default branch until a change
	// touches the origin: it is then not mirrored, and its status says why.
	validateOriginSettings(broken, changed.OriginURL, changed.OriginSettings, changed.Recipes, c.OriginURL != nil || c.DefaultBranch != nil)
	return changed, broken.err()
}

func validateMaximumRunning(broken violations, maximum *int, clearing bool) {
	switch {
	case maximum != nil && clearing:
		broken.add("clearMaximumRunning", "not together with maximumRunning")
	case maximum != nil && (*maximum < 1 || *maximum > maximumRunningLimit):
		broken.add("maximumRunning", "1 to 1000")
	}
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
	if !validImage(image) {
		broken.add("image", imageRule)
	}
	if originURL != nil && !validOriginURL(*originURL) {
		broken.add("originUrl", "an https, http, ssh or git URL with a host, without credentials, query or fragment")
	}
	validateRecipes(broken, recipes)
	if differentImages(image, recipes) > MaximumImages {
		broken.add("recipes", "at most 8 different images, the project's own and its parts'")
	}
}

// differentImages counts the images a project names, its own among them.
func differentImages(image string, recipes []Recipe) int {
	named := map[string]bool{image: true}
	for _, recipe := range recipes {
		for _, part := range recipe.Parts {
			if part.Image != "" {
				named[part.Image] = true
			}
		}
	}
	return len(named)
}

// MaximumImages bounds the different images of one project (B135): each is a target of the agents'
// pool, whose report is one frame.
const MaximumImages = 8

// imageRule is what validImage asks of a project's image and of a part's (B135).
const imageRule = "an image reference of valid UTF-8 without spaces and not starting with '-', at most 255 bytes"

func validImage(image string) bool {
	// A leading '-' would read as a flag of the runtime's command line.
	return image != "" && len(image) <= maximumImageLength && storableText(image) && !strings.ContainsFunc(image, isSpace) && !strings.HasPrefix(image, "-")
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
		case recipe.Parts != nil && (recipe.Command != nil || recipe.Units != nil), recipe.Units != nil && recipe.Command != nil:
			broken.add(field, "exactly one of command, units and parts")
		case recipe.Parts != nil:
			validateParts(broken, field+".parts", recipe.Parts)
		case recipe.Units != nil && recipe.Kind == RecipeKindFull:
			broken.add(field+".units", "only for a recipe of kind check: a full recipe's verdict may read the world")
		case recipe.Units != nil:
			validateUnits(broken, field+".units", *recipe.Units, recipe.Timeout)
		case !validCommand(recipe.Command):
			broken.add(field+".command", "1 to 100 arguments of valid UTF-8 without NUL, the first not empty, each at most 4096 bytes; or units or parts instead")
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

// ProjectImage is an image reference a project runs, its own or a part's (B135): a target of the
// agents' pool (B91).
type ProjectImage struct {
	Project uuid.UUID
	Name    string
	Image   string
}
