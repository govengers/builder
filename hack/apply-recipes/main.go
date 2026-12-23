// Command apply-recipes sets a project's recipes from hack/recipes.json, through the builder CLI
// (`BUILDER_URL` and an admin's `BUILDER_API_KEY`).
//
// The file names images without a registry; an agent in a cluster can only pull a name with one
// (design B145). The registry is given from outside, since it is no part of this repository:
//
//	go run ./hack/apply-recipes --registry registry.example.com/builder <project>
//
// --image <name in the file>=<whole name>, repeatable, names one image as the registry holds it and
// wins over --registry.
//
// A recipe the project has and the file has not is kept. Nothing is written when an image the
// project names by registry would lose its registry, or become another name without --change-images.
//
// The API takes no version and no condition: the recipes are replaced whole, so what another caller
// writes between the read and the write of this command is lost.
package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strings"
)

// recipe is one recipe as JSON, kept as it was read: a field this command does not know survives.
type recipe = map[string]any

type project struct {
	Image   string   `json:"image"`
	Recipes []recipe `json:"recipes"`
}

type options struct {
	project, file, registry string
	// images are whole names by the name in the file
	images       map[string]string
	changeImages bool
}

// builder runs the builder CLI with the input and answers its output.
type builder func(input []byte, arguments ...string) ([]byte, error)

func main() {
	chosen := options{images: map[string]string{}}
	flag.Func("image", "<name in the file>=<whole name>, repeatable; wins over --registry", func(value string) error {
		name, whole, found := strings.Cut(value, "=")
		if !found || name == "" || whole == "" {
			return errors.New("want <name in the file>=<whole name>")
		}
		chosen.images[name] = whole
		return nil
	})
	flag.StringVar(&chosen.registry, "registry", os.Getenv("BUILDER_IMAGE_REGISTRY"),
		"the registry, with its path, put before every image of the file that names none (BUILDER_IMAGE_REGISTRY)")
	flag.StringVar(&chosen.file, "file", "hack/recipes.json", "the recipes")
	flag.BoolVar(&chosen.changeImages, "change-images", false, "write even when an image named by registry becomes another one")
	flag.Parse()
	if flag.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: apply-recipes [--registry <registry/path>] [--image <name>=<whole name>] [--change-images] <project>")
		os.Exit(2)
	}
	chosen.project = flag.Arg(0)
	if err := apply(chosen, runBuilder, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "apply-recipes:", err)
		os.Exit(1)
	}
}

func runBuilder(input []byte, arguments ...string) ([]byte, error) {
	command := exec.CommandContext(context.Background(), "builder", arguments...) //nolint:gosec // G204: the arguments are this command's own and the project's name
	command.Stdin, command.Stderr = bytes.NewReader(input), os.Stderr
	return command.Output()
}

func apply(chosen options, run builder, out io.Writer) error {
	if err := checkRegistries(chosen); err != nil {
		return err
	}
	content, err := os.ReadFile(chosen.file)
	if err != nil {
		return err
	}
	var declared project
	if err := json.Unmarshal(content, &declared); err != nil {
		return fmt.Errorf("%s: %w", chosen.file, err)
	}
	read, err := run(nil, "--json", "api", "projects", "item", "--name", chosen.project)
	if err != nil {
		return fmt.Errorf("read project %s: %w", chosen.project, err)
	}
	var live project
	if err := json.Unmarshal(read, &live); err != nil {
		return fmt.Errorf("read project %s: %w", chosen.project, err)
	}
	recipes, notes, err := plan(live, declared.Recipes, chosen)
	if err != nil {
		return err
	}
	body, err := json.Marshal(map[string]any{"recipes": recipes})
	if err != nil {
		return err
	}
	if _, err := run(body, "--json", "api", "update-project", "--name", chosen.project); err != nil {
		return fmt.Errorf("write project %s: %w", chosen.project, err)
	}
	for _, note := range notes {
		fmt.Fprintln(out, note)
	}
	fmt.Fprintf(out, "set %d recipes of project %s\n", len(recipes), chosen.project)
	return nil
}

// plan answers the recipes to write, and what to say of them: the declared ones, their images under
// the registry, and after them every live one the file has not.
func plan(live project, declared []recipe, chosen options) (recipes []recipe, notes []string, err error) {
	before := images(live.Recipes)
	named := hasRegistry(live.Image)
	for _, image := range before {
		named = named || hasRegistry(image)
	}
	var short, changed []string
	unused := maps.Clone(chosen.images)
	for _, holder := range holders(declared) {
		image, _ := holder.fields["image"].(string)
		if image == "" {
			continue
		}
		if whole, given := chosen.images[image]; given {
			delete(unused, image)
			image = whole
		} else if !hasRegistry(image) && chosen.registry != "" {
			image = strings.TrimSuffix(chosen.registry, "/") + "/" + image
		}
		holder.fields["image"] = image
		if !hasRegistry(image) {
			short = append(short, image)
		}
		if old := before[holder.name]; hasRegistry(old) && old != image {
			changed = append(changed, fmt.Sprintf("%s: %s -> %s", holder.name, old, image))
		}
	}
	recipes, keptNotes := withKept(live.Recipes, declared)
	changed = append(changed, dropped(before, images(recipes))...)
	slices.Sort(changed)
	switch {
	case len(unused) > 0:
		return nil, nil, fmt.Errorf("nothing written: --image names %s, which the file does not",
			strings.Join(slices.Sorted(maps.Keys(unused)), ", "))
	case named && len(short) > 0:
		return nil, nil, fmt.Errorf("nothing written: project %s names images by registry, and the file names %s without one: "+
			"give --registry <registry/path> (or set BUILDER_IMAGE_REGISTRY), or --image <name>=<whole name>", chosen.project, strings.Join(short, ", "))
	case len(changed) > 0 && !chosen.changeImages:
		return nil, nil, errors.New("nothing written: these images would change, check that the registry holds the new ones " +
			"and give --change-images:\n  " + strings.Join(changed, "\n  "))
	}
	return recipes, append(changed, keptNotes...), nil
}

// withKept answers the declared recipes and after them every live one the file has not, with a note
// of each.
func withKept(live, declared []recipe) (recipes []recipe, notes []string) {
	recipes = slices.Clone(declared)
	for _, kept := range live {
		if !slices.ContainsFunc(declared, func(one recipe) bool { return one["name"] == kept["name"] }) {
			recipes = append(recipes, kept)
			notes = append(notes, fmt.Sprintf("kept recipe %v, which the file has not", kept["name"]))
		}
	}
	return recipes, notes
}

// dropped are the images of a registry whose holder names none any more: a part without one,
// removed or renamed.
func dropped(before, after map[string]string) (gone []string) {
	for name, old := range before {
		if hasRegistry(old) && after[name] == "" {
			gone = append(gone, fmt.Sprintf("%s: %s -> (none)", name, old))
		}
	}
	return gone
}

// checkRegistries refuses a registry or a whole name the engines would not read as one of a registry:
// a URL, or a first component with neither a dot nor a port that is not localhost.
func checkRegistries(chosen options) error {
	if registry := strings.TrimSuffix(chosen.registry, "/"); chosen.registry != "" &&
		(strings.Contains(registry, "://") || !hasRegistry(registry+"/image")) {
		return fmt.Errorf("nothing written: --registry %s names no registry: want <host.domain or host:port>[/path]", chosen.registry)
	}
	for _, name := range slices.Sorted(maps.Keys(chosen.images)) {
		if whole := chosen.images[name]; strings.Contains(whole, "://") || !hasRegistry(whole) {
			return fmt.Errorf("nothing written: --image %s=%s names no registry", name, whole)
		}
	}
	return nil
}

// holder is a recipe or a part of one: what may name an image.
type holder struct {
	name   string
	fields map[string]any
}

func holders(recipes []recipe) []holder {
	var all []holder
	for _, one := range recipes {
		name := fmt.Sprintf("recipe %v", one["name"])
		all = append(all, holder{name, one})
		parts, _ := one["parts"].([]any)
		for _, entry := range parts {
			if part, ok := entry.(map[string]any); ok {
				all = append(all, holder{fmt.Sprintf("%s part %v", name, part["name"]), part})
			}
		}
	}
	return all
}

// images are the images the recipes and their parts name, by holder.
func images(recipes []recipe) map[string]string {
	named := map[string]string{}
	for _, holder := range holders(recipes) {
		image, _ := holder.fields["image"].(string)
		named[holder.name] = cmp.Or(image, named[holder.name])
	}
	return named
}

// hasRegistry says whether the reference names its registry, as the engines read it: a first
// component with a dot or a port, or localhost.
func hasRegistry(image string) bool {
	first, _, more := strings.Cut(image, "/")
	return more && (strings.ContainsAny(first, ".:") || first == "localhost")
}
