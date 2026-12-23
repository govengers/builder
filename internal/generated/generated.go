// Package generated names the artifacts the generator writes from the registry (design B40):
// the OpenAPI document, the Go client in pkg/apiclient, the CLI's commands in pkg/command and the
// TypeScript client of the UI in ui/src/api.
// cmd/generate writes them; the tests fail while a committed one is not current.
package generated

import (
	"path/filepath"

	"github.com/govengers/livewire/generate"

	"github.com/govengers/builder/pkg/api"
)

// modulePath is the import path of the module.
const modulePath = "github.com/govengers/builder"

// Options are the generator's options with every path below root, the module's directory.
func Options(root string) *generate.Options {
	return &generate.Options{
		TypeScriptDirectory: filepath.Join(root, "ui", "src", "api"),
		OpenAPIFile:         filepath.Join(root, "openapi.yaml"),
		OpenAPI: generate.OpenAPIOptions{
			Title:       "builder",
			Version:     "1.0.0",
			Description: "The builder API: projects, their recipes and the runs that judge a tree.",
			SecuritySchemes: []generate.SecurityScheme{
				{Name: "apiKey", Type: "http", Scheme: "bearer", Description: "An API key; the first admin key comes from BOOTSTRAP_ADMIN_KEY, the others from POST /api/v1/keys."},
			},
		},
		GoClient:    generate.GoClientOptions{Directory: filepath.Join(root, "pkg", "apiclient"), ImportPath: modulePath + "/pkg/apiclient", Package: "apiclient"},
		CommandLine: generate.CommandLineOptions{Directory: filepath.Join(root, "pkg", "command"), Package: "command", Name: "builder", EnvironmentPrefix: "BUILDER"},
		Enums: []generate.Enum{
			generate.EnumOf(api.Roles()...), generate.EnumOf(api.RecipeKinds()...), generate.EnumOf(api.UnitKinds()...), generate.EnumOf(api.UnitFlags()...),
			generate.EnumOf(api.RunStates()...), generate.EnumOf(api.Verdicts()...), generate.EnumOf(api.WaitingFors()...), generate.EnumOf(api.Stages()...),
		},
	}
}
