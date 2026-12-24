package main

import (
	"os"
	"strings"
	"testing"

	"github.com/govengers/config/v2"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/krusty"
	"sigs.k8s.io/kustomize/kyaml/filesys"
	"sigs.k8s.io/yaml"
)

// renderedEnvironment is the server's container environment as Kustomize renders the example overlay: the
// base, the overlay and every patch of it.
func renderedEnvironment(t *testing.T) []corev1.EnvVar {
	t.Helper()
	rendered, err := krusty.MakeKustomizer(krusty.MakeDefaultOptions()).Run(filesys.MakeFsOnDisk(), "../../deploy/kubernetes/overlays/example-server")
	require.NoError(t, err)
	var environments [][]corev1.EnvVar
	for _, resource := range rendered.Resources() {
		if resource.GetKind() != "StatefulSet" {
			continue
		}
		content, err := resource.AsYAML()
		require.NoError(t, err)
		var set appsv1.StatefulSet
		require.NoError(t, yaml.Unmarshal(content, &set))
		require.Len(t, set.Spec.Template.Spec.Containers, 1)
		environments = append(environments, set.Spec.Template.Spec.Containers[0].Env)
	}
	require.Len(t, environments, 1)
	return environments[0]
}

// The server starts with what the example overlay gives it, whether the optional secrets are there or not.
// Not parallel: it takes the environment over, so that no setting of the shell counts.
func TestTheExampleOverlaysConfigurationLoads(t *testing.T) {
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		t.Setenv(name, "") // restores it after the test
		require.NoError(t, os.Unsetenv(name))
	}
	environment := renderedEnvironment(t)
	for name, secrets := range map[string]bool{"with every secret": true, "with the database's alone": false} {
		t.Run(name, func(t *testing.T) {
			for _, variable := range environment {
				if value, given := givenValue(variable.Name, variable, secrets); given {
					t.Setenv(variable.Name, value)
				}
			}

			values, err := loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})

			require.NoError(t, err)
			require.Zero(t, values.readinessDelay(), "0 is no delay, not the default's 5 s")
		})
	}
}

// givenValue is what the variable holds in a pod: a placeholder for what a secret or the pod's own fields
// give, nothing for an optional secret that is not there.
func givenValue(name string, variable corev1.EnvVar, secrets bool) (string, bool) {
	source := variable.ValueFrom
	switch {
	case source == nil:
		return variable.Value, true
	case source.FieldRef != nil:
		return map[string]string{"status.podIP": "192.0.2.1", "metadata.namespace": "builder"}[source.FieldRef.FieldPath], true
	case source.SecretKeyRef.Optional != nil && *source.SecretKeyRef.Optional && !secrets:
		return "", false
	case name == "DATABASE_URL":
		return "postgres://builder@db.example.com/builder", true
	case name == "SEAL_KEYS": // their format is the sealing's own; standbys sign their requests under them (B166)
		return testKeys, true
	default:
		return "a-secret-value-of-thirty-two-bytes-and-more", true
	}
}
