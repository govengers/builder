package model

// SandboxEnvironment is B90's fixed environment of every sandbox, the container's own: the home,
// the time zone, CI, and each cache's variable at its mount (SandboxCaches). The image's ENV comes
// beneath it, keyed by the image's digest.
func SandboxEnvironment() []string {
	environment := []string{"HOME=/home/builder", "TZ=UTC", "CI=true"}
	for _, cache := range SandboxCaches {
		environment = append(environment, cache.Variable+"=/cache/"+cache.Name)
	}
	return environment
}
