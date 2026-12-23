package runner

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// Files that look like a cgroup's in an ordinary directory are not read as one (B148).
func TestOnlyACgroupFileSystemIsReadAsOne(t *testing.T) {
	t.Parallel()
	assert.Empty(t, cgroupOnly(t.TempDir()))
	assert.Empty(t, cgroupOnly("/nowhere"))
	assert.Equal(t, CgroupDirectory, cgroupOnly(CgroupDirectory))
}
