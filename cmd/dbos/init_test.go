package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInitModuleName(t *testing.T) {
	outside := filepath.Join(t.TempDir(), "abs-app")

	tests := []struct {
		dir  string
		want string
	}{
		{"my-app", "my-app"},
		{"./my-app", "my-app"},
		{"my-app/", "my-app"},
		{"github.com/me/my-app", "github.com/me/my-app"},
		{"../sibling-app", "sibling-app"},
		{outside, "abs-app"},
	}

	for _, tt := range tests {
		t.Run(tt.dir, func(t *testing.T) {
			work := filepath.Join(t.TempDir(), "work")
			require.NoError(t, os.Mkdir(work, 0755))
			t.Chdir(work)
			t.Cleanup(func() { _ = os.RemoveAll(outside) })

			require.NoError(t, runInit(initCmd, []string{tt.dir}))

			goMod, err := os.ReadFile(filepath.Join(tt.dir, "go.mod"))
			require.NoError(t, err)
			assert.Contains(t, string(goMod), "module "+tt.want+"\n")

			config, err := os.ReadFile(filepath.Join(tt.dir, "dbos-config.yaml"))
			require.NoError(t, err)
			assert.Contains(t, string(config), "name: "+tt.want+"\n")
		})
	}
}
