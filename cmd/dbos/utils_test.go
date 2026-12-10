package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaskPassword(t *testing.T) {
	for in, want := range map[string]string{
		"postgres://u@host/db?password=s3cret&sslmode=disable": "postgres://u@host/db?password=***&sslmode=disable",
		"user=u password='a b' host=h":                         "user=u password=*** host=h",
		"user=u password=a\\\nb host=h":                        "user=u password=*** host=h",
	} {
		got, err := maskPassword(in)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
}
