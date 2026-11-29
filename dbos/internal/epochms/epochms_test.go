package epochms

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestCeil(t *testing.T) {
	base := time.UnixMilli(1_700_000_000_000)

	tests := []struct {
		name string
		t    time.Time
		want int64
	}{
		{"a whole millisecond stays", base, 1_700_000_000_000},
		{"one nanosecond past goes to the next millisecond", base.Add(1), 1_700_000_000_001},
		{"half a millisecond past goes to the next millisecond", base.Add(500 * time.Microsecond), 1_700_000_000_001},
		{"the last nanosecond of a millisecond goes to the next millisecond", base.Add(time.Millisecond - 1), 1_700_000_000_001},
		{"the next whole millisecond stays", base.Add(time.Millisecond), 1_700_000_000_001},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Ceil(tt.t)
			assert.Equal(t, tt.want, got)
			assert.False(t, time.UnixMilli(got).Before(tt.t), "the recorded time is never before the time asked")
		})
	}
}
