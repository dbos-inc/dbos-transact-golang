package timeutil

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRoundUpUnixMilli(t *testing.T) {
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
			got := RoundUpUnixMilli(tt.t)
			assert.Equal(t, tt.want, got)
			assert.False(t, time.UnixMilli(got).Before(tt.t), "the recorded time is never before the time asked")
		})
	}
}

func TestRoundUpMilliseconds(t *testing.T) {
	tests := []struct {
		name string
		d    time.Duration
		want int64
	}{
		{"zero stays zero", 0, 0},
		{"a whole millisecond stays", time.Millisecond, 1},
		{"one nanosecond goes to one millisecond", 1, 1},
		{"half a millisecond goes to one millisecond", 500 * time.Microsecond, 1},
		{"one and a half milliseconds go to two", 1500 * time.Microsecond, 2},
		{"the last nanosecond of a millisecond goes to the next millisecond", 2*time.Millisecond - 1, 2},
		{"a whole second stays", time.Second, 1000},
		{"the longest duration does not overflow", time.Duration(math.MaxInt64), math.MaxInt64/int64(time.Millisecond) + 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := RoundUpMilliseconds(tt.d)
			assert.Equal(t, tt.want, got)
			if tt.d < time.Hour { // a longer duration overflows the check below
				assert.GreaterOrEqual(t, time.Duration(got)*time.Millisecond, tt.d, "the stored timeout is never shorter than the timeout asked")
			}
		})
	}
}
