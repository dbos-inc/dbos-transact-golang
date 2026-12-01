package timeutil

import "time"

// RoundUpUnixMilli returns t.UnixMilli(), rounded up instead of cut down.
func RoundUpUnixMilli(t time.Time) int64 {
	return t.Add(time.Millisecond - 1).UnixMilli()
}

// RoundUpMilliseconds returns d.Milliseconds(), rounded up instead of cut down.
func RoundUpMilliseconds(d time.Duration) int64 {
	ms := d / time.Millisecond
	if d%time.Millisecond > 0 {
		ms++
	}
	return int64(ms)
}
