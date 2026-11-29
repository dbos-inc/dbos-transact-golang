package epochms

import "time"

// Ceil returns t as whole milliseconds since the Unix epoch, rounded up.
// A stored deadline is whole milliseconds, which other DBOS SDKs read, and a
// wait must never end before the time asked, like time.Sleep.
func Ceil(t time.Time) int64 {
	return t.Add(time.Millisecond - 1).UnixMilli()
}
