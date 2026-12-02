// Package timeutil holds time helpers for the dbos package and the system
// database.
//
// A stored deadline or timeout is whole milliseconds, which other DBOS SDKs
// read, and a wait must never end before the time asked, like time.Sleep. So
// the conversions to milliseconds round up.
//
// It is a leaf package that imports no dbos package, so both the dbos package
// and the system database can use it.
package timeutil
