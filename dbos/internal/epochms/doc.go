// Package epochms rounds a time up to whole milliseconds since the Unix
// epoch.
//
// It is a leaf package that imports no dbos package, so both the dbos package
// and the system database can use it.
package epochms
