package sysdb

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQuoteSQLLiteral(t *testing.T) {
	for _, tc := range []struct {
		name, in, want string
	}{
		{"Empty", "", `''`},
		{"Simple", "dbos", `'dbos'`},
		{"FunnyChars", "F8nny_sCHem@-n@m3", `'F8nny_sCHem@-n@m3'`},
		{"SingleQuote", "bad'schema", `'bad''schema'`},
		{"MultipleSingleQuotes", "a'b''c", `'a''b''''c'`},
		{"Backslash", `bad\schema`, `E'bad\\schema'`},
		{"TrailingBackslash", `bad\`, `E'bad\\'`},
		{"BackslashAndSingleQuote", `bad\'schema`, `E'bad\\''schema'`},
		{"LiteralBackslashN", `bad\nschema`, `E'bad\\nschema'`},
		{"ActualNewline", "bad\nschema", "'bad\nschema'"},
		{"FormatVerbs", "%s%%", `'%s%%'`},
		{"NulStripped", "a\x00'b", `'a''b'`},
		{"DollarQuotes", "a$$b", `'a$$b'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, quoteSQLLiteral(tc.in))
		})
	}
}

func TestDollarQuoteDelimiter(t *testing.T) {
	assert.Equal(t, "$$", dollarQuoteDelimiter("AS $$ BEGIN END; $$", `"dbos"`))
	assert.Equal(t, "$$", dollarQuoteDelimiter("AS $$ BEGIN END; $$", `"F8nny_sCHem@-n@m3"`))
	assert.Equal(t, "$$", dollarQuoteDelimiter("AS $$ BEGIN END; $$", `"a$b"`))
	assert.Equal(t, "$dbos$", dollarQuoteDelimiter("AS $$ BEGIN END; $$", `"a$$b"`))
	assert.Equal(t, "$dbos_1$", dollarQuoteDelimiter("AS $$ BEGIN END; $$", `"a$$$dbos$b"`))
	assert.Equal(t, "$dbos_1$", dollarQuoteDelimiter("AS $$ BEGIN END; $$", `"a$$$DBOS$b"`))
	assert.Equal(t, "$dbos_2$", dollarQuoteDelimiter("AS $$ BEGIN END; $$", `"a$$$dbos$$dbos_1$b"`))
	assert.Equal(t, "$dbos_1$", dollarQuoteDelimiter("AS $$ -- $dbos$ END; $$", `"a$$b"`))
}

// lexSQL lexes PostgreSQL SQL statements while tracking single-quoted literals,
// E'...' escape strings, double-quoted identifiers, dollar-quoted strings
// ($tag$...$tag$), line comments (--), and nested block comments (/* ... */).
// It fails the test if any quote, comment, or dollar-quote block is left
// unclosed, and returns the count of non-empty top-level statements plus the
// raw body of each top-level dollar-quoted block.
func lexSQL(t *testing.T, sql string) (int, []string) {
	t.Helper()
	n := len(sql)
	i := 0
	stmts := 0
	hasToken := false
	var dollarBodies []string

	for i < n {
		c := sql[i]
		// Whitespace
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			i++
			continue
		}
		// Line comment
		if c == '-' && i+1 < n && sql[i+1] == '-' {
			i += 2
			for i < n && sql[i] != '\n' {
				i++
			}
			continue
		}
		// Nested block comment
		if c == '/' && i+1 < n && sql[i+1] == '*' {
			depth := 1
			i += 2
			for i < n && depth > 0 {
				if sql[i] == '/' && i+1 < n && sql[i+1] == '*' {
					depth++
					i += 2
				} else if sql[i] == '*' && i+1 < n && sql[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			require.Zero(t, depth, "unterminated block comment")
			continue
		}
		// Statement terminator
		if c == ';' {
			if hasToken {
				stmts++
				hasToken = false
			}
			i++
			continue
		}
		hasToken = true

		// PostgreSQL E'...' escape string
		if (c == 'E' || c == 'e') && i+1 < n && sql[i+1] == '\'' {
			i += 2
			closed := false
			for i < n {
				if sql[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if sql[i] == '\'' {
					if i+1 < n && sql[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			require.True(t, closed, "unterminated E'...' string literal")
			continue
		}
		// Standard '...' string literal
		if c == '\'' {
			i++
			closed := false
			for i < n {
				if sql[i] == '\'' {
					if i+1 < n && sql[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			require.True(t, closed, "unterminated '...' string literal")
			continue
		}
		// Double-quoted identifier
		if c == '"' {
			i++
			closed := false
			for i < n {
				if sql[i] == '"' {
					if i+1 < n && sql[i+1] == '"' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			require.True(t, closed, "unterminated double-quoted identifier")
			continue
		}
		// Dollar-quoted string ($tag$...$tag$)
		if c == '$' {
			if tag, ok := parseDollarQuoteTag(sql[i:]); ok {
				i += len(tag)
				endIdx := strings.Index(sql[i:], tag)
				require.GreaterOrEqual(t, endIdx, 0, "unterminated dollar-quoted block %s", tag)
				dollarBodies = append(dollarBodies, sql[i:i+endIdx])
				i += endIdx + len(tag)
				continue
			}
		}
		i++
	}
	if hasToken {
		stmts++
	}
	return stmts, dollarBodies
}

func parseDollarQuoteTag(s string) (string, bool) {
	if len(s) < 2 || s[0] != '$' {
		return "", false
	}
	if s[1] == '$' {
		return "$$", true
	}
	if !(('a' <= s[1] && s[1] <= 'z') || ('A' <= s[1] && s[1] <= 'Z') || s[1] == '_') {
		return "", false
	}
	for i := 2; i < len(s); i++ {
		c := s[i]
		if c == '$' {
			return s[:i+1], true
		}
		if !(('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9') || c == '_') {
			return "", false
		}
	}
	return "", false
}

func TestBuildMigrationsSafeAgainstSchemaInjection(t *testing.T) {
	dialects := []struct {
		name        string
		isCockroach bool
	}{
		{"postgres", false},
		{"cockroach", true},
	}

	hostileSchemas := []struct {
		name   string
		schema string
	}{
		{"FunnySchema", "F8nny_sCHem@-n@m3"},
		{"SingleQuoteBreakout", "x' OR '1'='1'; DROP TABLE workflow_status; --"},
		{"DoubleQuoteBreakout", `x"; DROP TABLE workflow_status; --`},
		{"BackslashSingleQuote", `x\'; DROP TABLE workflow_status; --`},
		{"TrailingBackslash", `x\`},
		{"NewlineBreakout", "x\n; DROP TABLE workflow_status; --"},
		{"FormatVerbs", "x%s%%d"},
		{"DollarQuoteBreakout", "x$$; DROP TABLE workflow_status; --"},
		{"NulSplitDollarQuote", "x$\x00$; DROP TABLE workflow_status; --"},
		{"TagCollision", "x$$$dbos$; DROP TABLE workflow_status; --"},
		{"NulInsideTagCollision", "x$$$db\x00os$; DROP TABLE workflow_status; --"},
		{"TagCollisionUpperAndMulti", "x$$$DBOS$$dbos_1$; DROP TABLE workflow_status; --"},
		{"CombinedQuotesAndDollar", `x'\"$$$dbos$; DROP TABLE workflow_status; --`},
	}

	for _, dialect := range dialects {
		t.Run(dialect.name, func(t *testing.T) {
			baseline := BuildMigrations("dbos", dialect.isCockroach)
			baselineCounts := make(map[int64]int, len(baseline))
			baselineBodies := make(map[int64][]int, len(baseline))
			for _, m := range baseline {
				cnt, bodies := lexSQL(t, m.SQL)
				baselineCounts[m.Version] = cnt
				counts := make([]int, len(bodies))
				for idx, b := range bodies {
					counts[idx], _ = lexSQL(t, b)
				}
				baselineBodies[m.Version] = counts
			}

			// Standard schemas keep bare "$$" delimiters unchanged.
			for _, mig := range baseline {
				if mig.Version == 10 || mig.Version == 14 || mig.Version == 141 {
					assert.Contains(t, mig.SQL, "$$", "normal schema should keep bare $$ in migration %d", mig.Version)
					assert.NotContains(t, mig.SQL, "$dbos$")
				}
			}

			for _, tc := range hostileSchemas {
				t.Run(tc.name, func(t *testing.T) {
					migs := BuildMigrations(tc.schema, dialect.isCockroach)
					require.Equal(t, len(baseline), len(migs))

					for _, m := range migs {
						assert.NotContains(t, m.SQL, "%!", "unexpected fmt.Sprintf error in migration %d", m.Version)
						gotCount, bodies := lexSQL(t, m.SQL)
						assert.Equal(t, baselineCounts[m.Version], gotCount,
							"migration %d (%s) top-level statement count changed for schema %q — possible SQL injection",
							m.Version, dialect.name, tc.schema)

						require.Len(t, bodies, len(baselineBodies[m.Version]),
							"migration %d (%s) dollar-quoted block count changed for schema %q",
							m.Version, dialect.name, tc.schema)
						for idx, b := range bodies {
							bodyCount, _ := lexSQL(t, b)
							assert.Equal(t, baselineBodies[m.Version][idx], bodyCount,
								"migration %d body %d statement count changed for schema %q",
								m.Version, idx, tc.schema)
						}
					}
				})
			}
		})
	}

	// Explicit semantic checks on Migration 10's rendered SQL.
	findMig10 := func(schema string) string {
		for _, m := range BuildMigrations(schema, false) {
			if m.Version == 10 {
				return m.SQL
			}
		}
		t.Fatal("migration 10 not found")
		return ""
	}
	assert.Contains(t, findMig10("bad'schema"), `WHERE n.nspname = 'bad''schema'`)
	assert.Contains(t, findMig10(`bad\'schema`), `WHERE n.nspname = E'bad\\''schema'`)
	dollarMig10 := findMig10("bad$$schema")
	assert.Contains(t, dollarMig10, "DO $dbos$")
	assert.Contains(t, dollarMig10, "END $dbos$;")
	assert.Contains(t, dollarMig10, `WHERE n.nspname = 'bad$$schema'`)
	assert.Contains(t, dollarMig10, `ALTER TABLE "bad$$schema".notifications`)
}
