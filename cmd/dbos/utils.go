package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"regexp"
	"strings"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/jackc/pgx/v5"
	"github.com/spf13/viper"
)

// maskPassword replaces the password in a database URL with asterisks.
// Keep in sync with MaskPassword in dbos/internal/sysdb/system_database.go.
func maskPassword(dbURL string) (string, error) {
	parsedURL, err := url.Parse(dbURL)
	// Restrict the net/url fast path to non-opaque URLs (plus sqlite: opaque file
	// paths) so scheme-less credentials like "user:pass@host/db" — which net/url
	// parses as Scheme="user", Opaque="pass@host/db", User=nil — fall through to
	// maskPasswordInRawURI instead of returning unmasked.
	if err == nil && parsedURL.Scheme != "" &&
		(parsedURL.Opaque == "" || strings.EqualFold(parsedURL.Scheme, "sqlite") || strings.EqualFold(parsedURL.Scheme, "sqlite3")) {
		parsedURL.RawQuery = maskPasswordInQuery(parsedURL.RawQuery)

		// Check if there is user info with a password
		if parsedURL.User != nil {
			username := parsedURL.User.Username()
			_, hasPassword := parsedURL.User.Password()
			if hasPassword {
				// Manually construct the URL with masked password to avoid encoding
				maskedURL := parsedURL.Scheme + "://" + username + ":***@" + parsedURL.Host + parsedURL.Path
				if parsedURL.RawQuery != "" {
					maskedURL += "?" + parsedURL.RawQuery
				}
				if parsedURL.Fragment != "" {
					maskedURL += "#" + parsedURL.Fragment
				}
				return maskedURL, nil
			}
		}

		return parsedURL.String(), nil
	}

	// If URL parsing failed (e.g., PostgreSQL multi-host URIs such as
	// postgres://user:pass@host1:5432,host2/db or unescaped characters in the
	// password), still mask URI userinfo and query password parameters before
	// falling back to key-value format (libpq connection string).
	if masked, ok := maskPasswordInRawURI(dbURL); ok {
		return masked, nil
	}
	return maskPasswordInKeyValueFormat(dbURL), nil
}

// isValidURIScheme checks RFC 3986 scheme syntax: ALPHA *( ALPHA / DIGIT / "+" / "-" / "." ).
func isValidURIScheme(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z':
		case i > 0 && ('0' <= c && c <= '9' || c == '+' || c == '-' || c == '.'):
		default:
			return false
		}
	}
	return true
}

// looksLikeHostList reports whether s looks like a comma-separated list of
// host[:numeric-port] or [ipv6][:numeric-port] entries (i.e., not user:password).
func looksLikeHostList(s string) bool {
	if s == "" {
		return false
	}
	for _, entry := range strings.Split(s, ",") {
		if entry == "" {
			return false
		}
		if strings.HasPrefix(entry, "[") {
			closeIdx := strings.IndexByte(entry, ']')
			if closeIdx <= 1 {
				return false
			}
			after := entry[closeIdx+1:]
			if after == "" {
				continue
			}
			if !strings.HasPrefix(after, ":") || len(after) == 1 || !isASCIIAllDigits(after[1:]) {
				return false
			}
			continue
		}
		if colonIdx := strings.IndexByte(entry, ':'); colonIdx >= 0 {
			if colonIdx == 0 || colonIdx == len(entry)-1 || !isASCIIAllDigits(entry[colonIdx+1:]) {
				return false
			}
		}
	}
	return true
}

func isASCIIAllDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return len(s) > 0
}

// maskPasswordInRawURI masks credentials in URI-like strings that net/url.Parse
// cannot parse (such as PostgreSQL multi-host URIs with mixed ports or passwords
// containing unescaped #, ?, /, or %) as well as protocol-relative and
// scheme-less user:pass@host strings.
func maskPasswordInRawURI(raw string) (string, bool) {
	trimmedLeft := strings.TrimLeft(raw, " \t\r\n")
	leadingWS := raw[:len(raw)-len(trimmedLeft)]
	trimmed := strings.TrimRight(trimmedLeft, " \t\r\n")
	trailingWS := trimmedLeft[len(trimmed):]
	if trimmed == "" {
		return "", false
	}

	var prefix, rest string
	if idx := strings.Index(trimmed, "://"); idx > 0 && isValidURIScheme(trimmed[:idx]) {
		prefix = trimmed[:idx+3]
		rest = trimmed[idx+3:]
	} else if strings.HasPrefix(trimmed, "//") {
		prefix = "//"
		rest = trimmed[2:]
	} else {
		// Detect scheme-less user:password@host without misclassifying libpq key=value DSNs.
		if strings.ContainsAny(trimmed, " \t\r\n") {
			return "", false
		}
		atIdx := strings.LastIndexByte(trimmed, '@')
		if atIdx <= 0 {
			return "", false
		}
		authorityEnd := strings.IndexAny(trimmed, "/?#")
		authority := trimmed
		if authorityEnd >= 0 {
			authority = trimmed[:authorityEnd]
		}
		colonIdx := strings.IndexByte(authority, ':')
		if colonIdx < 0 || colonIdx > atIdx || strings.Contains(authority[:colonIdx], "=") {
			return "", false
		}
		if authorityEnd >= 0 && atIdx > authorityEnd && looksLikeHostList(authority) {
			return "", false
		}
		rest = trimmed
	}

	authorityEnd := strings.IndexAny(rest, "/?#")
	authority := rest
	if authorityEnd >= 0 {
		authority = rest[:authorityEnd]
	}

	var maskedRest string
	if atIdx := strings.LastIndexByte(authority, '@'); atIdx >= 0 {
		beforeFrag, frag, hasFrag := strings.Cut(rest, "#")
		beforeQuery, rawQuery, hasQuery := strings.Cut(beforeFrag, "?")
		auth, pathPart, hasPath := strings.Cut(beforeQuery, "/")
		if authAt := strings.LastIndexByte(auth, '@'); authAt >= 0 {
			userinfo := auth[:authAt]
			if colonIdx := strings.IndexByte(userinfo, ':'); colonIdx >= 0 {
				auth = userinfo[:colonIdx] + ":***" + auth[authAt:]
			}
		}
		maskedRest = rebuildURIParts(auth, pathPart, hasPath, rawQuery, hasQuery, frag, hasFrag)
	} else if colonIdx := strings.IndexByte(authority, ':'); colonIdx >= 0 && !looksLikeHostList(authority) {
		// Password contained unescaped #, ?, or / so '@' landed after authorityEnd.
		if atIdx := strings.LastIndexByte(rest, '@'); atIdx > colonIdx {
			afterAt := rest[atIdx+1:]
			beforeFrag, frag, hasFrag := strings.Cut(afterAt, "#")
			beforeQuery, rawQuery, hasQuery := strings.Cut(beforeFrag, "?")
			hostPart, pathPart, hasPath := strings.Cut(beforeQuery, "/")
			auth := rest[:colonIdx] + ":***@" + hostPart
			maskedRest = rebuildURIParts(auth, pathPart, hasPath, rawQuery, hasQuery, frag, hasFrag)
		} else {
			beforeFrag, frag, hasFrag := strings.Cut(rest, "#")
			beforeQuery, rawQuery, hasQuery := strings.Cut(beforeFrag, "?")
			auth, pathPart, hasPath := strings.Cut(beforeQuery, "/")
			maskedRest = rebuildURIParts(auth, pathPart, hasPath, rawQuery, hasQuery, frag, hasFrag)
		}
	} else {
		beforeFrag, frag, hasFrag := strings.Cut(rest, "#")
		beforeQuery, rawQuery, hasQuery := strings.Cut(beforeFrag, "?")
		auth, pathPart, hasPath := strings.Cut(beforeQuery, "/")
		maskedRest = rebuildURIParts(auth, pathPart, hasPath, rawQuery, hasQuery, frag, hasFrag)
	}

	return leadingWS + prefix + maskedRest + trailingWS, true
}

func rebuildURIParts(auth, pathPart string, hasPath bool, rawQuery string, hasQuery bool, frag string, hasFrag bool) string {
	var b strings.Builder
	b.WriteString(auth)
	if hasPath {
		b.WriteByte('/')
		b.WriteString(pathPart)
	}
	if hasQuery {
		b.WriteByte('?')
		b.WriteString(maskPasswordInQuery(rawQuery))
	}
	if hasFrag {
		b.WriteByte('#')
		b.WriteString(frag)
	}
	return b.String()
}

// maskPasswordInQuery masks the password and sslpassword URL query parameters,
// leaving the other parameters and their order untouched
func maskPasswordInQuery(rawQuery string) string {
	params := strings.Split(rawQuery, "&")
	for i, param := range params {
		key, _, hasValue := strings.Cut(param, "=")
		name, err := url.QueryUnescape(key)
		if hasValue && err == nil && (strings.EqualFold(name, "password") || strings.EqualFold(name, "sslpassword")) {
			params[i] = key + "=***"
		}
	}
	return strings.Join(params, "&")
}

var kvPasswordRegex = regexp.MustCompile(`(?is)password\s*=\s*(?:'(?:[^'\\]|\\.)*'?|(?:[^\s\\]|\\.?)+)`)

// maskPasswordInKeyValueFormat masks password in libpq-style key-value connection strings
// Format: "user=foo password=bar database=db host=localhost"
// Supports all spacing variations: password=value, password =value, password= value, password = value
func maskPasswordInKeyValueFormat(connStr string) string {
	// Match password=value (case insensitive, handles spaces around =)
	// Pattern matches: password (case insensitive), optional spaces, =, optional spaces, then the value:
	// either single-quoted (may contain spaces) or unquoted up to the next space.
	// A backslash escapes the following character in both forms, a newline included.
	return kvPasswordRegex.ReplaceAllString(connStr, "password=***")
}

// getDBURL resolves the database URL from flag, config, or environment variable
func getDBURL() (string, error) {
	var resolvedURL string
	var source string

	// 1. Check flag
	if dbURL != "" {
		resolvedURL = dbURL
		source = "flag"
	} else if viper.IsSet("database_url") {
		// 2. Check config file
		resolvedURL = viper.GetString("database_url")
		source = "DBOS config file"
	} else if envURL := os.Getenv("DBOS_SYSTEM_DATABASE_URL"); envURL != "" {
		// 3. Check environment variable (DBOS_SYSTEM_DATABASE_URL)
		resolvedURL = envURL
		source = "environment variable"
	} else {
		return "", fmt.Errorf("missing database URL: please set it using the --db-url flag, your dbos-config.yaml file, or the DBOS_SYSTEM_DATABASE_URL environment variable")
	}

	// Log the database URL in verbose mode with masked password
	maskedURL, err := maskPassword(resolvedURL)
	if err != nil {
		logger.Debug("Failed to mask database URL", "error", err)
		maskedURL = resolvedURL
	}
	logger.Debug("Using database URL", "source", source, "url", maskedURL)

	return resolvedURL, nil
}

// createContext creates a nameless DBOS client, so the CLI acts across all
// applications sharing the system database.
func createContext(ctx context.Context, dbURL string) (dbos.Client, error) {
	config := dbos.ClientConfig{
		DatabaseURL: dbURL,
		Logger:      initLogger(slog.LevelError),
	}

	// Use the global schema flag if it's set
	if schema != "" {
		config.DatabaseSchema = schema
		logger.Debug("Using database schema", "schema", schema)
	}

	dbosCtx, err := dbos.NewClient(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create DBOS client: %w", err)
	}
	return dbosCtx, nil
}

// outputJSON outputs data as JSON
func outputJSON(data any) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(data)
}

// confirmAction prompts the user for confirmation
func confirmAction(prompt string) bool {
	fmt.Printf("%s (y/N): ", prompt)
	var response string
	fmt.Scanln(&response)
	return response == "y" || response == "Y" || response == "yes" || response == "Yes"
}

func isCockroachDB(ctx context.Context, conn *pgx.Conn) bool {
	return conn.PgConn().ParameterStatus("crdb_version") != ""
}

// dropDatabaseIfExists drops a database in a way that works with both PostgreSQL and CockroachDB.
// For CockroachDB, it terminates active connections first, then drops the database.
// For PostgreSQL, it uses the WITH (FORCE) syntax.
func dropDatabaseIfExists(ctx context.Context, conn *pgx.Conn, dbName string) error {
	crdb := isCockroachDB(ctx, conn)

	sanitizedDBName := pgx.Identifier{dbName}.Sanitize()

	var err error
	if crdb {
		// In CockroachDB, we can't force drop, so we terminate connections manually
		// Try to terminate connections to the target database
		terminateQuery := `
			SELECT pg_terminate_backend(pid)
			FROM pg_stat_activity
			WHERE datname = $1 AND pid != pg_backend_pid()`
		_, _ = conn.Exec(ctx, terminateQuery, dbName) // Ignore errors, proceed anyway

		dropSQL := fmt.Sprintf("DROP DATABASE IF EXISTS %s", sanitizedDBName)
		_, err = conn.Exec(ctx, dropSQL)
		if err != nil {
			return fmt.Errorf("failed to drop database %s: %w", dbName, err)
		}
	} else {
		// For PostgreSQL, use WITH (FORCE) to drop even with active connections
		dropSQL := fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", sanitizedDBName)
		_, err = conn.Exec(ctx, dropSQL)
		if err != nil {
			return fmt.Errorf("failed to drop database %s: %w", dbName, err)
		}
	}

	return nil
}
