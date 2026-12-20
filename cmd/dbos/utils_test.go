package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaskPassword(t *testing.T) {
	for _, tc := range []struct {
		name, in, want string
	}{
		{"URLQueryParam", "postgres://u@host/db?password=s3cret&sslmode=disable", "postgres://u@host/db?password=***&sslmode=disable"},
		{"MultiHostURLMixedPortAndQuery", "postgres://u:s3cret@host1:5432,host2/db?sslpassword=k3y&sslmode=require", "postgres://u:***@host1:5432,host2/db?sslpassword=***&sslmode=require"},
		{"MultiHostURLNoUserInfoQueryWithAt", "postgres://host1:5432,host2/db?email=a@b.com", "postgres://host1:5432,host2/db?email=a@b.com"},
		{"UnescapedHashInPassword", "postgres://u:pa#ss@host/db", "postgres://u:***@host/db"},
		{"UnescapedQuestionInPassword", "postgres://u:pa?ss@host1:5432,host2/db", "postgres://u:***@host1:5432,host2/db"},
		{"UnescapedSlashInPassword", "postgres://u:pa/ss@host1:5432,host2/db?password=p2", "postgres://u:***@host1:5432,host2/db?password=***"},
		{"MalformedURIEscape", "postgres://u:p%2Gss@host/db?sslmode=disable", "postgres://u:***@host/db?sslmode=disable"},
		{"ProtocolRelativeURI", "  //u:s3cret@host/db?password=p2", "  //u:***@host/db?password=***"},
		{"OpaqueSchemeLessUserPass", "user:s3cret@host/db", "user:***@host/db"},
		{"OpaqueMissingSlashes", "postgres:s3cret@host:5432/db", "postgres:***@host:5432/db"},
		{"SQLiteOpaqueWithAt", "sqlite:my@db.sqlite", "sqlite:my@db.sqlite"},
		{"KeyValueQuoted", "user=u password='a b' host=h", "user=u password=*** host=h"},
		{"KeyValueEscapedNewline", "user=u password=a\\\nb host=h", "user=u password=*** host=h"},
		{"KeyValueSSLPassword", "user=u sslpassword=k3y host=h", "user=u sslpassword=*** host=h"},
		{"KeyValueWithURLInOptions", "user=u options='-c app.url=https://example.com' password=s3cret host=localhost", "user=u options='-c app.url=https://example.com' password=*** host=localhost"},
		{"KeyValueWithURLPassword", "user=u password=http://s3cret host=h", "user=u password=*** host=h"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := maskPassword(tc.in)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}
