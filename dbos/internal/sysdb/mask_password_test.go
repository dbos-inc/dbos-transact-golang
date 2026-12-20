package sysdb

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaskPassword(t *testing.T) {
	for _, tc := range []struct {
		name, in, want string
	}{
		{"URLUserInfo", "postgres://u:s3cret@host/db?sslmode=disable", "postgres://u:***@host/db?sslmode=disable"},
		{"URLQueryParam", "postgres://u@host/db?password=s3cret", "postgres://u@host/db?password=***"},
		{"URLQueryParamsKept", "postgres://host/db?user=u&password=s3cret&sslmode=disable", "postgres://host/db?user=u&password=***&sslmode=disable"},
		{"URLEncodedQueryKey", "postgres://u@host/db?pass%77ord=s3cret", "postgres://u@host/db?pass%77ord=***"},
		{"URLSSLPassword", "postgres://u:s3cret@host/db?sslpassword=k3y", "postgres://u:***@host/db?sslpassword=***"},
		{"KeyValue", "user=u password=s3cret host=h", "user=u password=*** host=h"},
		{"KeyValueQuoted", "user=u password='a b' host=h", "user=u password=*** host=h"},
		{"KeyValueQuotedEscapedQuote", `password='a\' b' host=h`, "password=*** host=h"},
		{"KeyValueEscapedSpace", `password=a\ b host=h`, "password=*** host=h"},
		{"KeyValueUnterminatedQuote", "host=h password='a b", "host=h password=***"},
		{"KeyValueEscapedNewline", "password=a\\\nb host=h", "password=*** host=h"},
		{"KeyValueQuotedEscapedNewline", "password='a\\\nb c' host=h", "password=*** host=h"},
		{"KeyValueSSLPassword", "user=u sslpassword=k3y host=h", "user=u sslpassword=*** host=h"},
		{"KeyValueWithURLInOptions", "user=u options='-c app.url=https://example.com' password=s3cret host=localhost", "user=u options='-c app.url=https://example.com' password=*** host=localhost"},
		{"KeyValueWithURLPassword", "user=u password=http://s3cret host=h", "user=u password=*** host=h"},
		{"KeyValueOnlyURLPassword", "password=http://s3cret", "password=***"},
		{"KeyValueURLPasswordWithAt", "password=http://u:p@host", "password=***"},
		{"MultiHostURLUserInfo", "postgres://u:s3cret@host1:5432,host2:5432/db?sslmode=require", "postgres://u:***@host1:5432,host2:5432/db?sslmode=require"},
		{"MultiHostURLMixedPort", "postgres://u:s3cret@host1:5432,host2/db?sslmode=require", "postgres://u:***@host1:5432,host2/db?sslmode=require"},
		{"MultiHostURLMixedPortAndQuery", "postgres://u:s3cret@host1:5432,host2/db?password=p2&sslpassword=k3y&sslmode=require", "postgres://u:***@host1:5432,host2/db?password=***&sslpassword=***&sslmode=require"},
		{"MultiHostURLNoPassword", "postgres://u@host1:5432,host2/db?sslmode=require", "postgres://u@host1:5432,host2/db?sslmode=require"},
		{"MultiHostURLNoUserInfoQueryWithAt", "postgres://host1:5432,host2/db?email=a@b.com", "postgres://host1:5432,host2/db?email=a@b.com"},
		{"MultiHostURLAtInPassword", "postgres://u:p@ss@host1:5432,host2/db", "postgres://u:***@host1:5432,host2/db"},
		{"UnescapedQuestionInPassword", "postgres://u:pa?ss@host1:5432,host2/db?sslmode=require", "postgres://u:***@host1:5432,host2/db?sslmode=require"},
		{"UnescapedHashInPassword", "postgres://u:pa#ss@host/db", "postgres://u:***@host/db"},
		{"UnescapedSlashInPassword", "postgres://u:pa/ss@host1:5432,host2/db?password=p2", "postgres://u:***@host1:5432,host2/db?password=***"},
		{"UnescapedHashAndAtInPassword", "postgres://u:p#a@b@host/db", "postgres://u:***@host/db"},
		{"MalformedURIEscape", "postgres://u:p%2Gss@host/db?sslmode=disable", "postgres://u:***@host/db?sslmode=disable"},
		{"ProtocolRelativeURI", "//u:s3cret@host/db?password=p2", "//u:***@host/db?password=***"},
		{"ProtocolRelativeWithLeadingWS", "  //u:s3cret@host/db", "  //u:***@host/db"},
		{"MultiHostWithLeadingWS", "  postgres://u:s3cret@host1:5432,host2/db\n", "  postgres://u:***@host1:5432,host2/db\n"},
		{"OpaqueSchemeLessUserPass", "user:s3cret@host/db", "user:***@host/db"},
		{"OpaqueMissingSlashes", "postgres:s3cret@host:5432/db", "postgres:***@host:5432/db"},
		{"OpaqueSchemeLessWithQuery", "u:s3cret@host/db?password=p2", "u:***@host/db?password=***"},
		{"SchemeLessTrailingNewline", "user_1:s3cret@host/db\n", "user_1:***@host/db\n"},
		{"SQLiteOpaqueWithAtNotCorrupted", "sqlite:my@db.sqlite", "sqlite:my@db.sqlite"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := MaskPassword(tc.in)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestDetectDialectRedactsCredentialsInErrors(t *testing.T) {
	const secret = "SuperS3cretPass!"
	cases := []struct {
		name string
		url  string
	}{
		{"MultiHostMixedPortParseError", "postgres://u:" + secret + "@host1:5432,host2/db"},
		{"MalformedEscapeParseError", "postgres://u:" + secret + "%2G@host/db"},
		{"UnescapedHashInPassword", "postgres://u:" + secret + "#123@host/db"},
		{"UnescapedQuestionInPassword", "postgres://u:" + secret + "?foo@host/db"},
		{"UnescapedSlashInPassword", "postgres://u:" + secret + "/bar@host/db"},
		{"NonCanonicalKVDSNNoScheme", "connect_timeout=5 host=localhost user=u password=" + secret + " dbname=dbos"},
		{"ProtocolRelativeNoScheme", "//u:" + secret + "@host/db"},
		{"ProtocolRelativeLeadingWSNoScheme", "  //u:" + secret + "@host/db"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DetectDialect(tc.url)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), secret, "DetectDialect error must not leak database credentials")
		})
	}
}
