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
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := MaskPassword(tc.in)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}
