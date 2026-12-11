package sysdb

import (
	"database/sql"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
)

// stubPgxTx is never run: the test compares identities only.
type stubPgxTx struct{ pgx.Tx }

// foreignTx is a Tx neither adapter backs.
type foreignTx struct{ Tx }

func TestUnderlyingTx(t *testing.T) {
	var pgxTx pgx.Tx = &stubPgxTx{}
	sqlTx := &sql.Tx{}

	t.Run("PgxBacked", func(t *testing.T) {
		tx := NewPgxTx(pgxTx)
		assert.Same(t, pgxTx, PgxTx(tx))
		assert.Nil(t, SQLTx(tx))
	})

	t.Run("SQLBacked", func(t *testing.T) {
		tx := NewSQLTx(sqlTx)
		assert.Same(t, sqlTx, SQLTx(tx))
		assert.Nil(t, PgxTx(tx))
	})

	t.Run("OtherTx", func(t *testing.T) {
		for _, tx := range []Tx{nil, foreignTx{}} {
			assert.Nil(t, PgxTx(tx))
			assert.Nil(t, SQLTx(tx))
		}
	})
}
