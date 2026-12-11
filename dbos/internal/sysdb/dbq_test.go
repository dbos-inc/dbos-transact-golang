package sysdb

import (
	"context"
	"database/sql"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
)

// stubPgxTx is never run: the test compares identities and ends no transaction.
type stubPgxTx struct{ pgx.Tx }

// foreignTx is a Tx neither adapter backs.
type foreignTx struct{ Tx }

func TestUnderlyingTx(t *testing.T) {
	var pgxTx pgx.Tx = &stubPgxTx{}
	sqlTx := &sql.Tx{}

	t.Run("PgxBacked", func(t *testing.T) {
		tx := NewPgxTx(pgxTx)
		owned := PgxTx(tx)
		assert.Same(t, pgxTx, owned.(ownedPgxTx).Tx)
		assert.ErrorIs(t, owned.Commit(context.Background()), ErrTxOwned)
		assert.ErrorIs(t, owned.Rollback(context.Background()), ErrTxOwned)
		assert.Nil(t, SQLTx(tx))
	})

	t.Run("SQLBacked", func(t *testing.T) {
		tx := NewSQLTx(sqlTx)
		owned := SQLTx(tx)
		assert.Same(t, sqlTx, owned.(ownedSQLTx).Tx)
		assert.ErrorIs(t, owned.Commit(), ErrTxOwned)
		assert.ErrorIs(t, owned.Rollback(), ErrTxOwned)
		assert.Nil(t, PgxTx(tx))
	})

	t.Run("OtherTx", func(t *testing.T) {
		for _, tx := range []Tx{nil, foreignTx{}} {
			assert.Nil(t, PgxTx(tx))
			assert.Nil(t, SQLTx(tx))
		}
	})
}
