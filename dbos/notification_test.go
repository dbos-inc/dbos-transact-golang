package dbos

import (
	"strings"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNotificationIdentity(t *testing.T) {
	id := sysdb.NotificationID
	require.Equal(t, "dbos-v2:6d1ae5f41cae89735d3f8995912d65e6767bf06accc96df0b605086fa06f0ecd", id("a", "b::c"))
	require.NotEqual(t, id("a", "b::c"), id("a::b", "c"))
	require.NotEqual(t, id("a:", "c"), id("a", ":c"))
	require.NotEqual(t, id("猫", "🐳"), id("猫🐳", ""))
	require.NotEqual(t, id("é", ""), id("e\u0301", ""))
	for _, n := range []int{255, 256, 1023, 1024, 1025, 8192} {
		key := strings.Repeat("猫", n)
		require.Len(t, id(key, "🐳"), 72)
		require.Equal(t, id(key, "🐳"), id(key, "🐳"))
	}
	one, two := id("", "c"), id("", "c")
	require.NoError(t, uuid.Validate(one))
	require.NoError(t, uuid.Validate(two))
	require.NotEqual(t, one, two)

	ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	RegisterWorkflow(ctx, simpleWorkflow)
	RegisterWorkflow(ctx, receiveOneShortWorkflow)
	require.NoError(t, Launch(ctx))
	for _, dest := range []string{"c", "b::c", "猫::🐳"} {
		h, err := RunWorkflow(ctx, simpleWorkflow, "", WithWorkflowID(dest))
		require.NoError(t, err)
		_, err = h.GetResult()
		require.NoError(t, err)
	}
	pair := []SendMessage{
		{DestinationID: "b::c", Message: "left", IdempotencyKey: "a"},
		{DestinationID: "c", Message: "right", IdempotencyKey: "a::b"},
	}
	// Race the colliding pairs through bulk and single sends on a fresh table.
	done := make(chan error, 6)
	for i := range cap(done) {
		go func() {
			if i%3 == 2 {
				done <- SendBulk(ctx, pair)
				return
			}
			m := pair[i%3]
			done <- Send(ctx, m.DestinationID, m.Message, "", WithIdempotencyKey(m.IdempotencyKey))
		}()
	}
	for range cap(done) {
		require.NoError(t, <-done)
	}
	require.Equal(t, []string{"left"}, notificationPayloads(t, ctx, "b::c"))
	require.Equal(t, []string{"right"}, notificationPayloads(t, ctx, "c"))
	for range 2 {
		require.NoError(t, SendBulk(ctx, []SendMessage{
			{DestinationID: "猫::🐳", Message: "once", IdempotencyKey: strings.Repeat("λ", 8192)},
			{DestinationID: "猫::🐳", Message: "each"},
		}))
	}
	require.ElementsMatch(t, []string{"once", "each", "each"}, notificationPayloads(t, ctx, "猫::🐳"))

	// Create a real consumed row and a pending one in the legacy format.
	receiver, err := RunWorkflow(ctx, receiveOneShortWorkflow, "inbox", WithWorkflowID("old::c"))
	require.NoError(t, err)
	require.NoError(t, Send(ctx, "old::c", "consumed", "inbox"))
	got, err := receiver.GetResult()
	require.NoError(t, err)
	require.Equal(t, "consumed", got)
	rawExec(t, ctx, `UPDATE %snotifications SET message_uuid='x::old::c' WHERE destination_uuid='old::c'`)
	require.NoError(t, Send(ctx, "c", "pending", "old"))
	rawExec(t, ctx, `UPDATE %snotifications SET message_uuid='y::old::c' WHERE destination_uuid='c' AND topic='old'`)
	require.NoError(t, Shutdown(ctx, 10*time.Second))
	ctx = setupDBOS(t, setupDBOSOptions{})
	RegisterWorkflow(ctx, simpleWorkflow)
	RegisterWorkflow(ctx, receiveOneShortWorkflow)
	require.NoError(t, Launch(ctx))
	require.NoError(t, SendBulk(ctx, pair))
	require.Equal(t, []string{"left"}, notificationPayloads(t, ctx, "b::c"))
	for range 2 {
		require.NoError(t, SendBulk(ctx, []SendMessage{
			{DestinationID: "old::c", Message: "duplicate", IdempotencyKey: "x"},
			{DestinationID: "c", Message: "duplicate", IdempotencyKey: "y::old"},
			{DestinationID: "c", Message: "missing right", IdempotencyKey: "x::old"},
			{DestinationID: "old::c", Message: "missing left", IdempotencyKey: "y"},
		}))
	}
	require.ElementsMatch(t, []string{"consumed", "missing left"}, notificationPayloads(t, ctx, "old::c"))
	require.ElementsMatch(t, []string{"right", "pending", "missing right"}, notificationPayloads(t, ctx, "c"))
	require.Equal(t, 1, rawQueryInt(t, ctx, `SELECT COUNT(*) FROM %snotifications WHERE consumed AND message_uuid='x::old::c'`))

	// A conflicting migration must fail the entire batch, even when both IDs belong to one destination.
	for _, owner := range []string{"c", "old::c"} {
		rawExec(t, ctx, `INSERT INTO %snotifications (destination_uuid, message_uuid, message, topic) VALUES ($1,$2,'test','test')`, owner, id("x", "old::c"))
		err = SendBulk(ctx, []SendMessage{
			{DestinationID: "c", Message: "must roll back"},
			{DestinationID: "old::c", Message: "retry", IdempotencyKey: "x"},
		})
		require.ErrorContains(t, err, "conflicting notification identities")
		rawExec(t, ctx, `DELETE FROM %snotifications WHERE message_uuid=$1`, id("x", "old::c"))
		require.Len(t, listNotifications(t, ctx, "c"), 3)
	}
	// Retention of either identity lasts exactly as long as its notification.
	rawExec(t, ctx, `DELETE FROM %snotifications WHERE message_uuid='x::old::c' OR message_uuid=$1`, id("y", "old::c"))
	for _, key := range []string{"x", "y"} {
		require.NoError(t, Send(ctx, "old::c", key, "", WithIdempotencyKey(key)))
	}
	require.ElementsMatch(t, []string{"x", "y"}, notificationPayloads(t, ctx, "old::c"))
}
