package fencing

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// patience only bounds a test that has gone wrong. No check depends on it.
const patience = 10 * time.Second

// pausedWriter is an old owner that has passed its check and waits to be told
// to insert and commit.
type pausedWriter struct {
	release func()
	done    chan error
}

func pause(t *testing.T, c *pgx.Conn, res string, lock Lock) pausedWriter {
	t.Helper()
	checked, release := make(chan struct{}), make(chan struct{})
	w := pausedWriter{done: make(chan error, 1), release: func() { close(release) }}
	go func() {
		w.done <- Write(context.Background(), c, res, 42, 1, lock, func() {
			close(checked)
			<-release
		})
	}()
	select {
	case <-checked:
	case err := <-w.done:
		t.Fatalf("the old owner did not pass its check: %v", err)
	}
	return w
}

// blockedBy waits until the server says that session waiter waits for holder.
// It returns false if done gets a value first: the waiter was never blocked.
func blockedBy[T any](t *testing.T, watch *pgx.Conn, waiter, holder *pgx.Conn, done <-chan T) (blocked bool, early T) {
	t.Helper()
	deadline := time.After(patience)
	for {
		var yes bool
		if err := watch.QueryRow(context.Background(), "SELECT $1::int = ANY(pg_blocking_pids($2::int))",
			int32(holder.PgConn().PID()), int32(waiter.PgConn().PID())).Scan(&yes); err != nil {
			t.Fatal(err)
		}
		if yes {
			return true, early
		}
		select {
		case early = <-done:
			return false, early
		case <-deadline:
			t.Fatal("neither blocked nor finished")
		case <-time.After(5 * time.Millisecond):
		}
	}
}

type taken struct {
	tail int64
	err  error
}

func takeover(c *pgx.Conn, to Takeover, res string) <-chan taken {
	done := make(chan taken, 1)
	go func() {
		tail, err := to.Run(context.Background(), c, res, 43)
		done <- taken{tail, err}
	}()
	return done
}

func await[T any](t *testing.T, ch <-chan T) (v T) {
	t.Helper()
	select {
	case v = <-ch:
	case <-time.After(patience):
		t.Fatal("still waiting")
	}
	return v
}

func newResource(t *testing.T, c *pgx.Conn) string {
	t.Helper()
	res := t.Name()
	exec1(t, c, "DELETE FROM log WHERE resource_id = $1", res)
	exec1(t, c, "DELETE FROM fence WHERE resource_id = $1", res)
	exec1(t, c, "INSERT INTO fence VALUES ($1, 42)", res)
	return res
}

func records(t *testing.T, c *pgx.Conn, res string) int64 {
	t.Helper()
	return queryInt(t, c, "SELECT count(*) FROM log WHERE resource_id = $1", res)
}

func stored(t *testing.T, c *pgx.Conn, res string) int64 {
	t.Helper()
	return queryInt(t, c, "SELECT token FROM fence WHERE resource_id = $1", res)
}

// Check 1: the old owner is held between check and insert while the new owner
// takes over.
func Test1ForcedInterleaving(t *testing.T) {
	want := map[string]struct{ waits, sees bool }{
		"A": {false, false},
		"B": {false, false},
		"C": {true, true},
		"D": {true, false},
		"E": {true, true},
	}
	for _, v := range Variants {
		t.Run(v.Name, func(t *testing.T) {
			old, owner, watch := connect(t), connect(t), connect(t)
			res := newResource(t, watch)
			w := pause(t, old, res, v.Lock)
			done := takeover(owner, v.Takeover, res)

			waits, got := blockedBy(t, watch, owner, old, done)
			w.release()
			if err := await(t, w.done); err != nil {
				t.Fatalf("the old owner's commit: %v", err)
			}
			if waits {
				got = await(t, done)
			}
			if got.err != nil {
				t.Fatalf("takeover: %v", got.err)
			}
			if n := records(t, watch, res); n != 1 {
				t.Fatalf("%d records, want the old owner's one", n)
			}
			sees := got.tail == 1
			t.Logf("raise waited for the old owner: %v; tail saw the old write: %v", waits, sees)
			if w := want[v.Name]; waits != w.waits || sees != w.sees {
				t.Errorf("want waited=%v saw=%v", w.waits, w.sees)
			}
		})
	}
}

// Check 2: a lower token raises nothing. Zero rows is not an error to the
// server, so what follows in the same transaction still works until rollback.
func Test2LowerAndRepeatedToken(t *testing.T) {
	ctx := context.Background()
	c := connect(t)
	res := newResource(t, c)

	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := Raise(ctx, tx, res, 41); !errors.Is(err, ErrRefused) {
		t.Fatalf("raise to a lower token: %v", err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log VALUES ($1, 1, 41)", res); err != nil {
		t.Fatalf("the transaction after a refused raise: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if token, n := stored(t, c, res), records(t, c, res); token != 42 || n != 0 {
		t.Fatalf("token %d and %d records after rollback, want 42 and 0", token, n)
	}

	for i := range 2 {
		if _, err := (Takeover{Iso: pgx.ReadCommitted}).Run(ctx, c, res, 43); err != nil {
			t.Fatalf("raise %d to the same token: %v", i+1, err)
		}
	}
	if token := stored(t, c, res); token != 43 {
		t.Fatalf("token %d, want 43", token)
	}
}

// Check 3: no fence row, no write.
func Test3MissingRow(t *testing.T) {
	c := connect(t)
	for _, lock := range []Lock{NoLock, ForKeyShare, ForShare} {
		if err := Write(context.Background(), c, t.Name(), 42, 1, lock, nil); !errors.Is(err, ErrRefused) {
			t.Errorf("%q with no fence row: %v, want a refusal", lock, err)
		}
	}
	if n := records(t, c, t.Name()); n != 0 {
		t.Errorf("%d records written", n)
	}
}

// Check 4: the server ends an old owner that stays quiet after its check.
func Test4IdleTimeoutEndsAQuietOwner(t *testing.T) {
	const limit = time.Second
	old, owner, watch := connect(t), connect(t), connect(t)
	res := newResource(t, watch)
	exec1(t, old, "SET idle_in_transaction_session_timeout = '1s'")

	start := time.Now()
	w := pause(t, old, res, ForShare)
	done := takeover(owner, Takeover{Iso: pgx.ReadCommitted}, res)
	if blocked, got := blockedBy(t, watch, owner, old, done); !blocked {
		t.Fatalf("the raise did not wait: %+v", got)
	}
	got := await(t, done) // the old owner is still quiet
	waited := time.Since(start)
	if got.err != nil || got.tail != 0 {
		t.Fatalf("raise: tail %d, %v", got.tail, got.err)
	}
	if waited < limit {
		t.Fatalf("the raise finished after %v, before the timeout", waited)
	}
	w.release()
	err := await(t, w.done)
	if err == nil || !old.IsClosed() {
		t.Fatalf("the old session survived: %v", err)
	}
	if n := records(t, watch, res); n != 0 {
		t.Fatalf("%d records from the ended owner", n)
	}
	t.Logf("raise succeeded %v after the old owner's check; the old owner's next statement: SQLSTATE %q, %v",
		waited.Round(time.Millisecond), sqlState(err), err)
}

// Check 5: the same timeout leaves a session alone while a statement runs.
func Test5IdleTimeoutSparesABusyOwner(t *testing.T) {
	ctx := context.Background()
	old, owner, watch := connect(t), connect(t), connect(t)
	res := newResource(t, watch)
	exec1(t, old, "SET idle_in_transaction_session_timeout = '500ms'")

	tx, err := old.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := Check(ctx, tx, res, 42, ForShare); err != nil {
		t.Fatal(err)
	}
	busy := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := tx.Exec(ctx, "SELECT pg_sleep(2)") // four times the timeout
		busy <- err
	}()
	done := takeover(owner, Takeover{Iso: pgx.ReadCommitted}, res)
	if blocked, got := blockedBy(t, watch, owner, old, done); !blocked {
		t.Fatalf("the raise did not wait: %+v", got)
	}
	if err := await(t, busy); err != nil {
		t.Fatalf("the busy statement: %v", err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log VALUES ($1, 1, 42)", res); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	got := await(t, done)
	if got.err != nil || got.tail != 1 {
		t.Fatalf("raise: tail %d, %v", got.tail, got.err)
	}
	t.Logf("the old owner committed; the raise waited %v", time.Since(start).Round(time.Millisecond))
}

// Check 6: lock_timeout bounds the new owner's wait. It does nothing to the old
// owner.
func Test6LockTimeoutFailsTheRaise(t *testing.T) {
	old, owner, watch := connect(t), connect(t), connect(t)
	res := newResource(t, watch)
	exec1(t, owner, "SET lock_timeout = '500ms'")

	w := pause(t, old, res, ForShare)
	start := time.Now()
	got := await(t, takeover(owner, Takeover{Iso: pgx.ReadCommitted}, res))
	waited := time.Since(start)
	if sqlState(got.err) != "55P03" {
		t.Fatalf("raise: %v, want lock_not_available", got.err)
	}
	if waited < 500*time.Millisecond {
		t.Fatalf("the raise failed after %v, before the timeout", waited)
	}
	if token := stored(t, watch, res); token != 42 {
		t.Fatalf("token %d after a failed raise", token)
	}
	w.release()
	if err := await(t, w.done); err != nil {
		t.Fatalf("the old owner's commit: %v", err)
	}
	t.Logf("raise failed after %v (55P03); the old owner then committed", waited.Round(time.Millisecond))
}

// Check 7: two limits on a busy old owner. It is busy in two ways: with one long
// statement, or with a run of short ones in the same transaction.
func Test7TimeoutsOnABusyOwner(t *testing.T) {
	const limit, long = time.Second, 3 * time.Second
	for _, tc := range []struct {
		name, setting string
		short         bool   // a run of 100 ms statements instead of one long one
		ends          string // SQLSTATE the old owner gets; "" means it is not ended
		closed        bool   // whether the session is gone
	}{
		{"statement_timeout/one long statement", "statement_timeout", false, "57014", false},
		{"statement_timeout/many short statements", "statement_timeout", true, "", false},
		{"transaction_timeout/one long statement", "transaction_timeout", false, "25P04", true},
		{"transaction_timeout/many short statements", "transaction_timeout", true, "25P04", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			old, owner, watch := connect(t), connect(t), connect(t)
			res := newResource(t, watch)
			exec1(t, old, "SET "+tc.setting+" = '1s'")

			start := time.Now()
			tx, err := old.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if err := Check(ctx, tx, res, 42, ForShare); err != nil {
				t.Fatal(err)
			}
			busy := make(chan error, 1)
			go func() {
				if !tc.short {
					_, err := tx.Exec(ctx, "SELECT pg_sleep($1)", long.Seconds())
					busy <- err
					return
				}
				for time.Since(start) < long {
					if _, err := tx.Exec(ctx, "SELECT pg_sleep(0.1)"); err != nil {
						busy <- err
						return
					}
				}
				busy <- nil
			}()
			done := takeover(owner, Takeover{Iso: pgx.ReadCommitted}, res)
			if blocked, got := blockedBy(t, watch, owner, old, done); !blocked {
				t.Fatalf("the raise did not wait: %+v", got)
			}

			err = await(t, busy)
			ended := time.Since(start)
			if sqlState(err) != tc.ends || (tc.ends == "") != (err == nil) {
				t.Fatalf("the old owner got %v, want SQLSTATE %q", err, tc.ends)
			}
			if tc.ends == "" {
				if err := tx.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				await(t, done)
				t.Logf("not ended: busy for %v with a 1s limit, then committed", ended.Round(time.Millisecond))
				return
			}
			// The raise has to succeed before the old owner sends anything else,
			// a ROLLBACK included.
			got := await(t, done)
			if got.err != nil || got.tail != 0 {
				t.Fatalf("raise: tail %d, %v", got.tail, got.err)
			}
			if ended < limit {
				t.Fatalf("ended after %v, before the limit", ended)
			}
			// A round trip, to learn whether the session is still there.
			_, pingErr := old.Exec(ctx, "ROLLBACK")
			if closed := pingErr != nil; closed != tc.closed {
				t.Fatalf("session closed: %v (%v), want %v", closed, pingErr, tc.closed)
			}
			t.Logf("ended after %v with SQLSTATE %s; session closed: %v; the raise then succeeded",
				ended.Round(time.Millisecond), sqlState(err), tc.closed)
		})
	}
}
