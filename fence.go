// Package fencing measures whether a fencing-token check in PostgreSQL stops a
// stale owner, depending on how the check and the takeover are written.
package fencing

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// Schema has no unique key on log.seq, so that a broken fence shows up as data
// and not as an error. fence.token is in no unique index, so an UPDATE of it is
// not a key update.
const Schema = `
CREATE TABLE fence (
  resource_id TEXT   PRIMARY KEY,
  token       BIGINT NOT NULL
);
CREATE TABLE log (
  resource_id TEXT   NOT NULL,
  seq         BIGINT NOT NULL,
  token       BIGINT NOT NULL
);
CREATE INDEX ON log (resource_id, seq);`

const (
	raiseSQL = "UPDATE fence SET token = $2 WHERE resource_id = $1 AND token <= $2"
	tailSQL  = "SELECT coalesce(max(seq), 0) FROM log WHERE resource_id = $1"
)

// ErrRefused means that the token was not accepted.
var ErrRefused = errors.New("fencing token refused")

// Lock is the locking clause of the writer's check.
type Lock string

// The three ways the writer reads the fence.
const (
	NoLock      Lock = ""
	ForKeyShare Lock = "FOR KEY SHARE"
	ForShare    Lock = "FOR SHARE"
)

// Write appends one record if token is still the current one. The check and the
// insert are one READ COMMITTED transaction. between, if it isn't nil, runs
// after the check and before the insert.
func Write(ctx context.Context, c *pgx.Conn, resource string, token, seq int64, lock Lock, between func()) error {
	return pgx.BeginTxFunc(ctx, c, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if err := Check(ctx, tx, resource, token, lock); err != nil {
			return err
		}
		if between != nil {
			between()
		}
		_, err := tx.Exec(ctx, "INSERT INTO log VALUES ($1, $2, $3)", resource, seq, token)
		return err
	})
}

// Check reads the fence row and accepts token only if it equals the stored one.
// A missing row is a refusal: there is nothing to compare with, and nothing that
// a locking clause could lock.
func Check(ctx context.Context, tx pgx.Tx, resource string, token int64, lock Lock) error {
	var stored int64
	err := tx.QueryRow(ctx, "SELECT token FROM fence WHERE resource_id = $1 "+string(lock), resource).Scan(&stored)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrRefused
	}
	if err != nil {
		return err
	}
	if stored != token {
		return ErrRefused
	}
	return nil
}

// Raise sets the token inside tx. An UPDATE that matches no row is not an error
// in SQL, so the row count has to be checked: ErrRefused means that the caller
// must roll tx back.
func Raise(ctx context.Context, tx pgx.Tx, resource string, token int64) error {
	tag, err := tx.Exec(ctx, raiseSQL, resource, token)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrRefused
	}
	return nil
}

// Takeover is how the new owner raises the token and reads the tail of the log.
type Takeover struct {
	OneTx bool           // false: commit the raise, then read in a new statement
	Iso   pgx.TxIsoLevel // isolation level of the raising transaction
}

// Run raises the token and returns the highest seq that the new owner saw.
func (to Takeover) Run(ctx context.Context, c *pgx.Conn, resource string, token int64) (tail int64, err error) {
	err = pgx.BeginTxFunc(ctx, c, pgx.TxOptions{IsoLevel: to.Iso}, func(tx pgx.Tx) error {
		if err := Raise(ctx, tx, resource, token); err != nil {
			return err
		}
		if !to.OneTx {
			return nil
		}
		return tx.QueryRow(ctx, tailSQL, resource).Scan(&tail)
	})
	if err != nil || to.OneTx {
		return tail, err
	}
	// Outside a transaction: a new statement, READ COMMITTED by default.
	err = c.QueryRow(ctx, tailSQL, resource).Scan(&tail)
	return tail, err
}

// Variant is one combination of writer check and takeover.
type Variant struct {
	Name     string
	Desc     string
	Lock     Lock
	Takeover Takeover
}

// Variants are the five combinations that are measured.
var Variants = []Variant{
	{"A", "plain SELECT", NoLock, Takeover{Iso: pgx.ReadCommitted}},
	{"B", "FOR KEY SHARE", ForKeyShare, Takeover{Iso: pgx.ReadCommitted}},
	{"C", "FOR SHARE", ForShare, Takeover{Iso: pgx.ReadCommitted}},
	{"D", "FOR SHARE, one REPEATABLE READ takeover tx", ForShare, Takeover{OneTx: true, Iso: pgx.RepeatableRead}},
	{"E", "FOR SHARE, one READ COMMITTED takeover tx", ForShare, Takeover{OneTx: true, Iso: pgx.ReadCommitted}},
}
