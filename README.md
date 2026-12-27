# fencing-check

Code and measurements for the article "A Fencing Check Is Not a Fence".

A writer reads a fencing token from PostgreSQL, sees its own, and inserts. A new
owner raises the token and reads the tail of the log. Does the check stop the old
writer from adding a record that the new owner never saw? It depends on how both
sides are written.

## Run it

Go 1.26 or later and a PostgreSQL 17 `bin` directory. The tests start their own
server in a temporary directory, on a free local port, and remove it afterwards.
Don't run them as root: `initdb` refuses to.

```bash
PG_BIN=/path/to/pg17/bin go test -count=1 -v -timeout 20m ./...
```

It took 55 seconds on the machine below. Add `-run 'Test[1-7]'` for the checks
alone, which take about 10 seconds.

## The setup

Two tables, `fence(resource_id, token)` and `log(resource_id, seq, token)`.
`log` has no unique key on `seq`, so a broken fence shows up as data and not as
an error. `token` is in no unique index.

The **old owner** (token 42) loops, one `READ COMMITTED` transaction per record:

1. `SELECT token FROM fence WHERE resource_id = $1`, with the locking clause
   under test. A different token or a missing row ends the loop.
2. Pause for a random time of up to 300 µs.
3. `INSERT INTO log`, then commit.

The **new owner** (token 43) starts at a random moment within 4 ms, raises the
token with `UPDATE fence SET token = $2 WHERE resource_id = $1 AND token <= $2`,
reads `max(seq)` as the tail, and appends three records after it.

A takeover is **broken** if the log then holds an old record that was not in that
tail, a repeated `seq`, or a last `seq` other than tail + 3.

## Results

| | Writer's check | New owner | Takeovers | Old transactions committed | Broken |
|---|---|---|---|---|---|
| A | plain `SELECT` | commits the raise, then reads | 3,000 | 19,704 | **2,000** |
| B | `FOR KEY SHARE` | commits the raise, then reads | 3,000 | 18,676 | **1,923** |
| C | `FOR SHARE` | commits the raise, then reads | 3,000 | 18,931 | **0** |
| D | `FOR SHARE` | one `REPEATABLE READ` transaction | 3,000 | 18,546 | **2,404** |
| E | `FOR SHARE` | one `READ COMMITTED` transaction | 3,000 | 17,891 | **0** |

Measured on 2026-12-27 with PostgreSQL 17.12 (Homebrew) on macOS 27.2.1, an
Apple M4 Max with 16 cores (12 performance, 4 efficiency), 64 GB of memory and
the internal 500 GB Apple SSD. `fsync` and `synchronous_commit` were on, and
`wal_sync_method` was `open_datasync`, the default there.

Two more runs gave 1,918 and 1,937 broken takeovers for A, 1,899 and 1,948 for
B, 2,398 and 2,445 for D, and 0 for C and E. How often A, B and D break depends
on timing, so expect other numbers on other machines. The 300 µs pause is what
the code asks for: the sleeps measured had a median of about 170 µs and a 99th
percentile of 340 µs.

### Why

- **B:** an `UPDATE` of a column that is in no unique index takes a `FOR NO KEY
  UPDATE` row lock, which does not conflict with `FOR KEY SHARE`. The raise does
  not wait.
- **D:** the raise does wait for the writer. But the transaction's snapshot was
  taken when the `UPDATE` started, before the wait, so the tail read cannot see
  what the writer committed meanwhile. No serialization error is raised, because
  the writer only locked the row.
- **D broke more often than A, which takes no lock.** The likely reason: in A an
  old commit that lands between the raise and the tail read is still seen. In D
  it is not.

## Checks

One test each, in `checks_test.go`. They force the order of events and ask the
server, through `pg_blocking_pids`, whether the raise is waiting.

| # | Check | Result |
|---|---|---|
| 1 | Old owner held between check and insert: A and B don't wait and miss the write; D waits and still misses it; C and E wait and see it | pass |
| 2 | A raise to a lower token updates no row; after rollback nothing is left. The same token raised twice succeeds | pass |
| 3 | With no fence row the writer is refused | pass |
| 4 | `idle_in_transaction_session_timeout` ends an old owner that goes quiet after the check, and the raise succeeds | pass |
| 5 | The same timeout does not end a session while a statement runs, even one four times as long | pass |
| 6 | `lock_timeout` makes a blocked raise fail (`55P03`) | pass |
| 7 | `statement_timeout` and `transaction_timeout` against a busy old owner | see below |

Check 7, with a limit of 1 s and an old owner busy for up to 3 s:

| Setting | Old owner is running | Ended? | Error | Session afterwards |
|---|---|---|---|---|
| `statement_timeout` | one long statement | yes | `57014` | open, transaction aborted |
| `statement_timeout` | many 100 ms statements | **no, it committed** | none | open |
| `transaction_timeout` | one long statement | yes | `25P04` | closed |
| `transaction_timeout` | many 100 ms statements | yes | `25P04` | closed |

`statement_timeout` limits each statement, not the transaction that holds the
row lock. It is not a bound on how long a takeover waits.

Two more things that follow from the code:

- An `UPDATE` that matches no row is not an error. In check 2 the same
  transaction goes on to insert successfully, so the new owner has to look at the
  row count and roll back itself.
- `FOR SHARE` on a missing row locks nothing. "No row" has to mean refusal.

## What this doesn't show

- Anything about replicas or failover. There is one server.
- That C and E can never break. No broken takeover was seen, and check 1 shows
  the mechanism.
- Several old writers at once on one resource.
- The timeouts are settings of the old owner's own session here. A session can
  change them, so they rely on the old owner's configuration.

## License

Apache 2.0, see [LICENSE](LICENSE).
