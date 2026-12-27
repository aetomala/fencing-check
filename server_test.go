package fencing

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The tests run one throwaway server from the binaries in $PG_BIN, with the
// default durability settings, and remove it afterwards.
var (
	dsn     string
	version string
)

func TestMain(m *testing.M) {
	os.Exit(serve(m))
}

func serve(m *testing.M) (code int) {
	bin := os.Getenv("PG_BIN")
	if bin == "" {
		fmt.Fprintln(os.Stderr, "set PG_BIN to the bin directory of PostgreSQL 17")
		return 1
	}
	dir, err := os.MkdirTemp("", "fencing-check")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = os.RemoveAll(dir) }()

	port, err := freePort()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	data := filepath.Join(dir, "data")
	opts := fmt.Sprintf("-p %d -c listen_addresses=127.0.0.1 -c unix_socket_directories=", port)
	if err := tool(dir, bin, "initdb", "-D", data, "-U", "postgres", "-A", "trust", "--no-instructions"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := tool(dir, bin, "pg_ctl", "-D", data, "-l", filepath.Join(dir, "log"), "-o", opts, "-w", "start"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() {
		if err := tool(dir, bin, "pg_ctl", "-D", data, "-m", "immediate", "-w", "stop"); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
	}()

	dsn = fmt.Sprintf("host=127.0.0.1 port=%d user=postgres dbname=postgres sslmode=disable", port)
	if err := setup(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

func setup(ctx context.Context) error {
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close(ctx) }()
	var num int
	var fsync, syncCommit, walSync string
	if err := c.QueryRow(ctx, `SELECT current_setting('server_version_num')::int, version(),
		current_setting('fsync') , current_setting('synchronous_commit'), current_setting('wal_sync_method')`).
		Scan(&num, &version, &fsync, &syncCommit, &walSync); err != nil {
		return err
	}
	if num < 170000 || num >= 180000 {
		return fmt.Errorf("PostgreSQL 17 is needed, PG_BIN has %s", version)
	}
	fmt.Printf("%s\nfsync=%s synchronous_commit=%s wal_sync_method=%s\n", version, fsync, syncCommit, walSync)
	_, err = c.Exec(ctx, Schema)
	return err
}

// tool runs a PostgreSQL program. Its output goes to a file, not a pipe: the
// server inherits it and would keep a pipe open.
func tool(dir, bin, name string, args ...string) error {
	out, err := os.CreateTemp(dir, name)
	if err != nil {
		return err
	}
	defer func() { _ = out.Close() }()
	cmd := exec.Command(filepath.Join(bin, name), args...)
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Run(); err != nil {
		text, _ := os.ReadFile(out.Name())
		return fmt.Errorf("%s: %w\n%s", name, err, text)
	}
	return nil
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// connect opens a session that is closed with the test.
func connect(t *testing.T) *pgx.Conn {
	t.Helper()
	c, err := pgx.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

func exec1(t *testing.T, c *pgx.Conn, sql string, args ...any) {
	t.Helper()
	if _, err := c.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func queryInt(t *testing.T, c *pgx.Conn, sql string, args ...any) (v int64) {
	t.Helper()
	if err := c.QueryRow(context.Background(), sql, args...).Scan(&v); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return v
}

func sqlState(err error) string {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return pg.Code
	}
	return ""
}
