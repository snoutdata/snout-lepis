// pgx: CopyFrom sends its rows right after the COPY, and a pipeline asks for answers with a Flush.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var right, wrong int
var where = os.Args[2]

func check(name string, got, want any) {
	if reflect.DeepEqual(got, want) {
		right++
		return
	}
	wrong++
	fmt.Printf("WRONG %s pgx %s: %v, not %v\n", where, name, got, want)
}
func code(err error) string {
	var e *pgconn.PgError
	if errors.As(err, &e) {
		return e.Code
	}
	return fmt.Sprint(err)
}

func main() {
	ctx, stop := context.WithTimeout(context.Background(), 40*time.Second)
	defer stop()
	c, err := pgx.Connect(ctx, os.Args[1])
	if err != nil {
		fmt.Println("WRONG", where, "pgx connect:", err)
		os.Exit(1)
	}
	one := func(sql string, a ...any) any {
		var v any
		if err := c.QueryRow(ctx, sql, a...).Scan(&v); err != nil {
			return "error " + code(err)
		}
		return v
	}
	c.Exec(ctx, "delete from public.t")
	n, err := c.CopyFrom(ctx, pgx.Identifier{"public", "t"}, []string{"id", "v"}, pgx.CopyFromSlice(5000, func(i int) ([]any, error) {
		return []any{int64(i), strings.Repeat("x", 600)}, nil
	}))
	check("copy binary in", []any{n, err}, []any{int64(5000), error(nil)})
	check("its rows", one("select count(*) from public.t"), int64(5000))
	tag, err := c.PgConn().CopyFrom(ctx, strings.NewReader("9001\ta\n9002\tb\n"), "copy public.t from stdin")
	check("copy text in", []any{tag.RowsAffected(), err}, []any{int64(2), error(nil)})
	_, err = c.CopyFrom(ctx, pgx.Identifier{"public", "nothing"}, []string{"id"}, pgx.CopyFromRows([][]any{{1}, {2}}))
	check("a copy into no table", code(err), "42P01")
	_, err = c.PgConn().CopyFrom(ctx, strings.NewReader("1\ta\n2\tb\n"), "copy public.nothing from stdin")
	check("the same as text, its rows sent early", code(err), "42P01")
	check("after it", one("select 1::int8"), int64(1))
	_, err = c.PgConn().CopyFrom(ctx, io.MultiReader(strings.NewReader("9100\ta\n"), broken{}), "copy public.t from stdin")
	check("a copy that fails at the client", err != nil, true)
	check("leaves nothing", one("select count(*) from public.t where id = 9100"), int64(0))
	tx, _ := c.Begin(ctx)
	n, err = tx.CopyFrom(ctx, pgx.Identifier{"public", "t"}, []string{"id", "v"}, pgx.CopyFromRows([][]any{{int64(9200), "in tx"}, {int64(9201), "in tx"}}))
	check("copy in a transaction", []any{n, err}, []any{int64(2), error(nil)})
	tx.Rollback(ctx)
	check("rolled back", one("select count(*) from public.t where v = 'in tx'"), int64(0))
	// Read in parts by a cursor and left there, a statement let go, and the end. The transaction is on both servers.
	for _, how := range []string{"kept", "undone"} {
		tx, _ := c.Begin(ctx)
		for i := 1; i <= 8; i++ {
			if _, err := tx.Exec(ctx, "update public.t set v = $1 where id = $2", how, int64(i)); err != nil {
				check("a write before the end", code(err), nil)
			}
		}
		tx.Prepare(ctx, "gone", "select 1")
		rows, err := tx.Query(ctx, "select g from public.t, generate_series(1, 7) g where id = $1 order by g", int64(3))
		check("read in parts", []any{err, rows.Next()}, []any{error(nil), true})
		rows.Close()
		tx.Conn().Deallocate(ctx, "gone")
		if how == "kept" {
			err = tx.Commit(ctx)
		} else {
			err = tx.Rollback(ctx)
		}
		check("its end", code(err), "<nil>")
		check("what stands then", one("select v from public.t where id = 3"), "kept")
	}
	b := &pgx.Batch{}
	for i := 0; i < 20; i++ {
		b.Queue("select $1::int8 + 1", int64(i))
	}
	r := c.SendBatch(ctx, b)
	sum := int64(0)
	for i := 0; i < 20; i++ {
		var v int64
		r.QueryRow().Scan(&v)
		sum += v
	}
	check("a batch", []any{sum, r.Close()}, []any{int64(210), error(nil)})

	// Several Flushes before one Sync, the statements on rows of any server.
	p := c.PgConn().StartPipeline(ctx)
	p.SendPrepare("ins", "insert into public.t (id, v) values ($1, $2) returning id", nil)
	p.SendFlushRequest()
	p.Flush()
	res, err := p.GetResults()
	_, isDesc := res.(*pgconn.StatementDescription)
	check("prepared in a pipeline", []any{isDesc, err}, []any{true, error(nil)})
	read := func() string {
		res, err := p.GetResults()
		if err != nil {
			return "error " + code(err)
		}
		switch r := res.(type) {
		case *pgconn.ResultReader:
			got := r.Read()
			if got.Err != nil {
				return "error " + code(got.Err)
			}
			return string(got.Rows[0][0])
		case *pgconn.PipelineSync:
			return "sync"
		}
		return fmt.Sprintf("%T", res)
	}
	for _, id := range []string{"9301", "9302", "9303"} {
		p.SendQueryPrepared("ins", [][]byte{[]byte(id), []byte("piped")}, nil, nil)
		p.SendFlushRequest()
		p.Flush()
		check("a row before the sync", read(), id)
	}
	other, err := pgx.Connect(ctx, os.Args[1])
	if err != nil {
		fmt.Println("WRONG", where, "pgx connect:", err)
		os.Exit(1)
	}
	seen := func() (n int64) {
		other.QueryRow(ctx, "select count(*) from public.t where v = 'piped'").Scan(&n)
		return
	}
	check("another session sees none of it yet", seen(), int64(0))
	p.Sync()
	check("the sync", read(), "sync")
	check("now it sees all", seen(), int64(3))
	p.SendQueryPrepared("ins", [][]byte{[]byte("9304"), []byte("piped")}, nil, nil)
	p.SendFlushRequest()
	p.Flush()
	check("the next one", read(), "9304")
	p.SendQueryPrepared("ins", [][]byte{[]byte("9301"), []byte("again")}, nil, nil)
	p.SendFlushRequest()
	p.Flush()
	check("a key there already", read(), "error 23505")
	p.Sync()
	check("its sync", read(), "sync")
	check("undid the pipeline", seen(), int64(3))
	// In a transaction that failed, a Sync with nothing before it, and a statement closed.
	send := func(sql string) string {
		p.SendQueryParams(sql, nil, nil, nil, nil)
		p.Sync()
		said := "done"
		res, err := p.GetResults()
		if r, ok := res.(*pgconn.ResultReader); ok {
			err = r.Read().Err
		}
		if err != nil {
			said = "error " + code(err)
		}
		return said + ", " + read()
	}
	check("begin", send("begin"), "done, sync")
	check("a failure in a transaction", send("select 1 / 0"), "error 22012, sync")
	p.Sync()
	check("a sync of its own", read(), "sync")
	p.SendDeallocate("ins")
	p.Sync()
	_, err = p.GetResults()
	check("a statement closed", []any{code(err), read()}, []any{"<nil>", "sync"})
	check("still aborted", send("select 2"), "error 25P02, sync")
	check("rollback", send("rollback"), "done, sync")
	check("then a query", send("select 3"), "done, sync")
	// Through a cluster a flushed pipeline is a transaction block, which VACUUM cannot run in.
	p.SendQueryParams("vacuum public.t", nil, nil, nil, nil)
	p.SendFlushRequest()
	p.Flush()
	res, err = p.GetResults()
	if r, ok := res.(*pgconn.ResultReader); ok {
		err = r.Read().Err
	}
	want := "25001"
	if where == "plain" {
		want = "<nil>"
	}
	check("a vacuum before the sync", code(err), want)
	p.Sync()
	check("its sync", read(), "sync")
	p.Close()
	check("after all", one("select count(*) from public.t where id = 9301"), int64(1))
	fmt.Printf("%s pgx: %d right, %d wrong\n", where, right, wrong)
	if wrong > 0 || right < 38 {
		os.Exit(1)
	}
}

type broken struct{}

func (broken) Read([]byte) (int, error) { return 0, errors.New("the file ended early") }
