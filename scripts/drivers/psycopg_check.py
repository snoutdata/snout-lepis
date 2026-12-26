"""psycopg 3: its pipeline mode reads rows with a Flush, before the Sync that ends the pipeline."""
import sys
import psycopg

DSN, WHERE = sys.argv[1], sys.argv[2]
wrong = right = 0


def check(name, got, want):
    global wrong, right
    if got == want:
        right += 1
    else:
        wrong += 1
        print(f"WRONG {WHERE} psycopg {name}: {got!r}, not {want!r}", flush=True)


two = WHERE == "two-servers"
# At a rollback psycopg says DEALLOCATE ALL when it has prepared statements.
with psycopg.connect(DSN, prepare_threshold=0) as c:
    c.execute("select 1")
    said = "no error"
    try:
        c.rollback()
        c.execute("select 1")
    except psycopg.Error as err:
        said = err.sqlstate
    check("a rollback with prepared statements", said, "0A000" if two else "no error")
# A cursor left open, statements prepared and thrown out, and the end, also in a pipeline. The transaction is on both servers.
with psycopg.connect(DSN, prepare_threshold=None if two else 0) as c:
    c.prepared_max = 2
    c.execute("delete from public.t")
    for i in range(1, 9):
        c.execute("insert into public.t (id, v) values (%s, 'new')", (i,))
    c.commit()
    for how in ("kept", "undone"):
        for i in range(1, 9):
            c.execute("update public.t set v = %s where id = %s", (how, i))
        # A cluster refuses DECLARE CURSOR.
        if not two:
            part = c.cursor("part")
            part.execute("select g from public.t, generate_series(1, 7) g where id = %s order by g", (3,))
            check("read in parts", part.fetchmany(2), [(1,), (2,)])
        said = "no error"
        try:
            c.commit() if how == "kept" else c.rollback()
        except psycopg.Error as err:
            said = err.sqlstate
            c.rollback()
        check("its end", said, "no error")
        check("what stands then", c.execute("select v from public.t where id = 3").fetchone(), ("kept",))
        c.commit()
    said = "no error"
    try:
        with c.pipeline():
            for i in range(1, 9):
                c.execute("update public.t set v = 'piped' where id = %s returning v", (i,)).fetchone()
            c.commit()
    except psycopg.Error as err:
        said = err.sqlstate
        c.rollback()
    check("an end in a pipeline", said, "no error")
    check("and what stands", c.execute("select v from public.t where id = 3").fetchone(), ("piped",))
for auto in (True, False):
    how = "autocommit" if auto else "in transactions"
    with psycopg.connect(DSN, autocommit=auto, connect_timeout=10, options="-c statement_timeout=9s", prepare_threshold=None if two else 1) as c:
        c.execute("delete from public.t")
        c.commit()
        check(f"{how}: select", c.execute("select %s::int + 1", (1,)).fetchone(), (2,))
        with c.pipeline() as p:
            for i in range(1, 5):
                got = c.execute("insert into public.t (id, v) values (%s, %s) returning v", (i, f"v{i}")).fetchone()
                check(f"{how}: a row read inside the pipeline", got, (f"v{i}",))
            d = c.execute("select count(*) from public.t where id = %s", (2,))
            check(f"{how}: more after that", d.fetchone(), (1,))
            e = c.execute("update public.t set v = 'z' where id = 1 returning v")
        check(f"{how}: after the pipeline", e.fetchone(), ("z",))
        c.commit()
        # One Postgres takes everything up to the Sync as one transaction: an error undoes it all.
        said = "no error"
        try:
            with c.pipeline() as p:
                for i in range(10, 16):
                    c.execute("insert into public.t (id, v) values (%s, 'lost') returning id", (i,)).fetchone()
                c.execute("select * from public.nothing").fetchone()
        except psycopg.Error as err:
            said = err.sqlstate
        c.rollback()
        check(f"{how}: an error in a pipeline", said, "42P01")
        check(f"{how}: undoes all of it", c.execute("select count(*) from public.t where v = 'lost'").fetchone(), (0,))
        with c.pipeline() as p:
            c.execute("insert into public.t (id, v) values (20, 'kept') returning id").fetchone()
            p.sync()
            try:
                c.execute("select 1 / 0").fetchone()
            except psycopg.Error as err:
                said = err.sqlstate
            check(f"{how}: an error after a sync", said, "22012")
            if auto:
                p.sync()
                check("what was synced before stays", c.execute("select v from public.t where id = 20").fetchone(), ("kept",))
        c.rollback()
        # In a transaction that failed, a Sync with nothing before it: the pipeline's own end sends one.
        said, last = "no error", "no error"
        try:
            with c.transaction(force_rollback=True):
                with c.pipeline() as p:
                    c.execute("update public.t set v = 'lost' where id = 20")
                    try:
                        c.execute("select 1 / 0").fetchone()
                    except psycopg.Error as err:
                        said = err.sqlstate
                    p.sync()
                    p.sync()
        except psycopg.Error as err:
            last = err.sqlstate
        check(f"{how}: a failure in a transaction, then syncs", (said, last), ("22012", "no error"))
        check(f"{how}: then a query", c.execute("select v from public.t where id = 20").fetchone(), ("kept",) if auto else None)
        c.rollback()
        said = "no error"
        try:
            with c.pipeline():
                many = [c.execute("insert into public.t (id, v) values (%s, 'both') returning id", (i,)) for i in range(40, 50)]
                check(f"{how}: several statements before the first answer", [x.fetchone() for x in many], [(i,) for i in range(40, 50)])
        except psycopg.Error as err:
            said = err.sqlstate
        c.rollback()
        check(f"{how}: the same, refused or not", said, "0A000" if two else "no error")
        cur = c.cursor()
        for fmt in ("text", "binary"):
            with cur.copy(f"copy public.t (id, v) from stdin (format {fmt})") as copy:
                copy.set_types(["int8", "text"])
                for i in range(2000):
                    copy.write_row((i + (30000 if fmt == "text" else 60000), fmt))
            check(f"{how}: copy {fmt} in", cur.execute("select count(*) from public.t where v = %s", (fmt,)).fetchone(), (2000,))
        c.commit()
        try:
            with cur.copy("copy public.t (id, v) from stdin") as copy:
                copy.write_row((90000, "never"))
                raise ZeroDivisionError
        except ZeroDivisionError:
            pass
        c.rollback()
        check(f"{how}: a copy given up", cur.execute("select count(*) from public.t where v = 'never'").fetchone(), (0,))
        c.commit()
print(f"{WHERE} psycopg: {right} right, {wrong} wrong")
sys.exit(1 if wrong or right < (40 if two else 44) else 0)
