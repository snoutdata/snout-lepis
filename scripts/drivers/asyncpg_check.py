"""asyncpg: it prepares every statement with a Flush."""
import asyncio, io, sys
import asyncpg

DSN, WHERE = sys.argv[1], sys.argv[2]
wrong = right = 0


def check(name, got, want):
    global wrong, right
    if got == want:
        right += 1
    else:
        wrong += 1
        print(f"WRONG {WHERE} asyncpg {name}: {got!r}, not {want!r}", flush=True)


async def refused(f):
    try:
        await f
        return "no error"
    except asyncpg.PostgresError as e:
        return e.sqlstate


async def main():
    c = await asyncpg.connect(DSN, timeout=10, command_timeout=10)

    async def first(sql, *args):
        return (await c.fetch(sql, *args))[0][0]

    await c.execute("delete from public.t")
    check("select 1", await c.fetchval("select 1"), 1)
    check("a parameter", await c.fetchval("select $1::int + 1", 41), 42)
    check("an insert", await c.fetchval("insert into public.t (id, v) values ($1, $2) returning v", 1, "a"), "a")
    # One Sync for all its rows, which belong to several servers.
    many = refused(c.executemany("insert into public.t (id, v) values ($1, $2)", [(i, f"v{i}") for i in range(2, 30)]))
    check("executemany", await many, "0A000" if WHERE == "two-servers" else "no error")
    if WHERE == "two-servers":
        for i in range(2, 30):
            await c.execute("insert into public.t (id, v) values ($1, $2)", i, f"v{i}")
    check("its rows", await first("select count(*) from public.t"), 29)
    # fetchval asks for one row of the answer; of several servers' answer a cluster gives all or none.
    check("fetchval over all rows", await refused(c.fetchval("select count(*) from public.t")), "0A000" if WHERE == "two-servers" else "no error")
    check("rows of every server", [r[0] for r in await c.fetch("select id from public.t where id < 6 order by id")], [1, 2, 3, 4, 5])
    check("an error at prepare", await refused(c.fetch("select * from public.nothing")), "42P01")
    check("after it", await c.fetchval("select v from public.t where id = $1", 7), "v7")
    check("an error at execute", await refused(c.fetch("select 1 / $1::int", 0)), "22012")
    check("after that", await c.fetchval("select 1"), 1)
    async with c.transaction():
        check("in a transaction", await c.fetchval("update public.t set v = 'x' where id = 3 returning v"), "x")
        check("a cursor", [r[0] async for r in c.cursor("select v from public.t where id = 3", prefetch=1)], ["x"])
    try:
        async with c.transaction():
            await c.execute("update public.t set v = 'y' where id = 3")
            check("an error in a transaction", await refused(c.fetch("select * from public.nothing")), "42P01")
            check("then it is aborted", await refused(c.fetch("select 2")), "25P02")
            raise ZeroDivisionError
    except ZeroDivisionError:
        pass
    check("rolled back", await c.fetchval("select v from public.t where id = 3"), "x")
    await c.copy_records_to_table("t", schema_name="public", records=[(i, f"c{i}") for i in range(100, 3100)])
    check("copy binary in", await first("select count(*) from public.t where v like 'c%'"), 3000)
    await c.copy_to_table("t", schema_name="public", source=io.BytesIO(b"5000\ttext\n5001\ttoo\n"))
    check("copy text in", ",".join(r[0] for r in await c.fetch("select v from public.t where id >= 5000 order by id")), "text,too")
    out = io.BytesIO()
    await c.copy_from_query("select v from public.t where id = $1", 5000, output=out)
    check("copy out", out.getvalue(), b"text\n")
    # A schema change as a prepared statement, alone and in a transaction, and what was prepared before it.
    check("create table", await refused(c.fetch("create table public.made (id int primary key, v text)")), "no error")
    check("its first row", await c.fetchval("insert into public.made values (1, 'a') returning v"), "a")
    async with c.transaction():
        check("alter table", await refused(c.fetch("alter table public.made add column w int default 7")), "no error")
        check("the new column", await c.fetchval("select w from public.made where id = 1"), 7)
    check("drop table", await refused(c.fetch("drop table public.made")), "no error")
    check("vacuum", await refused(c.fetch("vacuum public.t")), "no error")
    # Outside a transaction a cluster refuses a temporary table: the next one may run in another session.
    async with c.transaction():
        await c.execute("create temp table mine (id int, v text) on commit drop")
        check("copy into a temporary table", await refused(c.copy_records_to_table("mine", records=[(1, "a"), (2, "b")])), "no error")
        check("its rows there", await c.fetchval("select count(*) from mine"), 2)
    await c.close()
    print(f"{WHERE} asyncpg: {right} right, {wrong} wrong")
    sys.exit(1 if wrong or right < 27 else 0)


asyncio.run(main())
