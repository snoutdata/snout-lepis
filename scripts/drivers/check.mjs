// node-postgres: plain, parameterised and named statements, a cursor, and COPY as a stream.
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import pg from 'pg';
import copy from 'pg-copy-streams';
import Cursor from 'pg-cursor';

const [, , dsn, where] = process.argv;
let right = 0, wrong = 0;
const check = (name, got, want) => {
	if (JSON.stringify(got) === JSON.stringify(want)) { right++; return; }
	wrong++;
	console.log(`WRONG ${where} pg ${name}: ${JSON.stringify(got)}, not ${JSON.stringify(want)}`);
};
const c = new pg.Client({ connectionString: dsn, query_timeout: 10000 });
await c.connect();
const q = async (...a) => { try { return Object.values((await c.query(...a)).rows[0] ?? {})[0]; } catch (e) { return 'error ' + (e.code ?? e.message); } };
await c.query('delete from public.t');
check('simple', await q('select 1 as x'), 1);
check('a parameter', await q('select $1::int + 1 as x', [1]), 2);
for (const i of [1, 2]) check('a named statement', await q({ name: 'n', text: 'select $1::int + 10 as x', values: [i] }), 10 + i);
check('an error', await q('select * from public.nothing where id = $1', [1]), 'error 42P01');
check('after it', await q('select 1 as x'), 1);
await pipeline(Readable.from(Array.from({ length: 3000 }, (_, i) => `${i}\trow ${i}\n`)), c.query(copy.from('copy public.t from stdin'))).catch((e) => console.log(`WRONG ${where} pg copy in: ${e.message}`));
check('copy in', Number(await q('select count(*) as n from public.t')), 3000);
let out = '';
for await (const b of c.query(copy.to('copy (select v from public.t where id = 7) to stdout'))) out += b;
check('copy out', out, 'row 7\n');
await c.query('begin');
const cur = c.query(new Cursor('select id::int as id from public.t where id = $1', [8]));
check('a cursor', await cur.read(10), [{ id: 8 }]);
await cur.close();
await c.query('commit');
// Read in parts, and the end queued behind its close. The transaction is on both servers.
for (const how of ['kept', 'undone']) {
	await c.query('begin');
	for (const i of [1, 2, 3, 4, 5, 6, 7, 8]) await c.query({ name: 'u', text: 'update public.t set v = $1 where id = $2', values: [how, i] });
	const part = c.query(new Cursor('select g from public.t, generate_series(1, 7) g where id = $1 order by g', [3]));
	check('read in parts', await part.read(2), [{ g: 1 }, { g: 2 }]);
	const closed = part.close();
	check('its end', await q(how === 'kept' ? { name: 'end', text: 'commit' } : 'rollback'), undefined);
	await closed;
	check('what stands then', await q('select v from public.t where id = $1', [3]), 'kept');
}
check('at the end', await q('select v from public.t where id = $1', [9]), 'row 9');
await c.end();
console.log(`${where} pg: ${right} right, ${wrong} wrong`);
process.exit(wrong || right < 16 ? 1 : 0);
