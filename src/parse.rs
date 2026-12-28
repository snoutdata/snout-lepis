//! The one way into the SQL parser. `parse` tells from a text how deep its tree can be, and gives one that is too
//! deep back as one that can't be read. Nothing else in this crate calls the parser (a test looks).

use std::ops::Range;

use pg_query::protobuf::Token;

use crate::rows::read_again;

/// The stack of the threads that parse (`main.rs`).
pub const STACK: usize = 8 << 20;

/// A text this short is parsed as it is.
pub const SHORT: usize = 8 * 1024;

/// A text longer than this is read in its turn.
pub const LONG: usize = 64 * 1024;

/// How many signs the scanner may read again in a text (`rows.rs`): about a tenth of a second's worth, and with how many
/// it is read in its turn.
const AGAIN: usize = 100_000_000;
const SLOW: usize = AGAIN / 20;

/// What is said of a text with more of them. It goes to no server: what it sets there wouldn't be known.
pub const ROW_TOO_LONG: &str = "a row of operator signs or comments is too long to read";

/// The most levels a longer one may have, counted as `depth` does. A tree of more than 100 nested messages can't be
/// read anyway (prost's limit), so this refuses nothing that could be.
const MOST: usize = 4096;

/// What Postgres says of a statement that is too deep for it, and its code.
pub const TOO_DEEP: &str = "stack depth limit exceeded";
pub const TOO_DEEP_CODE: &str = "54001";

/// `pg_query::parse`, except that a text that may be too deep is an error, as one that can't be read is: with one
/// server the statement goes there as it is, and Postgres answers.
pub fn parse(sql: &str) -> pg_query::Result<pg_query::ParseResult> {
	reading(sql, || {
		if sql.len() > SHORT && depth(sql)? > MOST {
			return Err(pg_query::Error::Parse(TOO_DEEP.to_string()));
		}
		pg_query::parse(sql)
	})
}

/// For tests: whether the body of a `DO` block of ours (`do $x$ … $x$`) is PL/pgSQL.
#[cfg(test)]
pub fn do_block(sql: &str) -> pg_query::Result<()> {
	let body = sql.strip_prefix("do ").expect("a DO block");
	pg_query::parse_plpgsql(&format!(
		"create function f() returns void language plpgsql as {body}"
	))
	.map(|_| ())
}

/// Whether reading the text takes so long that it waits its turn (`turns.rs`).
pub fn takes_long(sql: &str) -> bool {
	sql.len() > LONG || sql.len() > SHORT && read_again(sql, SLOW) > SLOW
}

/// Whether such a row is in the text: it is not read at all then, and may not run.
pub fn row_too_long(sql: &str) -> bool {
	sql.len() > SHORT && read_again(sql, AGAIN) > AGAIN
}

/// Whether a text wasn't read because it is too deep, here or for prost, and not because it is wrong.
pub fn too_deep(e: &pg_query::Error) -> bool {
	match e {
		pg_query::Error::Parse(m) => m == TOO_DEEP,
		pg_query::Error::Decode(e) => e.to_string().contains("recursion limit"),
		_ => false,
	}
}

/// What is open at one place of the text: the statement itself, a parenthesis or bracket, or a CASE.
#[derive(Default)]
struct Open {
	case: bool,
	/// The joins and set operations so far: each holds all before it, whatever commas stand between.
	chain: usize,
	/// The tokens since the last one that ends an expression, and the deepest that was closed among them.
	run: usize,
	inner: usize,
	/// The BETWEENs whose AND is still to come.
	between: usize,
	/// The deepest of the runs before, and of the statements before.
	best: usize,
	done: usize,
}

impl Open {
	fn next_run(&mut self) {
		self.best = self.best.max(self.run + self.inner);
		(self.run, self.inner, self.between) = (0, 0, 0);
	}

	/// The next statement: nothing goes on from the one before.
	fn next_statement(&mut self) {
		*self = Open {
			case: self.case,
			done: self.depth(),
			..Open::default()
		};
	}

	fn depth(&self) -> usize {
		self.done
			.max(self.chain + self.best.max(self.run + self.inner))
	}
}

/// Every token of `sql` with its place in it, without the comments, until `seen` says no; an error where the scanner has
/// one before that.
pub fn tokens(sql: &str, seen: impl FnMut(Token, Range<usize>) -> bool) -> pg_query::Result<()> {
	reading(sql, || crate::tokens::each(sql, seen))
}

/// Runs `read`, which scans `sql`, unless that would take too long.
fn reading<T>(sql: &str, read: impl FnOnce() -> pg_query::Result<T>) -> pg_query::Result<T> {
	debug_assert!(
		sql.len() <= LONG || crate::turns::may_read(),
		"a long text is read in its turn"
	);
	if row_too_long(sql) {
		return Err(pg_query::Error::Parse(ROW_TOO_LONG.to_string()));
	}
	read()
}

/// The most levels the tree of `sql` can have, never fewer than it has. Every token counts as a level, except that
/// what stands side by side in one list (between commas, ANDs, ORs, WHENs and semicolons) counts once. Of a text that is
/// too deep it says more than `MOST` and may not read it to its end: all that is open holds at least one level.
pub fn depth(sql: &str) -> pg_query::Result<usize> {
	let mut open = vec![Open::default()];
	// A keyword after a dot or AS is a name, and what comes after that one is not.
	let mut name_next = false;
	crate::tokens::each(sql, |token, _| {
		let name = name_next;
		name_next = !name && matches!(token, Token::Ascii46 | Token::As);
		let top = open.len() - 1;
		let here = &mut open[top];
		match token {
			Token::Ascii40 | Token::Ascii91 => {
				here.run += 1;
				open.push(Open::default());
			}
			// A CASE that was never ended in a parenthesis ends with it.
			Token::Ascii41 | Token::Ascii93 => {
				let mut inner = 0;
				while open.len() > 1 {
					let o = open.pop().expect("one is open");
					inner += o.depth();
					if !o.case {
						break;
					}
				}
				let here = open.last_mut().expect("the statement itself");
				here.inner = here.inner.max(inner);
			}
			Token::Case if !name => {
				here.run += 1;
				open.push(Open {
					case: true,
					..Open::default()
				});
			}
			Token::EndP if !name && here.case => {
				let inner = here.depth();
				open.pop();
				let here = open.last_mut().expect("the statement itself");
				here.inner = here.inner.max(inner);
			}
			Token::Ascii44 => here.next_run(),
			Token::Ascii59 => here.next_statement(),
			Token::And if !name && here.between > 0 => {
				here.between -= 1;
				here.run += 1;
			}
			Token::And | Token::Or | Token::When if !name => here.next_run(),
			Token::Union | Token::Intersect | Token::Except | Token::Join => {
				here.chain += 1;
				here.run += 1;
			}
			// It holds its lists, whatever commas stand in them.
			Token::Select => {
				here.chain += 2;
				here.run += 1;
			}
			Token::Between => {
				here.between += 1;
				here.run += 1;
			}
			_ => here.run += 1,
		}
		open.len() <= MOST + 1
	})?;
	Ok(open.iter().map(Open::depth).sum())
}

#[cfg(test)]
mod tests {
	use super::*;

	/// What opens, what stands inside, what closes.
	const NESTED: [(&str, &str, &str); 9] = [
		("f(1, ", "1", ")"),
		("(select 1, ", "1", ")"),
		("not (", "a", ")"),
		("case when 1 = 1 then 1 else ", "1", " end"),
		("case when 1 = 1 and 2 = 2 then ", "1", " end"),
		("a and (b or ", "c", ")"),
		("array[1, ", "1", "]"),
		("a in (1, ", "1", ")"),
		("(1, 2, ", "3", ")"),
	];

	fn deep(sql: &str) -> bool {
		parse(sql).is_err_and(|e| too_deep(&e))
	}

	#[test]
	fn nothing_else_calls_the_parser() {
		fn look(dir: &std::path::Path, out: &mut Vec<String>) {
			for f in std::fs::read_dir(dir).unwrap() {
				let p = f.unwrap().path();
				if p.is_dir() {
					look(&p, out);
				} else if p.extension().is_some_and(|e| e == "rs")
					&& !["parse.rs", "tokens.rs", "rows.rs"]
						.iter()
						.any(|own| p.ends_with(own))
				{
					let text = std::fs::read_to_string(&p).unwrap();
					let bare = [
						"parse",
						"scan",
						"normalize",
						"fingerprint",
						"parse_plpgsql",
						"truncate",
					];
					for f in bare
						.iter()
						.filter(|f| text.contains(&format!("pg_query::{f}(")))
					{
						out.push(format!("{} calls pg_query::{f}", p.display()));
					}
				}
			}
		}
		let mut out = Vec::new();
		look(
			&std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
			&mut out,
		);
		assert_eq!(out, Vec::<String>::new());
	}

	#[test]
	fn a_long_list_is_read_however_long_it_is() {
		let j = |p: &str, s: &str| vec![p; 20_000].join(s);
		for sql in [
			format!("select 1 where 1 in ({})", j("2", ",")),
			format!("select 1 where {}", j("a = 1", " or ")),
			format!("select 1 where {}", j("a between 1 and 2", " and ")),
			format!("insert into t values {}", j("(1, 'a + b', null)", ", ")),
			format!("select case a {} end", j("when 1 then 'a'", " ")),
			format!("select '{}'", j("1", "+")),
			format!("select $x${}$x$", j("1", "+")),
			format!("/* {} */ select 1", j("1", "+")),
			j("select 1", "; "),
			j("select 1 from a join b on true join c on true", "; "),
			j("select 1 union all select 2", ";\n"),
			format!(
				"create rule r as on insert to a do also ({})",
				j("select 1 from a join b on true", "; ")
			),
		] {
			assert!(depth(&sql).unwrap() < 30, "{}", &sql[..60]);
			assert!(parse(&sql).is_ok(), "{}", &sql[..60]);
		}
	}

	#[test]
	fn a_long_chain_is_too_deep_whatever_stands_in_it() {
		for (before, link, after) in [
			("select 1", "+1", ""),
			("select 1", " between 1 and 1 is null", ""),
			("select 1", " + a.or", ""),
			("select 1", " + a.end", ""),
			("select 1", " + a.case", ""),
			("select 1", " + case when 1 = 1 and 2 = 2 then 1 end", ""),
			("select 1", " + /* , */ 1", ""),
			("select 1", " + U&'\\002C'", ""),
			("select 1", " + $q$, and $q$", ""),
			("select 1, 2", " union all select 1, 2", ""),
			("select 1 as as", " union all select 1, 2 as as", ""),
			("select 1 from a", " join a on 1 = 1 and 2 = 2", ""),
			(
				"select 1 from a, b",
				" natural join c",
				" for update of a, b",
			),
			("select ", "+ -", "a"),
			("select ", "not ", "a"),
		] {
			let sql = format!("{before}{}{after}", link.repeat(20_000));
			assert!(depth(&sql).unwrap() > MOST, "{link}");
			assert!(deep(&sql), "{link}");
		}
	}

	#[test]
	fn nested_texts_are_counted_through() {
		for (open, middle, close) in NESTED {
			for n in [1, 3, 5_000, 20_000] {
				let sql = format!("select {}{middle}{}", open.repeat(n), close.repeat(n));
				assert!(depth(&sql).unwrap() >= n.min(MOST + 1), "{open} x {n}");
				if n > MOST {
					assert!(deep(&sql), "{open} x {n}");
				}
			}
		}
	}

	/// Rows that the scanner reads again and again, whatever they are made of, side by side or not.
	#[test]
	fn a_text_that_takes_long_to_scan_is_not_scanned() {
		let begun = std::time::Instant::now();
		let too_long = |sql: &str| {
			let said = |e: pg_query::Error| e.to_string().contains(ROW_TOO_LONG);
			parse(sql).is_err_and(said) && tokens(sql, |_, _| true).is_err_and(said)
		};
		let row = "+-".repeat(100_000);
		for sql in [
			format!("select {row}a"),
			format!("select {}1", "/**/".repeat(450_000)),
			format!("select 1 {}", "/*".repeat(900_000)),
			format!("select {}1", format!("{}1, ", "+".repeat(4000)).repeat(450)),
			format!("set role x; select '{row}', {row}a"),
			format!("select 1 /* {row} */ + {row}a"),
		] {
			assert!(too_long(&sql), "{}", &sql[..40]);
		}
		assert!(begun.elapsed().as_secs() < 5, "{:?}", begun.elapsed());
		for sql in [
			format!("select '{row}', 1"),
			format!("select 1 --{row}\n, 2"),
			format!("/*{row}*/ select 1"),
			// The library goes one call deeper for each, unless the compiler makes a loop of it, as in a release build.
			format!("select {}1", "/**/ ".repeat(3000)),
		] {
			assert!(depth(&sql).unwrap() < 20 && parse(&sql).is_ok());
		}
	}

	/// A text up to `SHORT` isn't counted: the most its rows can cost is a third of what a longer one may.
	#[test]
	fn a_short_text_is_not_counted() {
		let most = SHORT * (SHORT + 1) / 2;
		assert!(most < AGAIN / 2);
		let sql = |len: usize| "+".repeat(len);
		assert_eq!(read_again(&sql(SHORT), usize::MAX), most);
		assert!(!row_too_long(&sql(SHORT)) && !row_too_long(&sql(SHORT + 1)));
		assert!(row_too_long(&sql(15_000)));
		// It waits its turn before that, and so does one that is long alone.
		assert!(!takes_long(&sql(3000)) && takes_long(&sql(SHORT + 1)));
		assert!(!takes_long(&"a ".repeat(LONG / 2)) && takes_long(&"a ".repeat(LONG)));
	}

	/// Rows of anything, side by side in anything: what the count lets through is scanned soon.
	#[test]
	fn whatever_is_scanned_is_scanned_soon() {
		const SIGNS: [&str; 16] = [
			"+", "-", "+-", "/*", "*/", "/**/", "*", "/", "=", "<>", "@", "||", "/*/", "+/*",
			"*/+", "--",
		];
		const AROUND: [(&str, &str); 9] = [
			("", " "),
			("", "1, "),
			("'", "' "),
			("'", "\n"),
			("/*", "*/ "),
			("/* ", " */"),
			("--", "\n"),
			("$$", "$$ "),
			("\"", "\" "),
		];
		let mut next = crate::tokens::tests::numbers();
		let (mut scanned, mut refused) = (0, 0);
		for _ in 0..400 {
			let (before, after) = AROUND[next(AROUND.len())];
			let row: String = (0..=next(3)).map(|_| SIGNS[next(SIGNS.len())]).collect();
			let row = row.repeat([10, 100, 1000, 10_000][next(4)]);
			let one = format!("{before}{row}{after}");
			let sql = format!("select {}", one.repeat(1 + 400_000 / one.len()));
			let begun = std::time::Instant::now();
			match tokens(&sql, |_, _| true) {
				Err(e) if e.to_string().contains(ROW_TOO_LONG) => refused += 1,
				_ => scanned += 1,
			}
			let took = begun.elapsed();
			assert!(took.as_secs() < 3, "{took:?}: {}", &sql[..60]);
		}
		assert!(
			scanned > 100 && refused > 50,
			"{scanned} scanned, {refused} refused"
		);
	}

	#[test]
	fn a_text_that_cannot_be_told_apart_is_an_error() {
		assert!(parse(&format!("select '{}", "a,".repeat(9000))).is_err());
		assert!(!deep("select from from"));
		assert!(deep(&format!("select 1{}", "+1".repeat(150))));
		assert!(!deep("select 1+1+1"));
	}

	/// Random texts, each repeated until it is long, half of them nested: what the check lets through, the parser
	/// takes.
	#[test]
	fn whatever_is_let_through_fits_in_the_stack() {
		const WORDS: [&str; 55] = [
			"1",
			"a",
			"+",
			"-",
			"||",
			"::int",
			".",
			",",
			"and",
			"or",
			"not",
			"is null",
			"isnull",
			"between 1 and 1",
			"in (1, 2)",
			"case",
			"when",
			"then",
			"else",
			"end",
			"as",
			"as as",
			"a.or",
			"a.end",
			"a.case",
			"(a).and",
			"union all select 1, 2",
			"except select 1",
			"join a on 1 and 1",
			"cross join a",
			"f(1, 2)",
			"a[1, 2]",
			"collate a",
			"at time zone 'x'",
			"like 'x'",
			"escape 'y'",
			"= any (1)",
			"is distinct from 1",
			"(1)",
			"case a when 1 then 1 end",
			"/* , */",
			"'x'",
			"$q$,$q$",
			"+ 1",
			"|| 'a'",
			"over (order by 1, 2)",
			";",
			"select 1",
			"intersect select 1",
			"not between 1 and not a",
			"operator(pg_catalog.+) 1",
			"filter (where a, b)",
			"is not distinct from 1",
			"1 and",
			"1 case",
		];
		const AROUND: [(&str, &str); 7] = [
			("select 1 ", ""),
			("select ", " 1"),
			("select 1 from a ", ""),
			("select 1 where true ", ""),
			("select case when true then 1 ", " end"),
			("select f(1 ", ")"),
			("update t set a = 1 ", ""),
		];
		std::thread::Builder::new()
			// An unoptimised build needs more.
			.stack_size(if cfg!(debug_assertions) {
				4 * STACK
			} else {
				STACK
			})
			.spawn(|| {
				let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
				let mut next = |n: usize| {
					seed ^= seed << 13;
					seed ^= seed >> 7;
					seed ^= seed << 17;
					(seed >> 11) as usize % n
				};
				let (mut long, mut refused) = (0, 0);
				for _ in 0..20_000 {
					let (before, after) = AROUND[next(AROUND.len())];
					let link: Vec<&str> =
						(0..next(4) + 1).map(|_| WORDS[next(WORDS.len())]).collect();
					let link = link.join(" ") + " ";
					// Half of them close something for each time they open it, with random words inside.
					let (open, middle, close) = match next(2) {
						0 => ("", "", ""),
						_ => NESTED[next(NESTED.len())],
					};
					let text = |n: usize| {
						let (inside, closed) = (format!("{open}{link}").repeat(n), close.repeat(n));
						format!("{before}{inside}{middle}{closed}{after}")
					};
					// Only what is SQL to begin with.
					if [2, 3].iter().any(|n| pg_query::parse(&text(*n)).is_err()) {
						continue;
					}
					long += 1;
					refused += usize::from(deep(&text(
						60_000 / (open.len() + link.len() + close.len()),
					)));
				}
				assert!(
					long > 100 && refused > 50,
					"{long} long texts, {refused} refused"
				);
			})
			.unwrap()
			.join()
			.unwrap();
	}
}
