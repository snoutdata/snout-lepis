//! The tokens of a text, one after the other, without a list of them all: such a list takes thirty times the text.
//! The parser library's scanner reads it, in slices that overlap; nothing here knows what a string or a comment is.
//!
//! What a slice says of its last token is not used: the next slice begins with it. Every other token is what it is in
//! the whole text, because the scanner had seen what ends it. It looks further than one token in two places only: `$tag`
//! is two tokens until its second `$` is there, so then the last two are not used; and in a row of operator signs (`U&`
//! before its quote is one too) no slice ends. A comment is a token like the others here, though no caller sees it.
//!
//! It is Postgres's scanner but for one thing: a string that goes on behind a comment is two strings here.

use std::ops::Range;

use pg_query::protobuf::Token;

/// How long a slice is, unless a string or a comment in it goes on for longer.
const SLICE: usize = 16 * 1024;

/// Every token of `sql` with its place in it, without the comments, until `seen` says no. An error where the scanner has
/// one, after the tokens before it.
pub fn each(sql: &str, seen: impl FnMut(Token, Range<usize>) -> bool) -> pg_query::Result<()> {
	in_slices(sql, SLICE, seen)
}

fn in_slices(
	sql: &str,
	least: usize,
	mut seen: impl FnMut(Token, Range<usize>) -> bool,
) -> pg_query::Result<()> {
	let (mut from, mut size) = (0, least);
	// What ends the string or comment that was open at the end of the slice before.
	let mut open: Option<&str> = None;
	loop {
		let to = end(
			sql,
			open.map_or(from + size, |o| behind(sql, from + size, o)),
		);
		let last = to == sql.len();
		let scanned = match pg_query::scan(&sql[from..to]) {
			Ok(s) => s,
			Err(pg_query::Error::Scan(m)) if last => return Err(pg_query::Error::Parse(m)),
			Err(e) if last => return Err(e),
			// What is open at the end of the slice may be closed behind it.
			Err(e) => {
				size = (to - from) + (to - from) / 2 + 1;
				open = closes(&e.to_string());
				continue;
			}
		};
		let tokens = &scanned.tokens;
		let place = |n: i32| from + usize::try_from(n).unwrap_or(0);
		let sure = match tokens.as_slice() {
			all if last => all.len(),
			[.., dollar, _] if dollar.token == Token::Ascii36 as i32 => tokens.len() - 2,
			all => all.len().saturating_sub(1),
		};
		for t in &tokens[..sure] {
			let token = Token::try_from(t.token).unwrap_or(Token::Nul);
			if !matches!(token, Token::SqlComment | Token::CComment)
				&& !seen(token, place(t.start)..place(t.end))
			{
				return Ok(());
			}
		}
		if last {
			return Ok(());
		}
		open = None;
		from = tokens.get(sure).map_or(from, |t| place(t.start));
		size = if sure == 0 {
			size + size / 2 + 1
		} else {
			least
		};
	}
}

/// What closes the thing that the scanner found open. A wrong guess costs time and nothing else: where a slice ends
/// changes no token.
fn closes(error: &str) -> Option<&'static str> {
	let open = error.split_once("unterminated ")?.1;
	Some(if open.starts_with("/*") {
		"*/"
	} else if open.starts_with("dollar") {
		"$"
	} else if open.starts_with("quoted identifier") {
		"\""
	} else {
		"'"
	})
}

/// A place behind the next `close` from `at` on, with what follows it up to the next string.
fn behind(sql: &str, at: usize, close: &str) -> usize {
	const NEAR: usize = 64;
	let at = (at..sql.len()).find(|&n| sql.is_char_boundary(n));
	let Some((at, n)) = at.and_then(|at| Some((at, sql[at..].find(close)?))) else {
		return sql.len();
	};
	let closed = at + n + close.len();
	let next = (sql.as_bytes()[closed..].iter().take(NEAR))
		.take_while(|b| !matches!(b, b'\'' | b'"' | b'$'));
	closed + next.count()
}

/// The first place from `at` on where a slice may end: between two characters, and not after an operator sign.
fn end(sql: &str, at: usize) -> usize {
	let sign = |b: u8| b"~!@#^&|`?+-*/%<>=".contains(&b);
	(at..sql.len())
		.find(|&n| sql.is_char_boundary(n) && !sign(sql.as_bytes()[n - 1]))
		.unwrap_or(sql.len())
}

#[cfg(test)]
pub(crate) mod tests {
	use super::*;

	type Seen = (Vec<(Token, Range<usize>)>, Option<String>);

	/// The scanner's own list, or its error.
	fn whole(sql: &str) -> Seen {
		let place = |n: i32| usize::try_from(n).unwrap();
		match pg_query::scan(sql) {
			Ok(s) => (
				(s.tokens.iter())
					.map(|t| {
						let token = Token::try_from(t.token).unwrap_or(Token::Nul);
						(token, place(t.start)..place(t.end))
					})
					.filter(|(t, _)| !matches!(t, Token::SqlComment | Token::CComment))
					.collect(),
				None,
			),
			Err(pg_query::Error::Scan(m)) => (Vec::new(), Some(m)),
			Err(e) => panic!("{e}"),
		}
	}

	fn sliced(sql: &str, least: usize) -> Seen {
		let mut all = Vec::new();
		match in_slices(sql, least, |t, at| {
			all.push((t, at));
			true
		}) {
			Ok(()) => (all, None),
			Err(pg_query::Error::Parse(m)) => (Vec::new(), Some(m)),
			Err(e) => panic!("{e}"),
		}
	}

	/// What begins, ends or holds something, whole and in parts.
	pub(crate) const PARTS: [&str; 80] = [
		"select",
		" ",
		"\n",
		"  \t",
		"\r",
		",",
		";",
		"(",
		")",
		"[",
		"]",
		".",
		"..",
		":",
		"::int",
		":=",
		"=>",
		"1",
		"1.5",
		".5",
		"1.",
		"1..2",
		"1e5",
		"1e+5",
		"1E-5",
		"1e",
		"0xff",
		"0x",
		"1_000",
		"e",
		"E",
		"u",
		"U&",
		"n",
		"N",
		"+",
		"-",
		"*",
		"/",
		"<",
		">=",
		"<>",
		"||",
		"@",
		"a",
		"a$b",
		"é",
		"\"",
		"\"a;\"\"b\"",
		"'",
		"''",
		"'s'",
		"'a\\'",
		"E'\\''",
		"e'a''\\'c'",
		"E'\\\\'",
		"U&'d\\0061'",
		"U&\"d\\0061\"",
		"b'101'",
		"x'1f'",
		"$",
		"$1",
		"$$",
		"$a$",
		"$a",
		"$é$ x $é$",
		"--",
		"-- c ' ; \n",
		"/*",
		"*/",
		"/* a /* ' */ b */",
		"\\",
		"?",
		"+-+-@",
		"%",
		"--\n",
		"--1\r\n",
		"€",
		"😀",
		"uescape '!'",
	];

	/// The same rows of numbers in every run.
	pub(crate) fn numbers() -> impl FnMut(usize) -> usize {
		let mut state = 0x2545_f491_4f6c_dd1d_u64;
		move |n| {
			state ^= state << 13;
			state ^= state >> 7;
			state ^= state << 17;
			usize::try_from(state % n as u64).unwrap()
		}
	}

	#[test]
	fn slices_have_the_tokens_of_the_whole_text() {
		let mut next = numbers();
		let (mut read, mut refused) = (0, 0);
		for _ in 0..40_000 {
			let sql: String = (0..=next(14)).map(|_| PARTS[next(PARTS.len())]).collect();
			let want = whole(&sql);
			for least in [1, 2, 5] {
				assert_eq!(sliced(&sql, least), want, "{sql:?} in slices of {least}");
			}
			*(if want.1.is_none() {
				&mut read
			} else {
				&mut refused
			}) += 1;
		}
		assert!(
			read > 8_000 && refused > 8_000,
			"{read} read, {refused} refused"
		);
	}

	#[test]
	fn any_signs_side_by_side() {
		let signs: Vec<char> = "'\"$$-+/*\\@.:;,()eEuUnNxXbB&019_ \n\raé".chars().collect();
		let mut next = numbers();
		for _ in 0..60_000 {
			let sql: String = (0..=next(18)).map(|_| signs[next(signs.len())]).collect();
			let least = 1 + next(6);
			assert_eq!(
				sliced(&sql, least),
				whole(&sql),
				"{sql:?} in slices of {least}"
			);
		}
	}

	#[test]
	fn every_two_parts_side_by_side_wherever_they_are_cut() {
		for a in PARTS {
			for b in PARTS {
				for c in ["", "x", "'"] {
					let sql = format!("{a}{b}{c}");
					let want = whole(&sql);
					for least in 1..=sql.len() {
						assert_eq!(sliced(&sql, least), want, "{sql:?} in slices of {least}");
					}
				}
			}
		}
	}

	#[test]
	fn a_string_goes_on_behind_comments() {
		for open in ["", "E", "e", "U&", "B", "X", "N"] {
			for comments in 0..=5 {
				for ends in ["\n", " \n ", "\r\n"] {
					let between: String = (0..comments).map(|n| format!("--{n}{ends}")).collect();
					for (one, two) in [("a", "b\\"), ("1", "0"), ("a", "€😀")] {
						let sql = format!(
							"select {open}'{one}'{ends}{between}'{two}'; set role x; --'\n, 2"
						);
						let want = whole(&sql);
						for least in 1..=sql.len() {
							assert_eq!(sliced(&sql, least), want, "{sql:?} in slices of {least}");
						}
					}
				}
			}
		}
	}

	/// `cargo test --release … -- --ignored --nocapture`: what very long values cost beside one plain scan.
	#[test]
	#[ignore = "prints times"]
	fn long_values_in_time() {
		const LONG: usize = 30_000_000;
		let parts = "'a'\n--\n";
		for (what, sql) in [
			("one string", format!("select '{}', 1", "x".repeat(LONG))),
			(
				"one comment",
				format!("select 1 /* {} */, 1", "x".repeat(LONG)),
			),
			(
				"a string in parts",
				format!("select {}, 1", parts.repeat(LONG / parts.len())),
			),
			(
				"values of 1 MB",
				format!(
					"select {}1",
					format!("'{}',", "x".repeat(1_000_000)).repeat(LONG / 1_000_000)
				),
			),
			(
				"one string with quotes",
				format!("select '{}', 1", "{''a'':1} ".repeat(LONG / 10)),
			),
			(
				"small values",
				format!("select {}1", "'a', ".repeat(LONG / 50)),
			),
		] {
			let from = std::time::Instant::now();
			let want = whole(&sql);
			let plain = from.elapsed();
			let from = std::time::Instant::now();
			let mut n = 0;
			each(&sql, |_, _| {
				n += 1;
				true
			})
			.unwrap();
			println!(
				"{what}, {} MB: plain {plain:?}, in slices {:?}",
				sql.len() / 1_000_000,
				from.elapsed()
			);
			assert_eq!(n, want.0.len());
		}
	}

	#[test]
	fn no_more_is_read_when_no_more_is_wanted() {
		// What stands behind is never scanned: it would be an error.
		let sql = format!("{} '", "a ".repeat(SLICE));
		let mut n = 0;
		let read = each(&sql, |_, _| {
			n += 1;
			n < 10
		});
		assert!(read.is_ok() && n == 10);
		assert!(each(&sql, |_, _| true).is_err());
	}

	#[test]
	fn a_long_text_is_the_same_in_slices() {
		for one in [
			"(select * from ",
			"+1",
			"::int",
			" + 1",
			"(1, 'a b'), ",
			"a or ",
			"/* ; */ x ",
			"-- x\n",
			"not ",
			"||'a'",
			"'a'\n",
			"$$;$$ ",
			"\"a b\".",
		] {
			let sql = one.repeat(3 * SLICE / one.len());
			assert!(sliced(&sql, SLICE) == whole(&sql), "{one}");
		}
		let value = "x".repeat(5 * SLICE);
		for sql in [
			format!("insert into t values (1, '{value}'), (2, 'a');"),
			format!("select $a${value}$a$, 1 /* {value} */ + 2"),
			format!("select '{value}"),
			"''".repeat(SLICE),
		] {
			assert!(sliced(&sql, SLICE) == whole(&sql), "{}", &sql[..40]);
		}
	}
}
