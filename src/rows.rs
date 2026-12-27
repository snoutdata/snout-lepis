//! What a text's rows of signs cost Postgres's scanner, before it reads them.
//!
//! The scanner takes a row of operator signs whole to see where a comment begins in it, and gives back what is not the
//! token. So it reads the rest of the row again from every token in it, and from every `/*` inside a comment: the time
//! grows with the square of the row (`++++`, `/**//**/`, `/*/*/*`). This goes over the text once and adds that up.
//!
//! To know what stands in a string, where a row costs nothing, it reads strings, quoted names and comments as the
//! parser library's scanner does. Nothing but the sum comes of it.

/// A row up to this long isn't counted: it is read again a few times at most.
const SHORT: usize = 64;

/// How many signs the scanner reads again in `sql`. It stops where they are more than `most`.
pub fn read_again(sql: &str, most: usize) -> usize {
	let long = |row: &[u8]| row.len() > SHORT && sign(row[0]);
	if !(sql.as_bytes())
		.chunk_by(|a, b| sign(*a) == sign(*b))
		.any(long)
	{
		return 0;
	}
	let mut rows = Rows {
		text: sql.as_bytes(),
		row: 0..0,
		again: 0,
		most,
	};
	rows.walk(|_, _| ());
	rows.again
}

/// What `walk` finds outside of strings and names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum What {
	Sign,
	Comment,
}

struct Rows<'a> {
	text: &'a [u8],
	/// The row of signs last looked at.
	row: std::ops::Range<usize>,
	again: usize,
	most: usize,
}

impl Rows<'_> {
	fn is(&self, n: usize, c: u8) -> bool {
		self.text.get(n) == Some(&c)
	}

	/// The scanner begins something at the sign at `at`, and reads to the end of its row.
	fn from(&mut self, at: usize) {
		if at >= self.row.end {
			self.row = at..run(self.text, at, sign);
		}
		if self.row.len() > SHORT {
			self.again += self.row.end - at;
		}
	}

	/// Through the text, with every comment and every sign of an operator told to `seen`. What never ends holds the
	/// rest of the text.
	fn walk(&mut self, mut seen: impl FnMut(What, std::ops::Range<usize>)) {
		let text = self.text;
		let mut at = 0;
		while let Some(&c) = text.get(at)
			&& self.again <= self.most
		{
			let end = match c {
				b'-' if self.is(at + 1, b'-') => {
					self.from(at);
					let end = find(text, at, |c| matches!(c, b'\n' | b'\r')).unwrap_or(text.len());
					seen(What::Comment, at..end);
					Some(end)
				}
				b'/' if self.is(at + 1, b'*') => {
					let end = self.comment(at);
					if let Some(end) = end {
						seen(What::Comment, at..end);
					}
					end
				}
				// As if each sign were a token: one of so many signs is an error to the scanner.
				_ if sign(c) => {
					self.from(at);
					seen(What::Sign, at..at + 1);
					Some(at + 1)
				}
				// Two quotes in a string end it here and begin the next one, which comes to the same.
				b'\'' => find(text, at + 1, |c| c == b'\'').map(|n| n + 1),
				b'"' => find(text, at + 1, |c| c == b'"').map(|n| n + 1),
				// A parameter ends with its number, whatever follows: `$1E'…'` has a string behind it.
				b'$' if text.get(at + 1).is_some_and(u8::is_ascii_digit) => {
					Some(run(text, at + 1, |c| c.is_ascii_digit()))
				}
				b'$' => dollar(text, at),
				b'0'..=b'9' => Some(run(text, at, |c| word(c) || c.is_ascii_digit())),
				_ if word(c) => {
					let end = run(text, at, |c| word(c) || c.is_ascii_digit() || c == b'$');
					if end == at + 1 && matches!(c, b'e' | b'E') && self.is(end, b'\'') {
						escaped(text, end + 1)
					} else {
						Some(end)
					}
				}
				_ => Some(at + 1),
			};
			let Some(end) = end else { return };
			at = end;
		}
	}

	/// The end of the comment that begins at `at`, with those inside it.
	fn comment(&mut self, at: usize) -> Option<usize> {
		self.from(at);
		let (mut at, mut open) = (at + 2, 1);
		while open > 0 && self.again <= self.most {
			at += match self.text.get(at..at + 2)? {
				b"/*" => {
					self.from(at);
					open += 1;
					2
				}
				b"*/" => {
					open -= 1;
					2
				}
				_ => 1,
			};
		}
		Some(at)
	}
}

fn sign(c: u8) -> bool {
	matches!(
		c,
		b'~' | b'!'
			| b'@' | b'#'
			| b'^' | b'&'
			| b'|' | b'`'
			| b'?' | b'+'
			| b'-' | b'*'
			| b'/' | b'%'
			| b'<' | b'>'
			| b'='
	)
}

/// What a name can begin with.
fn word(c: u8) -> bool {
	c.is_ascii_alphabetic() || c == b'_' || !c.is_ascii()
}

/// The first place from `at` on with such a byte.
fn find(text: &[u8], at: usize, is: impl Fn(u8) -> bool) -> Option<usize> {
	(at..text.len()).find(|&n| is(text[n]))
}

/// The end of the run of such bytes at `at`.
fn run(text: &[u8], at: usize, is: impl Fn(u8) -> bool) -> usize {
	find(text, at, |c| !is(c)).unwrap_or(text.len())
}

/// The end of the string of `$tag$` that begins at `at`, or of the sign alone when none does.
fn dollar(text: &[u8], at: usize) -> Option<usize> {
	let tag = match text.get(at + 1) {
		Some(&c) if word(c) => run(text, at + 1, |c| word(c) || c.is_ascii_digit()),
		_ => at + 1,
	};
	if text.get(tag) != Some(&b'$') {
		return Some(at + 1);
	}
	let tag = &text[at..=tag];
	let mut from = at + tag.len();
	loop {
		let n = find(text, from, |c| c == b'$')?;
		if text[n..].starts_with(tag) {
			return Some(n + tag.len());
		}
		from = n + 1;
	}
}

/// The end of a string with backslashes, from behind its quote on. On another line it goes on, as one with them.
fn escaped(text: &[u8], mut at: usize) -> Option<usize> {
	loop {
		match text.get(at)? {
			b'\\' => at += 2,
			b'\'' if text.get(at + 1) == Some(&b'\'') => at += 2,
			b'\'' => {
				let next = run(text, at + 1, |c| {
					matches!(c, b' ' | b'\t' | b'\n' | b'\r' | b'\x0b' | b'\x0c')
				});
				let line = text[at..next].iter().any(|c| matches!(c, b'\n' | b'\r'));
				if !line || text.get(next) != Some(&b'\'') {
					return Some(at + 1);
				}
				at = next + 1;
			}
			_ => at += 1,
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::tokens::tests::{PARTS, numbers};
	use pg_query::protobuf::Token;

	type Found = Vec<(What, usize)>;

	/// The signs and comments the scanner finds, and the signs that belong to something else than an operator (`:=`,
	/// `U&'…'`, `1e+5`), which may be counted and needn't. None where it has an error.
	fn scanned(sql: &str) -> Option<(Found, Vec<usize>)> {
		let place = |n: i32| usize::try_from(n).unwrap();
		let (mut out, mut either) = (Vec::new(), Vec::new());
		for t in pg_query::scan(sql).ok()?.tokens {
			let (from, to) = (place(t.start), place(t.end));
			match Token::try_from(t.token).unwrap_or(Token::Nul) {
				Token::SqlComment | Token::CComment => out.push((What::Comment, from)),
				Token::ColonEquals | Token::Usconst | Token::Uident => either.push(from + 1),
				Token::Fconst => either.extend(from..to),
				_ if sign(sql.as_bytes()[from]) => {
					out.extend((from..to).map(|n| (What::Sign, n)));
				}
				_ => {}
			}
		}
		Some((out, either))
	}

	fn walked(sql: &str) -> Found {
		let mut out = Vec::new();
		let mut rows = Rows {
			text: sql.as_bytes(),
			row: 0..0,
			again: 0,
			most: usize::MAX,
		};
		rows.walk(|what, at| out.push((what, at.start)));
		out
	}

	fn same(sql: &str) -> bool {
		let Some((want, either)) = scanned(sql) else {
			return false;
		};
		let mut got = walked(sql);
		got.retain(|(what, at)| *what == What::Comment || !either.contains(at));
		assert_eq!(got, want, "{sql:?}");
		true
	}

	#[test]
	fn signs_and_comments_are_where_the_scanner_has_them() {
		let mut next = numbers();
		let mut read = 0;
		for _ in 0..60_000 {
			let sql: String = (0..=next(14)).map(|_| PARTS[next(PARTS.len())]).collect();
			read += usize::from(same(&sql));
		}
		let signs: Vec<char> = "'\"$$-+/*\\@.:;,()eEuUnNxXbB&019_ \n\raé".chars().collect();
		for _ in 0..100_000 {
			let sql: String = (0..=next(18)).map(|_| signs[next(signs.len())]).collect();
			read += usize::from(same(&sql));
		}
		assert!(read > 30_000, "{read} read");
		assert!(same("select $1E'\\'' + 1") && same("select $12$b$+$b$ + 1"));
		for a in PARTS {
			for b in PARTS {
				for c in ["", "x", "'", "/**/", "\n'\\'+'"] {
					same(&format!("{a}{b}{c}"));
				}
			}
		}
	}

	#[test]
	fn a_row_costs_the_rest_of_it_from_every_token() {
		const N: usize = 1000;
		let half = N * (N + 1) / 2;
		let again = |sql: &str| read_again(sql, usize::MAX);
		assert_eq!(again(&format!("select {}1", "+".repeat(N))), half);
		assert_eq!(again(&format!("select {}1", "/**/".repeat(N))), 4 * half);
		assert_eq!(again(&format!("select {}", "/*".repeat(N))), 2 * half);
		assert_eq!(
			again(&format!("select 1 /* {} */", "/*".repeat(N))),
			2 * half
		);
		// It stops there.
		assert!(read_again(&format!("select {}1", "+".repeat(N)), 5000) < 5000 + 2 * N);
	}

	/// Drawings in comments and strings, and banners however long.
	#[test]
	fn what_people_write_costs_nothing() {
		let line = format!("+{}+\n", "-----+".repeat(40));
		let table = format!("{line}| a | b |\n{line}").repeat(2000);
		let stars = "*".repeat(400_000);
		let dashes = "-".repeat(400_000);
		let equals = "=".repeat(400_000);
		let signs = "+/*".repeat(100_000);
		for sql in [
			format!("select '{table}'"),
			format!("select $a${table}$a$, E'\\'{table}'"),
			format!("/* {table} */ select 1"),
			format!("--{}\nselect 1", line.repeat(3000).replace('\n', "\n--")),
			format!("/{stars}/ select 1"),
			format!("/{stars}\n * {equals}\n {stars}/ select 1"),
			format!("{dashes}\n-- a\n{dashes}\nselect 1"),
			format!("select '{signs}', \"{signs}\", $${signs}$$, E'\\'{signs}' --{signs}"),
			"select a||b->>'c' <> d /* e */ + -f;\n".repeat(20_000),
		] {
			let again = read_again(&sql, usize::MAX);
			assert!(
				again <= sql.len(),
				"{again} of {}: {}",
				sql.len(),
				&sql[..50]
			);
		}
	}
}
