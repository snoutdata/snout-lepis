//! `quote_literal`: the literal reads back as its text.

use super::*;

#[test]
fn a_text_without_a_backslash_is_quoted_as_before() {
	assert_eq!(quote_literal("plain"), "'plain'");
	assert_eq!(quote_literal("it's"), "'it''s'");
	assert_eq!(quote_literal(""), "''");
}

#[test]
fn a_backslash_makes_an_escape_string_and_is_written_by_its_number() {
	assert_eq!(quote_literal("a\\b"), " E'a\\134b'");
	assert_eq!(quote_literal("\\'"), " E'\\134'''");
	assert_eq!(quote_literal("ends\\"), " E'ends\\134'");
	assert_eq!(quote_literal("a\\'b"), " E'a\\134''b'");
	// Postgres reads three digits at most, so one that follows in the text is the text's.
	assert_eq!(quote_literal("\\7"), " E'\\1347'");
	assert_eq!(quote_literal("\\134"), " E'\\134134'");
}

/// Read as Postgres reads an escape string and a plain one: the text back, every time.
#[test]
fn every_literal_reads_back_as_its_text() {
	fn read(lit: &str) -> String {
		let lit = lit.trim_start();
		let (escape, body) = match lit.strip_prefix('E') {
			Some(rest) => (true, rest),
			None => (false, lit),
		};
		let body = body
			.strip_prefix('\'')
			.and_then(|b| b.strip_suffix('\''))
			.expect("quoted");
		let (mut out, mut chars) = (String::new(), body.chars().peekable());
		while let Some(c) = chars.next() {
			match c {
				'\'' => {
					assert_eq!(
						chars.next(),
						Some('\''),
						"a lone quote ends the literal early: {lit}"
					);
					out.push('\'');
				}
				'\\' if escape => {
					let digits: String = chars.by_ref().take(3).collect();
					let code = u8::from_str_radix(&digits, 8).expect("three octal digits");
					out.push(code as char);
				}
				_ => out.push(c),
			}
		}
		out
	}
	for text in TEXTS {
		assert_eq!(read(&quote_literal(text)), text, "{text:?}");
	}
}

/// The literal reads back as its text, and each quote inside is one of a pair.
#[test]
fn the_quotes_inside_are_pairs_with_or_without_the_backslashes() {
	for text in TEXTS {
		let lit = quote_literal(text);
		assert!(!lit.contains("\\'") && !lit.contains("\\\\"), "{lit}");
		let bare = lit.trim_start().trim_start_matches('E').replace('\\', "");
		let inside = bare.strip_prefix('\'').and_then(|l| l.strip_suffix('\''));
		let inside = inside.expect("quoted").replace("''", "");
		assert!(!inside.contains('\''), "{text:?}: {lit}");
	}
}

/// Texts with quotes and backslashes in every place: each must read back as itself, here and on a real server (the
/// ignored test prints each one's hex and literal for that).
pub const TEXTS: [&str; 15] = [
	"",
	"a",
	"'",
	"''",
	"\\",
	"\\\\",
	"\\'",
	"'\\",
	"a\\b'c",
	"ends\\",
	"a\\'b, c",
	"cp %p /arch/%f\\' && test ! -f \\",
	"\\7\\134",
	"\u{c3}\\'\u{3042}\\\\'",
	"C:\\new\\table's",
];

#[test]
#[ignore = "prints the literals for a run against a real server"]
fn print_literals() {
	for t in TEXTS {
		let hex: String = t.bytes().map(|b| format!("{b:02x}")).collect();
		println!("LIT\t{hex}\t{}", quote_literal(t));
	}
}
