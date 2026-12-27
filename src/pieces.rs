//! A text Lepis can't read as a whole, statement by statement. It goes to its server as it is, whole and unchanged; this
//! is for what the session and the transaction keep of it: its SETs, its BEGIN and COMMIT, as if each had come alone.

use std::ops::Range;

use pg_query::protobuf::Token;

use crate::analyze;
use crate::catalog::Catalog;
use crate::route::{AnalyzeError, Facts, Kind, Statement};

/// The statements of an analysed text, also of one that could not be read as a whole.
pub fn known(a: &Result<Vec<Statement>, AnalyzeError>) -> &[Statement] {
	match a {
		Ok(all) | Err(AnalyzeError::Syntax(_, all)) => all,
		Err(AnalyzeError::Unsupported(_)) => &[],
	}
}

/// The statements of `sql`, which can't be read as a whole. Those that may set something or begin or end a transaction
/// are read alone; the others only count. None at all when Postgres's scanner can't take it apart: no server runs it.
pub(crate) fn pieces(sql: &str, catalog: &Catalog, search_path: &[String]) -> Vec<Statement> {
	let all = cut(sql);
	let alone = all.len() == 1;
	(all.into_iter())
		.map(|(at, first)| {
			let read = (!alone && tells(first))
				.then(|| analyze::read(sql.get(at)?, catalog, search_path).ok())
				.flatten();
			match read {
				Some(mut one) if one.len() == 1 => one.remove(0),
				_ => UNTOLD,
			}
		})
		.collect()
}

/// Whether a statement that begins with this word may be one of the transaction's or the session's settings.
fn tells(first: Token) -> bool {
	use Token as T;
	matches!(
		first,
		T::Set
			| T::Reset
			| T::Discard
			| T::BeginP
			| T::Start
			| T::Commit
			| T::EndP | T::Rollback
			| T::AbortP
			| T::Savepoint
			| T::Release
			| T::Prepare
	)
}

const UNTOLD: Statement = Statement {
	sql: String::new(),
	facts: Facts {
		kind: Kind::Other,
		tables: Vec::new(),
		key_joins: Vec::new(),
		assigns_key: false,
		insert_keys: None,
		needs_merge: Vec::new(),
		rows_everywhere: false,
	},
	tx: None,
	session: None,
	session_bound: None,
};

/// Where each statement stands, and its first word: between the semicolons that are in no parenthesis (a rule's
/// actions) and in no function's body. Such a body ends with the END that follows a semicolon.
///
/// None at all when one string follows another: with a comment between them they are one to Postgres and two to the
/// scanner here (`tokens.rs`), and what seems to stand behind the first may stand in it.
fn cut(sql: &str) -> Vec<(Range<usize>, Token)> {
	let (mut out, mut open, mut body) = (Vec::new(), 0usize, false);
	// The statement so far, and the word before this one.
	let mut one: Option<(Range<usize>, Token)> = None;
	let mut before = Token::Nul;
	let string = |t: Token| {
		matches!(
			t,
			Token::Sconst | Token::Usconst | Token::Bconst | Token::Xconst
		)
	};
	let mut unsure = false;
	let read = crate::parse::tokens(sql, |token, place| {
		unsure |= string(token) && string(before);
		if token == Token::Ascii59 && open == 0 && !body {
			out.extend(one.take());
			before = token;
			return true;
		}
		let (at, first) = one.get_or_insert((place.clone(), token));
		at.end = place.end;
		match token {
			Token::Ascii40 => open += 1,
			Token::Ascii41 => open = open.saturating_sub(1),
			Token::Atomic if before == Token::BeginP && *first == Token::Create => body = true,
			Token::EndP
				if body && open == 0 && matches!(before, Token::Ascii59 | Token::Atomic) =>
			{
				body = false;
			}
			_ => {}
		}
		before = token;
		true
	});
	if read.is_err() || unsure {
		return Vec::new();
	}
	out.extend(one);
	out
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::route::{SessionVerb, TxVerb};

	/// A statement Postgres runs and Lepis can't read.
	fn long() -> String {
		format!("select 1{}", "+1".repeat(200))
	}

	fn of(sql: &str) -> Vec<Statement> {
		match analyze::analyze(sql, &Catalog::default(), &["public".into()]) {
			Err(AnalyzeError::Syntax(_, all)) => all,
			other => panic!("read as a whole: {other:?}"),
		}
	}

	#[test]
	fn each_statement_counts_as_if_it_had_come_alone() {
		let all = of(&format!(
			"begin; set role other; /* ; */ {}; set local a.b = '; x';; reset all; commit",
			long()
		));
		let texts: Vec<&str> = all.iter().map(|s| s.sql.as_str()).collect();
		assert_eq!(
			texts,
			[
				"begin",
				"set role other",
				"",
				"set local a.b = '; x'",
				"reset all",
				"commit"
			]
		);
		assert_eq!(all[0].tx, Some(TxVerb::Begin));
		assert_eq!(
			all[1].session,
			Some(SessionVerb::Set {
				touches_search_path: false
			})
		);
		assert_eq!((all[2].tx, all[2].session), (None, None));
		assert_eq!(all[3].session, Some(SessionVerb::SetLocal));
		assert_eq!(all[4].session, Some(SessionVerb::ResetAll));
		assert_eq!(all[5].tx, Some(TxVerb::Commit));
	}

	#[test]
	fn only_a_semicolon_between_statements_cuts() {
		let long = long();
		for (one, n) in [
			(
				"create rule r as on insert to t do also (insert into u values (1); insert into u values (2))",
				1,
			),
			(
				"create function f() returns int language sql begin atomic select case when true then 1 end; select 2; end",
				1,
			),
			(
				"create function f() returns int language sql begin atomic end",
				1,
			),
			(
				"create function f() returns int language sql as $$ select 1; select 2 $$",
				1,
			),
			(
				"insert into t values ('a; set role other; b', $x$; set role other; $x$)",
				1,
			),
			("select \"a;b\" -- ; set role other\n", 1),
			("select 1 begin; select 2", 2),
			(";;select 1;;", 1),
		] {
			for sql in [
				format!("{one}; {long}; set role other"),
				format!("{long}; {one}; set role other"),
			] {
				let all = of(&sql);
				assert_eq!(all.len(), n + 2, "{sql}");
				assert_eq!(
					all.iter().filter(|s| s.session.is_some()).count(),
					1,
					"{sql}"
				);
				assert_eq!(all[n + 1].sql, "set role other");
			}
		}
	}

	/// Postgres goes on with a string behind a comment, by the rules of its first part.
	#[test]
	fn what_may_stand_in_a_string_is_no_statement() {
		let long = long();
		for open in ["", "E", "U&", "B", "X", "N"] {
			for comments in 1..=5 {
				let between = "--c\n".repeat(comments);
				let string = format!("{open}'a'\n{between}'b\\'; set role x; --'");
				for sql in [
					format!("select {string}; {long}"),
					format!("{long}; select {string}"),
					format!("set role other; {long}; do {string}"),
				] {
					assert_eq!(of(&sql), [], "{sql}");
				}
			}
		}
		// Without a comment it is one string here too.
		let all = of(&format!(
			"select E'a'\n \n'b\\'; set role x; --'; {long}; set role other"
		));
		assert_eq!(all.len(), 3);
		assert_eq!(all[2].sql, "set role other");
	}

	#[test]
	fn every_statement_that_tells_something_is_read() {
		for sql in [
			"set role x",
			"set session authorization x",
			"set session characteristics as transaction read only",
			"set constraints all deferred",
			"reset role",
			"discard all",
			"discard plans",
			"begin",
			"start transaction read only",
			"commit",
			"end",
			"rollback",
			"abort",
			"commit and chain",
			"savepoint s",
			"release s",
			"rollback to s",
			"prepare transaction 'x'",
			"commit prepared 'x'",
			"rollback prepared 'x'",
		] {
			let alone = analyze::analyze(sql, &Catalog::default(), &["public".into()]).unwrap();
			let of = of(&format!("{}; {sql}", long()));
			assert_eq!(of[1..], alone[..], "{sql}");
			assert!(of[1].tx.is_some() || of[1].session.is_some(), "{sql}");
		}
	}

	#[test]
	fn one_statement_alone_or_no_sql_at_all() {
		assert_eq!(of(&long()).len(), 1);
		assert_eq!(of("selec 1").len(), 1);
		assert!(of("set role other; select 'open").is_empty());
		// Places in the text are bytes.
		assert_eq!(
			of(&format!("select 'ação'; {}; set role ação", long()))[2].sql,
			"set role ação"
		);
	}
}
