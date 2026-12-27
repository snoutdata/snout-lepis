//! A text Lepis can't read as a whole, statement by statement. It goes to its server as it is, whole and unchanged; this
//! is for what the session and the transaction keep of it: its SETs, its BEGIN and COMMIT, as if each had come alone.

use pg_query::protobuf::Token;

use crate::analyze;
use crate::catalog::Catalog;
use crate::route::{AnalyzeError, Facts, Kind, Statement};

/// One token, and its place in the text.
#[derive(Clone, Copy)]
struct Word {
	token: Token,
	from: usize,
	to: usize,
}

/// The statements of an analysed text, also of one that could not be read as a whole.
pub fn known(a: &Result<Vec<Statement>, AnalyzeError>) -> &[Statement] {
	match a {
		Ok(all) | Err(AnalyzeError::Syntax(_, all)) => all,
		Err(AnalyzeError::Unsupported(_)) => &[],
	}
}

/// The statements of `sql`, which can't be read as a whole. One that can't be read alone either is there without
/// anything known of it. None at all when Postgres's scanner can't take it apart: no server runs it then.
pub(crate) fn pieces(sql: &str, catalog: &Catalog, search_path: &[String]) -> Vec<Statement> {
	let Ok(scanned) = crate::parse::scan(sql) else {
		return Vec::new();
	};
	let words: Vec<Word> = (scanned.tokens.iter())
		.map(|t| Word {
			token: Token::try_from(t.token).unwrap_or(Token::Nul),
			from: usize::try_from(t.start).unwrap_or(0),
			to: usize::try_from(t.end).unwrap_or(0),
		})
		.filter(|w| !matches!(w.token, Token::SqlComment | Token::CComment))
		.collect();
	let all = cut(&words);
	let alone = all.len() == 1;
	(all.into_iter())
		.map(|p| {
			let text = sql.get(p[0].from..p[p.len() - 1].to).unwrap_or_default();
			let read = (!alone).then(|| analyze::read(text, catalog, search_path));
			match read {
				Some(Ok(mut one)) if one.len() == 1 => one.remove(0),
				_ => unread(text),
			}
		})
		.collect()
}

fn unread(sql: &str) -> Statement {
	Statement {
		sql: sql.to_string(),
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
	}
}

/// The words of each statement: between the semicolons that stand in no parenthesis (a rule's actions) and in no
/// function's body. Such a body ends with the END that follows a semicolon.
fn cut(words: &[Word]) -> Vec<&[Word]> {
	let (mut out, mut from, mut open, mut body) = (Vec::new(), 0, 0usize, false);
	for (i, w) in words.iter().enumerate() {
		let before = i.checked_sub(1).map(|b| words[b].token);
		match w.token {
			Token::Ascii40 => open += 1,
			Token::Ascii41 => open = open.saturating_sub(1),
			Token::Atomic
				if before == Some(Token::BeginP) && words[from].token == Token::Create =>
			{
				body = true;
			}
			Token::EndP
				if body && open == 0 && matches!(before, Some(Token::Ascii59 | Token::Atomic)) =>
			{
				body = false;
			}
			Token::Ascii59 if open == 0 && !body => {
				if from < i {
					out.push(&words[from..i]);
				}
				from = i + 1;
			}
			_ => {}
		}
	}
	if from < words.len() {
		out.push(&words[from..]);
	}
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
		let long = long();
		assert_eq!(
			texts,
			[
				"begin",
				"set role other",
				&long,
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
