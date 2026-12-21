//! A copy's router following its targets file (`LEPIS_TARGETS_FILE`, `config::Targets`): its homes and
//! nodes taken again whenever the file changes, with no restart, so no client's session is closed for a
//! home that moved or a node added or gone. Read by the follower every second (`follow.rs`). A file that
//! does not read, or names a certificate that does not load, changes nothing: the router keeps what it
//! has, and says why once.

use std::sync::Arc;

use crate::server::App;

/// Takes the targets file again if it changed: Ok(true) when it did and was taken, Ok(false) when it is
/// as it was (or there is none), Err with the sentence why when it changed and could not be taken.
pub fn reload(app: &App) -> Result<bool, String> {
	let Some(targets) = app.config.targets.as_ref() else {
		return Ok(false);
	};
	let text = std::fs::read_to_string(&targets.file)
		.map_err(|e| format!("LEPIS_TARGETS_FILE {}: {e}", targets.file.display()))?;
	let mut last = app.targets_text.lock().unwrap_or_else(|e| e.into_inner());
	if last.as_deref() == Some(text.as_str()) {
		return Ok(false);
	}
	let (homes, nodes) = targets.parse(&text).map_err(|e| e.0)?;
	// Every certificate loads before anything is swapped: a half-written pin keeps the old targets.
	let tls =
		crate::tls::client_config(&homes[0]).map_err(|e| format!("home {}: {e}", homes[0]))?;
	for (name, node) in &nodes {
		crate::tls::client_config(node).map_err(|e| format!("node {name}: {e}"))?;
	}
	let (home_count, node_count) = (homes.len(), nodes.len());
	app.config.homes.replace(homes);
	app.config.nodes.replace(nodes);
	*app.node_tls.write().unwrap_or_else(|e| e.into_inner()) = tls.map(|t| t as Arc<_>);
	*last = Some(text);
	tracing::info!(homes = home_count, nodes = node_count, home = %app.config.home(), "the targets file changed: taken");
	Ok(true)
}
