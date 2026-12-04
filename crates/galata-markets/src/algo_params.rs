//! **Each algo's declared params** (`add-algo-params`, `algo-params`).
//!
//! An algo declares its params in its code; its runner reports the
//! declaration and the values it runs with in `algo-<name>.json`. galata-markets
//! keeps the newest declaration it has read of each algo, in memory and in
//! the state folder, so that a change is checked against it while the runner
//! is down, and serves it with the algo's status:
//!
//! ```text
//!   var/state/algo-params-declared.json   {algo: [ParamSpec, ...]}, rewritten whole
//!
//!   reported   yes        the runner reports params (possibly none declared)
//!              predates   the runner reports, from before params
//!              never      no report has been read, and none kept
//! ```
//!
//! The values themselves live on the algo's record, never here.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use galata_wire::params::{ParamSpec, Values, unfit};
use serde_json::{Value, json};

/// The file, in the state folder.
pub const FILE: &str = "algo-params-declared.json";

#[derive(Debug, Default)]
struct Inner {
    path: Option<PathBuf>,
    declared: BTreeMap<String, Vec<ParamSpec>>,
}

/// The newest declaration of each algo. Cloned, it is the same.
#[derive(Debug, Clone, Default)]
pub struct Declarations {
    inner: Arc<Mutex<Inner>>,
}

/// What a report says of its params.
#[derive(Debug, Clone, PartialEq)]
pub enum Reported {
    /// No report.
    Never,
    /// A report with no params: a runner built before them.
    Predates,
    /// A report's declaration and its values in use.
    Yes {
        /// What it declared.
        declared: Vec<ParamSpec>,
        /// The values it runs with.
        in_use: Values,
    },
}

/// **What a report says of its params.** A declaration that cannot be read
/// counts as a runner that reports none.
pub fn reported(report: Option<&Value>) -> Reported {
    let Some(report) = report.filter(|r| r.is_object()) else {
        return Reported::Never;
    };
    let Some(params) = report.get("params").filter(|p| p.is_object()) else {
        return Reported::Predates;
    };
    let declared = serde_json::from_value::<Vec<ParamSpec>>(params["declared"].clone());
    let in_use = serde_json::from_value::<Values>(params["in_use"].clone()).unwrap_or_default();
    match declared {
        Ok(declared) => Reported::Yes { declared, in_use },
        Err(_) => Reported::Predates,
    }
}

impl Declarations {
    /// **Open the kept declarations in the state folder**; none where there
    /// is no file yet. One that cannot be read refuses the start, as the
    /// other state files do.
    pub fn open(dir: &Path) -> Result<Declarations, String> {
        let path = dir.join(FILE);
        let declared = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| format!("{} cannot be read: {e}", path.display()))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(e) => return Err(format!("{} cannot be read: {e}", path.display())),
        };
        Ok(Declarations {
            inner: Arc::new(Mutex::new(Inner {
                path: Some(path),
                declared,
            })),
        })
    }

    /// **Keep `name`'s declaration as its report states it**, writing the
    /// file whole where it changed. A report without params changes nothing:
    /// the last declaration seen stays the one a change is checked against.
    pub fn observe(&self, name: &str, report: Option<&Value>) {
        let Reported::Yes { declared, .. } = reported(report) else {
            return;
        };
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.declared.get(name) == Some(&declared) {
            return;
        }
        inner.declared.insert(name.to_string(), declared);
        if let Some(path) = &inner.path {
            let text = serde_json::to_vec_pretty(&inner.declared).expect("declarations serialise");
            let tmp = path.with_extension("json.tmp");
            let written = std::fs::write(&tmp, text).and_then(|()| std::fs::rename(&tmp, path));
            if let Err(error) = written {
                tracing::warn!(%error, algo = name, "a declaration was not kept");
            }
        }
    }

    /// The newest declaration kept of `name`; `None` where none was read.
    pub fn of(&self, name: &str) -> Option<Vec<ParamSpec>> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.declared.get(name).cloned()
    }
}

/// **An algo's params as served beside its status**: whether its runner
/// reports them, the declaration (the report's, else the last kept), the
/// values it runs with, and each stored value that does not fit.
pub fn served(
    declarations: &Declarations,
    name: &str,
    stored: &Values,
    report: Option<&Value>,
) -> Value {
    let reported = reported(report);
    let kept = declarations.of(name);
    let (state, declared, in_use) = match reported {
        Reported::Yes { declared, in_use } => ("yes", Some(declared), Some(in_use)),
        Reported::Predates => ("predates", kept, None),
        Reported::Never => ("never", kept, None),
    };
    let unfit = declared
        .as_deref()
        .map(|d| unfit(d, stored))
        .unwrap_or_default();
    json!({
        "reported": state,
        "declared": declared,
        "in_use": in_use,
        "unfit": unfit,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use galata_wire::params::{Per, Riskier};

    fn budget(max: &str) -> ParamSpec {
        ParamSpec::usd("budget", "100")
            .range("50", max)
            .per(Per::Class)
            .riskier(Riskier::Higher)
    }

    fn report(params: Option<Value>) -> Value {
        let mut r = json!({"name": "a1", "run": "r1", "enabled": false, "written_at_micros": 1});
        if let Some(p) = params {
            r["params"] = p;
        }
        r
    }

    #[test]
    fn a_disabled_algos_params_are_served_from_its_report() {
        let dir = tempfile::tempdir().unwrap();
        let declarations = Declarations::open(dir.path()).unwrap();
        let r = report(Some(json!({
            "declared": [budget("400")],
            "in_use": {"budget": {"crypto": "100"}}
        })));
        declarations.observe("a1", Some(&r));
        let served = served(&declarations, "a1", &Values::new(), Some(&r));
        assert_eq!(served["reported"], "yes");
        assert_eq!(served["declared"][0]["name"], "budget");
        assert_eq!(served["in_use"]["budget"]["crypto"], "100");
        assert_eq!(served["unfit"], json!([]));
    }

    #[test]
    fn a_runner_from_before_params_is_told_from_one_that_never_reported() {
        let dir = tempfile::tempdir().unwrap();
        let declarations = Declarations::open(dir.path()).unwrap();
        let old = report(None);
        let served_old = served(&declarations, "a2", &Values::new(), Some(&old));
        assert_eq!(served_old["reported"], "predates");
        assert_eq!(served_old["declared"], Value::Null);
        let none = served(&declarations, "a6", &Values::new(), None);
        assert_eq!(none["reported"], "never");
        let empty = report(Some(json!({"declared": [], "in_use": {}})));
        assert_eq!(
            served(&declarations, "a3", &Values::new(), Some(&empty))["reported"],
            "yes",
            "an algo declaring none still reports"
        );
    }

    #[test]
    fn the_newest_declaration_is_kept_across_a_restart_and_judges_stored_values() {
        let dir = tempfile::tempdir().unwrap();
        let declarations = Declarations::open(dir.path()).unwrap();
        let wide = report(Some(json!({"declared": [budget("400")], "in_use": {}})));
        declarations.observe("a1", Some(&wide));
        let narrow = report(Some(json!({"declared": [budget("200")], "in_use": {}})));
        declarations.observe("a1", Some(&narrow));
        // galata-markets restarts, and the runner is down.
        let again = Declarations::open(dir.path()).unwrap();
        assert_eq!(again.of("a1"), Some(vec![budget("200")]));
        let stored: Values = [("budget".to_string(), json!({"crypto": "300"}))].into();
        let served = served(&again, "a1", &stored, None);
        assert_eq!(served["reported"], "never");
        assert_eq!(served["declared"][0]["max"], "200");
        assert_eq!(served["unfit"][0]["key"], "crypto");
    }
}
