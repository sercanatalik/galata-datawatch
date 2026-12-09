//! **What galata-markets allocates with** (`adopt-markets-jemalloc`).
//!
//! On Linux the binary's global allocator is jemalloc (`main.rs`), built with
//! the settings the workspace's `.cargo/config.toml` compiles in:
//! `background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0`. Under
//! bursts of large history answers, glibc kept about 1 GB resident between
//! them even with `MALLOC_ARENA_MAX=2`, and jemalloc with these settings about
//! 40 MB (`measure-markets-allocator`). Elsewhere (a macOS build) it is the
//! system allocator.
//!
//! [`Allocator::read`] asks jemalloc what it runs with, so the process can say
//! so in one line at start: a build where the settings did not apply would
//! otherwise look the same until memory was measured. Only what jemalloc can
//! be asked without `unsafe` is read: its version and `opt.background_thread`.
//! The decay settings have no safe reader, so the line states the
//! configuration jemalloc was compiled with instead.

use std::fmt;

/// The configuration jemalloc was compiled with, as the build stated it
/// (`JEMALLOC_SYS_WITH_MALLOC_CONF`, set in the workspace's
/// `.cargo/config.toml`). `None` when the build stated none.
pub const COMPILED_CONF: Option<&str> = option_env!("JEMALLOC_SYS_WITH_MALLOC_CONF");

/// The allocator in use, as it reports itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Allocator {
    /// `jemalloc` on Linux, `system` elsewhere.
    pub name: &'static str,
    /// jemalloc's version; `None` for the system allocator.
    pub version: Option<&'static str>,
    /// Whether jemalloc purges from a thread of its own
    /// (`opt.background_thread`); `None` for the system allocator.
    pub background_thread: Option<bool>,
    /// The configuration jemalloc was compiled with; `None` for the system
    /// allocator.
    pub compiled_conf: Option<&'static str>,
}

impl Allocator {
    /// Ask jemalloc what it runs with.
    #[cfg(target_os = "linux")]
    pub fn read() -> Result<Allocator, String> {
        // Paths, not imports: `tikv_jemalloc_ctl::version` is a unit struct,
        // and a binding named after it would be read as a pattern.
        let jemalloc_version = tikv_jemalloc_ctl::version::read()
            .map_err(|e| format!("jemalloc's version could not be read: {e}"))?;
        let background_thread = tikv_jemalloc_ctl::opt::background_thread::read()
            .map_err(|e| format!("jemalloc's opt.background_thread could not be read: {e}"))?;
        Ok(Allocator {
            name: "jemalloc",
            // jemalloc hands back its C string with the terminating NUL.
            version: Some(jemalloc_version.trim_end_matches('\0')),
            background_thread: Some(background_thread),
            compiled_conf: COMPILED_CONF,
        })
    }

    /// The system allocator: nothing to ask.
    #[cfg(not(target_os = "linux"))]
    pub fn read() -> Result<Allocator, String> {
        Ok(Allocator {
            name: "system",
            version: None,
            background_thread: None,
            compiled_conf: None,
        })
    }
}

impl fmt::Display for Allocator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)?;
        if let Some(version) = self.version {
            write!(f, " {version}")?;
        }
        if let Some(on) = self.background_thread {
            write!(f, ", background_thread {on}")?;
        }
        if self.name == "jemalloc" {
            match self.compiled_conf {
                Some(conf) => write!(f, ", compiled with {conf}")?,
                None => write!(f, ", compiled with no configuration")?,
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The settings reached jemalloc: the compiled-in configuration is the one
    /// `measure-markets-allocator` measured, and jemalloc reports background
    /// purging on, which it does only when that configuration applied (its
    /// default is off).
    #[cfg(target_os = "linux")]
    #[test]
    fn jemalloc_runs_with_the_measured_settings() {
        let allocator = Allocator::read().unwrap();
        assert_eq!(allocator.name, "jemalloc");
        let version = allocator.version.unwrap();
        assert!(
            version.starts_with("5.") && !version.contains('\0'),
            "jemalloc's version reads {version:?}"
        );
        assert_eq!(
            allocator.compiled_conf,
            Some("background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0"),
            "the workspace's .cargo/config.toml did not reach the build"
        );
        assert_eq!(
            allocator.background_thread,
            Some(true),
            "jemalloc runs without background purging: its compiled-in configuration did not apply"
        );
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn elsewhere_the_system_allocator() {
        assert_eq!(Allocator::read().unwrap().to_string(), "system");
    }

    #[test]
    fn the_line_names_what_it_read() {
        let allocator = Allocator {
            name: "jemalloc",
            version: Some("5.4.0"),
            background_thread: Some(true),
            compiled_conf: Some("background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0"),
        };
        assert_eq!(
            allocator.to_string(),
            "jemalloc 5.4.0, background_thread true, compiled with \
             background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0"
        );
    }
}
