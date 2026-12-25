//! Heap profiling, only in builds with the feature `heap-profiling`: the statistics of jemalloc on
//! /metrics and the heap profile at /debug/pprof/heap. jemalloc collects the profile when the
//! process starts with `MALLOC_CONF=prof:true,prof_active:true`. The profile is written to `TMPDIR`
//! before it is sent.

use std::fmt::Write;

use tikv_jemalloc_ctl::{epoch, stats};

/// Returns the memory statistics of jemalloc in the text format of the metrics page. Returns an
/// empty string when they cannot be read.
pub fn metrics() -> String {
    if epoch::advance().is_err() {
        return String::new();
    }
    let figures = [
        ("allocated", "Bytes the program holds", stats::allocated::read()),
        ("active", "Bytes of the pages with allocations in them", stats::active::read()),
        ("resident", "Bytes jemalloc keeps in memory", stats::resident::read()),
        ("mapped", "Bytes jemalloc has mapped", stats::mapped::read()),
        ("retained", "Bytes jemalloc gave back to the system but keeps mapped", stats::retained::read()),
        ("metadata", "Bytes of the metadata of jemalloc", stats::metadata::read()),
    ];
    let mut page = String::new();
    for (name, help, value) in figures {
        let Ok(value) = value else { continue };
        let _ = writeln!(page, "# HELP jemalloc_{name}_bytes {help}.");
        let _ = writeln!(page, "# TYPE jemalloc_{name}_bytes gauge");
        let _ = writeln!(page, "jemalloc_{name}_bytes {value}");
    }
    page
}

/// Returns the heap profile in the pprof format, gzipped and symbolized. Fails when jemalloc
/// profiling is not available or is off.
pub async fn profile() -> Result<Vec<u8>, String> {
    let control = jemalloc_pprof::PROF_CTL.as_ref().ok_or("jemalloc profiling is not available")?;
    let mut control = control.lock().await;
    if !control.activated() {
        return Err("jemalloc profiling is off: start the process with MALLOC_CONF=prof:true,prof_active:true".into());
    }
    control.dump_pprof().map_err(|e| format!("cannot dump the heap profile: {e}"))
}
