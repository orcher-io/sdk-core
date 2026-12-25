//! The replay corpus: a snapshot is made from a contract suite's
//! recording, laid out as the vectors are, and never changed after; every
//! committed snapshot reads, and a runtime answering with its recorded
//! answers passes it.

use std::path::{Path, PathBuf};
use std::process::Command;

use orcher_verify::corpus::{self, Recorded};
use orcher_verify::vectors::{self, Files};

const BIN: &str = env!("CARGO_BIN_EXE_orcher-verify");

fn manifest_dir() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

/// The reference runtime, answering with the recorded answers, passes
/// every vector of `snapshot`.
fn passes(snapshot: &Path) -> bool {
    let output = Command::new(BIN)
        .arg("vectors")
        .arg("--vectors")
        .arg(snapshot)
        .args(["--runtime", BIN, "reference-runtime", "--vectors"])
        .arg(snapshot)
        .output()
        .expect("run orcher-verify");
    eprintln!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output.status.success()
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("orcher-corpus-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn a_recording_becomes_a_snapshot_that_is_never_changed() {
    let corpus = scratch("add");
    let recorded = Recorded {
        sdk: "rust".into(),
        sdk_version: "0.0.1".into(),
        engine_version: "0.0.2".into(),
        recorded_on: "2026-12-25".into(),
    };
    // The committed vectors were recorded the same way.
    let from = manifest_dir().join("vectors/replay/rust");
    let dir = corpus::add(&from, &corpus, &recorded).expect("add a snapshot");
    assert_eq!(dir, corpus.join("rust/0.0.1+engine-0.0.2"));
    assert_eq!(corpus::recorded(&dir).unwrap(), recorded);
    assert_eq!(corpus::snapshots(&corpus).unwrap(), vec![dir.clone()]);

    let (_, snapshot) = vectors::load(&Files::Dir(dir.clone())).expect("the snapshot reads");
    let (_, built_in) = vectors::load(&Files::Embedded).unwrap();
    let built_in_rust = built_in.iter().filter(|v| v.sdk == "rust").count();
    assert_eq!(snapshot.len(), built_in_rust);
    assert!(passes(&dir));

    let again = corpus::add(&from, &corpus, &recorded).unwrap_err();
    assert_eq!(again.kind(), std::io::ErrorKind::AlreadyExists);
    let _ = std::fs::remove_dir_all(&corpus);
}

#[test]
fn every_committed_snapshot_reads_and_passes_the_reference_runtime() {
    let snapshots = corpus::snapshots(&manifest_dir().join("corpus")).expect("list the corpus");
    eprintln!("{} snapshots", snapshots.len());
    for snapshot in snapshots {
        let recorded = corpus::recorded(&snapshot).expect("recorded.json");
        assert_eq!(recorded.dir(&manifest_dir().join("corpus")), snapshot);
        vectors::load(&Files::Dir(snapshot.clone())).expect("the snapshot reads");
        assert!(passes(&snapshot), "{}", snapshot.display());
    }
}
