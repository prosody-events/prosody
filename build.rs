//! Compiles the peer and query services.
//!
//! `protoc` must be on `PATH` — see the build prerequisites in `README.md`.
//! gRPC reflection publishes the query schema and its peer import.

use std::env::var;
use std::io::{Error, Result};
use std::path::PathBuf;

/// Lints the generated server module trips, listed rather than blanketed so a
/// lint that stops firing is reported instead of silently permitted. The
/// generated code writes absolute paths and a unit binding. It documents
/// nothing.
///
/// `dead_code` does not belong on this list. The generated module opens with an
/// inner `allow(dead_code)` of its own, so an expectation here can never see a
/// diagnostic and is reported unfulfilled.
const GENERATED_LINTS: &str = concat!(
    "#[expect(clippy::absolute_paths, clippy::default_constructed_unit_structs, ",
    "clippy::default_trait_access, clippy::doc_markdown, unused_qualifications, ",
    "reason = \"written by tonic-prost-build, not by hand\")]"
);

fn main() -> Result<()> {
    // prost-build emits no rerun directive. Without one, Cargo reruns this
    // script when any file in the package changes.
    println!("cargo::rerun-if-changed=proto");

    let out_dir = PathBuf::from(var("OUT_DIR").map_err(Error::other)?);
    tonic_prost_build::configure()
        .file_descriptor_set_path(out_dir.join("query_descriptor.bin"))
        .bytes(".prosody.query.v1")
        .extern_path(".prosody.peer.v1", "crate::peer::router::grpc::generated")
        .compile_protos(&["proto/prosody/query/v1/query.proto"], &["proto"])?;
    tonic_prost_build::configure()
        .file_descriptor_set_path(out_dir.join("peer_descriptor.bin"))
        // Keep every wire byte as a slice of Tonic's receive allocation.
        .bytes(".prosody.peer.v1")
        .build_client(false)
        .codec_path("crate::peer::router::grpc::codec::ServerFrameCodec")
        .extern_path(".prosody.peer.v1.DeliverResultResponse", "()")
        .server_mod_attribute(".", GENERATED_LINTS)
        .compile_protos(&["proto/prosody/peer/v1/peer.proto"], &["proto"])
}
