//! Сборка protobuf-схем через vendored `protoc` без изменения переменных окружения.

#![forbid(unsafe_code)]

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/rouse/v1/edge.proto");
    println!("cargo:rerun-if-changed=proto/rouse/v1/ingest.proto");
    println!("cargo:rerun-if-changed=proto/rouse/v1/p2p.proto");
    let mut prost_config = tonic_prost_build::Config::new();
    prost_config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_with_config(
            prost_config,
            &[
                "proto/rouse/v1/edge.proto",
                "proto/rouse/v1/ingest.proto",
                "proto/rouse/v1/p2p.proto",
            ],
            &["proto"],
        )?;
    Ok(())
}
