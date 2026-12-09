#![forbid(unsafe_code)]

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    tonic_prost_build::configure().compile_with_config(
        config,
        &[
            "proto/strata/v1/node.proto",
            "proto/strata/v1/log.proto",
            "proto/strata/v1/raft.proto",
            "proto/strata/v1/broker.proto",
            "proto/strata/v1/kv.proto",
            "proto/strata/v1/cluster.proto",
        ],
        &["proto"],
    )?;
    Ok(())
}
