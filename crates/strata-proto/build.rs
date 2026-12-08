fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    // Build scripts are single-threaded, so mutating the environment is sound.
    unsafe { std::env::set_var("PROTOC", protoc) };
    tonic_prost_build::configure().compile_protos(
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
