#![forbid(unsafe_code)]

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc);
    tonic_prost_build::configure().compile_with_config(
        config,
        &[
            "proto/etcd/mvccpb/kv.proto",
            "proto/etcd/etcdserverpb/rpc.proto",
        ],
        &["proto/etcd"],
    )?;
    println!("cargo:rerun-if-changed=proto/etcd");
    Ok(())
}
