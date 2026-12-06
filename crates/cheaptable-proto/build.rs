fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protos = [
        "../../proto/common.proto",
        "../../proto/dataplane.proto",
        "../../proto/control.proto",
        "../../proto/replication.proto",
    ];
    for p in protos {
        println!("cargo:rerun-if-changed={p}");
    }
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&protos, &["../../proto"])?;
    Ok(())
}
