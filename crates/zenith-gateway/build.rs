fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("proto");
    let proto_file = proto_dir.join("zenith.proto");
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&[&proto_file], &[&proto_dir])?;
    Ok(())
}
