fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:warning=build.rs is running");
    prost_build::compile_protos(&["./proto/wal_entry.proto"], &["proto"])?;
    Ok(())
}
