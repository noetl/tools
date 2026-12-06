fn main() {
    println!("cargo::rustc-check-cfg=cfg(noetl_workspace)");
    println!("cargo:rerun-if-changed=build.rs");
    let manifest_dir = std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let workspace = manifest_dir.join("../Cargo.toml");
    let lock = manifest_dir.join("../Cargo.lock");
    let Ok(text) = std::fs::read_to_string(&workspace) else {
        return;
    };
    if text.contains("[workspace]") && text.contains("rhai-pure") && lock.is_file() {
        println!("cargo:rustc-cfg=noetl_workspace");
        println!("cargo:rerun-if-changed=../Cargo.toml");
        println!("cargo:rerun-if-changed=../Cargo.lock");
    }
}
