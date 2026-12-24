//! Links the WebAssembly module with a 256 KiB stack in place of Rust's
//! default of 1 MiB, so each instance starts with less memory. The core's
//! decoders limit how deeply their input nests, which bounds its recursion
//! well within it.

fn main() {
    if std::env::var("CARGO_CFG_TARGET_ARCH").as_deref() == Ok("wasm32") {
        println!("cargo:rustc-link-arg-cdylib=-zstack-size=262144");
    }
}
