use std::env;

fn main() {
    if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux")
        && env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("gnu")
    {
        // The parent clears library search paths before starting the packaged helper.
        println!("cargo:rustc-link-arg-bin=codex-voice-host=-Wl,-rpath,$ORIGIN/../lib");
    }
}
