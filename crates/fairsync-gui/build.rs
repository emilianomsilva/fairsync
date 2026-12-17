use std::path::PathBuf;
use std::process::Command;

fn main() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let workspace_root = manifest_dir.parent().unwrap().parent().unwrap();
    let svg_path = workspace_root.join("assets/fairsync.svg");
    let script_path = workspace_root.join("scripts/generate-icon.sh");
    let out_dir = PathBuf::from(std::env::var("OUT_DIR").unwrap());
    let out_png = out_dir.join("fairsync_icon.png");

    println!("cargo:rerun-if-changed={}", svg_path.display());
    println!("cargo:rerun-if-changed={}", script_path.display());

    let status = Command::new("bash")
        .arg(&script_path)
        .arg(&svg_path)
        .arg(&out_png)
        .arg("64")
        .status()
        .expect("Failed to execute scripts/generate-icon.sh");

    assert!(
        status.success(),
        "scripts/generate-icon.sh failed to convert assets/fairsync.svg to PNG"
    );
}
