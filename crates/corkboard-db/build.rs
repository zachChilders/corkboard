//! `sqlx::migrate!` embeds the migrations at compile time. Rebuild when one is
//! added, which Cargo does not otherwise notice.

fn main() {
    println!("cargo:rerun-if-changed=migrations");
}
