//! The migrations are embedded in the binary and checked by checksum, so their
//! bytes must be the same on every machine.

use std::fs;

const MIGRATIONS: &str = "../../migrations";

fn main() {
    println!("cargo:rerun-if-changed={MIGRATIONS}");
    for entry in fs::read_dir(MIGRATIONS).expect("read the migrations directory") {
        let path = entry.expect("read a migrations entry").path();
        let bytes = fs::read(&path).expect("read a migration");
        assert!(
            !bytes.contains(&b'\r'),
            "{} has Windows line endings. Delete the file and run \
             `git checkout -- migrations` to get it with LF endings.",
            path.display()
        );
    }
}
