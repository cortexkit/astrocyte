use serde_json::json;
use sha2::{Digest, Sha256};
use std::path::PathBuf;

pub(crate) struct Vectors {
    dir: PathBuf,
    name: &'static str,
    export: bool,
    hashes: String,
}

impl Vectors {
    pub(crate) fn new(name: &'static str) -> Self {
        Self {
            dir: PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("test-vectors")
                .join(name),
            name,
            export: std::env::var_os("ASTROCYTE_EXPORT_RUNS_V2_VECTORS").is_some(),
            hashes: String::new(),
        }
    }

    fn check(&self, file: &str, bytes: &[u8]) {
        if self.export {
            println!(
                "VECTOR {}",
                json!({"dir":self.name,"name":file,"content":std::str::from_utf8(bytes).unwrap()})
            );
        } else {
            assert_eq!(std::fs::read(self.dir.join(file)).unwrap(), bytes, "{file}");
        }
    }

    pub(crate) fn record(&mut self, file: &str, bytes: &[u8]) {
        self.check(file, bytes);
        self.hash(file, bytes);
    }

    fn hash(&mut self, file: &str, bytes: &[u8]) {
        use std::fmt::Write;
        writeln!(self.hashes, "{:x}  {file}", Sha256::digest(bytes)).unwrap();
    }

    pub(crate) fn finish(mut self) {
        for doc in ["README.md", "SOURCE.md"] {
            self.hash(doc, &std::fs::read(self.dir.join(doc)).unwrap());
        }
        self.check("SHA256SUMS", self.hashes.as_bytes());
    }
}
