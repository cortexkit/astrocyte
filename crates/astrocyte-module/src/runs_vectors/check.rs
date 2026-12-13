use serde_json::{json, Value};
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
        let published;
        let bytes = if self.name == "usage-runs-v2.1"
            && matches!(file, "list-money.json" | "rows-money.json")
        {
            // Keep the published bytes and checksum. Only v2.2 pins the corrected
            // totals.deduced value, which no longer includes unspread fees.
            const FIELD: &str = "/result/totals/deduced";
            published = std::fs::read(self.dir.join(file)).unwrap();
            let old: Value = serde_json::from_slice(&published).unwrap();
            let mut current: Value = serde_json::from_slice(bytes).unwrap();
            *current.pointer_mut(FIELD).unwrap() = old.pointer(FIELD).unwrap().clone();
            assert_eq!(serde_json::to_vec(&current).unwrap(), published, "{file}");
            published.as_slice()
        } else {
            bytes
        };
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
