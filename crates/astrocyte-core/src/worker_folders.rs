//! Identify worker checkouts without consulting Git or the filesystem.

use std::collections::{BTreeSet, HashMap};

use sha2::{Digest, Sha256};

pub(crate) const UNKNOWN: &str = "worker_checkouts:unknown";

type Fingerprint = [u8; 8];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Folder<'a> {
    Ordinary,
    Checkout(&'a str),
}

#[derive(Debug)]
pub(crate) struct WorkerFolders {
    values: Vec<String>,
    by_hash: HashMap<Fingerprint, usize>,
    checkouts: HashMap<usize, Option<usize>>,
}

impl WorkerFolders {
    pub(crate) fn new(values: BTreeSet<String>) -> Self {
        let mut folders = Self {
            values: values.into_iter().collect(),
            by_hash: HashMap::new(),
            checkouts: HashMap::new(),
        };
        let mut deferred = Vec::new();
        let mut candidates = Vec::new();
        for (index, value) in folders.values.iter().enumerate() {
            let (hashes, looks_like_checkout) = components(value);
            if !hashes.is_empty() {
                candidates.push((index, hashes, looks_like_checkout));
            }
            if looks_like_checkout {
                deferred.push(index);
            } else {
                hash_spellings(&mut folders.by_hash, index, value);
            }
        }
        if candidates.iter().any(|(_, hashes, _)| {
            hashes
                .iter()
                .any(|hash| !folders.by_hash.contains_key(hash))
        }) {
            for index in deferred {
                hash_spellings(&mut folders.by_hash, index, &folders.values[index]);
            }
        }
        for (index, hashes, looks_like_checkout) in candidates {
            if let Some(parent) = folders.parent(&hashes) {
                folders.checkouts.insert(index, Some(parent));
            } else if looks_like_checkout {
                folders.checkouts.insert(index, None);
            }
        }
        folders
    }

    fn parent(&self, hashes: &[Fingerprint]) -> Option<usize> {
        hashes
            .iter()
            .find_map(|hash| self.by_hash.get(hash).copied())
    }

    pub(crate) fn classify(&self, value: &str) -> Folder<'_> {
        let first = if let Ok(index) = self
            .values
            .binary_search_by(|name| name.as_str().cmp(value))
        {
            self.checkouts.get(&index).copied()
        } else {
            let (hashes, looks_like_checkout) = components(value);
            self.parent(&hashes)
                .map(Some)
                .or_else(|| looks_like_checkout.then_some(None))
        };
        match first {
            None => Folder::Ordinary,
            Some(parent) => Folder::Checkout(self.repository(parent)),
        }
    }

    fn repository(&self, mut parent: Option<usize>) -> &str {
        let mut visited = [None; 8];
        for depth in 0..visited.len() {
            let Some(index) = parent else { return UNKNOWN };
            if visited[..depth].contains(&parent) {
                return UNKNOWN;
            }
            visited[depth] = parent;
            match self.checkouts.get(&index) {
                None => return &self.values[index],
                Some(next) => parent = *next,
            }
        }
        UNKNOWN
    }

    pub(crate) fn matching(&self, allowed: &[Option<String>], value: Option<&str>) -> bool {
        let Some(value) = value else {
            return allowed.iter().any(Option::is_none);
        };
        let folded = self.classify(value);
        allowed.iter().flatten().any(|wanted| {
            let same = |path| crate::project_root::same(Some(path), Some(wanted));
            same(value) || matches!(folded, Folder::Checkout(repo) if same(repo))
        })
    }

    pub(crate) fn matching_values<'a>(
        &'a self,
        allowed: &'a [Option<String>],
    ) -> BTreeSet<&'a str> {
        let mut matches: BTreeSet<_> = allowed.iter().flatten().map(String::as_str).collect();
        for (&index, &parent) in &self.checkouts {
            let repository = self.repository(parent);
            if allowed
                .iter()
                .flatten()
                .any(|wanted| crate::project_root::same(Some(repository), Some(wanted)))
            {
                matches.insert(self.values[index].as_str());
            }
        }
        matches
    }
}

fn lower_hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

fn parse_hash(component: &str) -> Option<Fingerprint> {
    if component.len() != 16 {
        return None;
    }
    let mut result = [0; 8];
    let (pairs, _) = component.as_bytes().as_chunks::<2>();
    for (out, pair) in result.iter_mut().zip(pairs) {
        *out = lower_hex(pair[0])? * 16 + lower_hex(pair[1])?;
    }
    Some(result)
}

fn components(value: &str) -> (Vec<Fingerprint>, bool) {
    let mut parts = value.rsplit(['/', '\\']).filter(|part| !part.is_empty());
    let Some(last) = parts.next() else {
        return (Vec::new(), false);
    };
    let mut next = last;
    let mut hashes = Vec::new();
    let mut looks_like_checkout = false;
    for component in parts {
        if let Some(hash) = parse_hash(component) {
            hashes.push(hash);
            looks_like_checkout |= ["bg_", "pool-", "evidence-"]
                .iter()
                .any(|p| next.starts_with(p));
        }
        if component.len() != 64 || !component.bytes().all(|b| b.is_ascii_hexdigit()) {
            next = component;
        }
    }
    hashes.reverse();
    (hashes, looks_like_checkout)
}

fn hash_spellings(index: &mut HashMap<Fingerprint, usize>, id: usize, value: &str) {
    let hash = |path: &str| {
        let digest = Sha256::digest(path.trim_end_matches(['/', '\\']).as_bytes());
        let mut prefix = [0; 8];
        prefix.copy_from_slice(&digest[..8]);
        prefix
    };
    if value.ends_with(['/', '\\']) {
        index.entry(hash(value)).or_insert(id);
    } else {
        index.insert(hash(value), id);
    }
    if crate::project_root::has_drive(value) {
        let capital = crate::project_root::with_capital_drive(value);
        if let Some(capital) = capital.as_deref() {
            index.entry(hash(capital)).or_insert(id);
        }
        for spelling in std::iter::once(value).chain(capital.as_deref()) {
            for (from, to) in [('\\', "/"), ('/', "\\")] {
                if spelling.contains(from) {
                    index.entry(hash(&spelling.replace(from, to))).or_insert(id);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn checkout(parent: &str, suffix: &str) -> String {
        let hash = format!("{:x}", Sha256::digest(parent.as_bytes()));
        format!("/worker-cache/{}/{suffix}", &hash[..16])
    }

    #[test]
    fn worker_folders_match_any_checkout_location_name_or_platform() {
        let linux = "/home/example/été";
        let mac = "/Users/example/work/project";
        let windows = r"C:\Users\example\project";
        let git = "C:/Users/example/project";
        let mac_with_slash = format!("{mac}/");
        let folders =
            WorkerFolders::new([linux.into(), mac_with_slash.clone(), windows.into()].into());
        assert_eq!(
            folders.classify(&checkout(linux, "custom-name")),
            Folder::Checkout(linux)
        );
        assert_eq!(
            folders.classify(&checkout(mac, &format!("{}/pool-337", "1".repeat(64)))),
            Folder::Checkout(&mac_with_slash)
        );
        let win = checkout(git, "evidence-xyz").replace('/', "\\");
        assert_eq!(
            folders.classify(&format!("D:{win}")),
            Folder::Checkout(windows)
        );
        assert_eq!(
            folders.classify(&checkout(windows, "bg_2")),
            Folder::Checkout(windows)
        );
        let folders = WorkerFolders::new([windows.into(), git.into()].into());
        assert_eq!(
            folders.classify(&checkout(git, "bg_1")),
            Folder::Checkout(git)
        );
    }

    #[test]
    fn worker_folders_identify_unknowns_without_matching_ordinary_hex_names() {
        let folders = WorkerFolders::new(BTreeSet::new());
        for marker in ["bg_worker", "pool-337", "evidence-xyz"] {
            let path = format!("/any/0123456789abcdef/{}/{marker}", "aA".repeat(32));
            assert_eq!(folders.classify(&path), Folder::Checkout(UNKNOWN));
        }
        for ordinary in [
            "/any/0123456789abcdef",
            "/any/0123456789abcdef/else",
            "/any/0123456789Abcdef/bg_x",
        ] {
            assert_eq!(folders.classify(ordinary), Folder::Ordinary);
        }
    }

    #[test]
    fn worker_folders_resolve_nesting_at_most_eight_links() {
        let mut paths = vec!["/repo".to_owned()];
        for _ in 0..9 {
            paths.push(checkout(paths.last().unwrap(), "bg_x"));
        }
        let folders = WorkerFolders::new(paths.iter().cloned().collect());
        for path in &paths[1..=8] {
            assert_eq!(folders.classify(path), Folder::Checkout("/repo"), "{path}");
        }
        assert_eq!(folders.classify(&paths[9]), Folder::Checkout(UNKNOWN));
        let cycle = WorkerFolders {
            values: vec!["/cycle".into()],
            by_hash: HashMap::new(),
            checkouts: [(0, Some(0))].into(),
        };
        assert_eq!(cycle.classify("/cycle"), Folder::Checkout(UNKNOWN));
    }
}
