use std::collections::{btree_map::Entry, BTreeMap};
use std::fmt;
use std::marker::PhantomData;

use astrocyte_core::fact::ChargeBasis;
use serde::{de, Deserialize, Deserializer, Serialize};

pub(crate) const PROVIDER_PATTERN: &str = "^[a-z0-9][a-z0-9._-]{0,63}$";
pub(crate) const AUTH_METHOD_PATTERN: &str = "^[a-z][a-z0-9_-]{0,31}$";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ChargeBasisSettings(BTreeMap<String, BTreeMap<String, ChargeBasis>>);

impl ChargeBasisSettings {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn get(&self, provider: &str, method: &str) -> Option<ChargeBasis> {
        self.0.get(provider)?.get(method).copied()
    }
}

impl<'de> Deserialize<'de> for ChargeBasisSettings {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let providers = UniqueMap::<UniqueMap<ChargeBasis>>::deserialize(deserializer)?;
        let mut rows = BTreeMap::new();
        for (provider, methods) in providers.0 {
            if !valid_id(&provider, 64, |b| lower_alnum(b) || b == b'.', lower_alnum) {
                return Err(de::Error::custom("invalid charge_basis provider id"));
            }
            if methods
                .0
                .keys()
                .any(|method| !valid_id(method, 32, lower_alnum, |b| b.is_ascii_lowercase()))
            {
                return Err(de::Error::custom("invalid charge_basis sign-in method"));
            }
            rows.insert(provider, methods.0);
        }
        Ok(Self(rows))
    }
}

fn lower_alnum(b: u8) -> bool {
    b.is_ascii_lowercase() || b.is_ascii_digit()
}

fn valid_id(
    id: &str,
    max_len: usize,
    rest: impl Fn(u8) -> bool,
    first: impl FnOnce(u8) -> bool,
) -> bool {
    let mut bytes = id.bytes();
    id.len() <= max_len
        && bytes.next().is_some_and(first)
        && bytes.all(|b| rest(b) || matches!(b, b'_' | b'-'))
}

// Serde's BTreeMap decoder silently replaces repeated keys. File review must
// refuse a repeated provider or sign-in just like a repeated named setting.
struct UniqueMap<V>(BTreeMap<String, V>);

impl<'de, V: Deserialize<'de>> Deserialize<'de> for UniqueMap<V> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor<V>(PhantomData<V>);

        impl<'de, V: Deserialize<'de>> de::Visitor<'de> for Visitor<V> {
            type Value = UniqueMap<V>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a charge_basis object with unique keys")
            }

            fn visit_map<A: de::MapAccess<'de>>(
                self,
                mut access: A,
            ) -> Result<Self::Value, A::Error> {
                let mut map = BTreeMap::new();
                while let Some((key, value)) = access.next_entry()? {
                    match map.entry(key) {
                        Entry::Vacant(entry) => {
                            entry.insert(value);
                        }
                        Entry::Occupied(_) => {
                            return Err(de::Error::custom("repeated charge_basis key"))
                        }
                    }
                }
                Ok(UniqueMap(map))
            }
        }

        deserializer.deserialize_map(Visitor(PhantomData))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::decode_bytes;

    #[test]
    fn charge_basis_config_is_closed_at_every_level() {
        let desired = decode_bytes(br#"{"charge_basis":{"2-p._":{"oauth_1":"unknown"}}}"#).unwrap();
        assert_eq!(
            desired.config.charge_basis.get("2-p._", "oauth_1"),
            Some(ChargeBasis::Unknown)
        );
        assert_eq!(desired.config.charge_basis.get("2-p._", "oauth"), None);
        for invalid in [
            r#"{"charge_basis":null}"#,
            r#"{"charge_basis":{"Upper":{}}}"#,
            r#"{"charge_basis":{"a\n":{}}}"#,
            r#"{"charge_basis":{"p":{"1auth":"unknown"}}}"#,
            r#"{"charge_basis":{"p":{"oauth.new":"unknown"}}}"#,
            r#"{"charge_basis":{"p":{"oauth":"future"}}}"#,
            r#"{"charge_basis":{"p":{"oauth":"unknown","oauth":"metered_api"}}}"#,
            r#"{"charge_basis":{"p":{},"p":{}}}"#,
        ] {
            assert!(
                decode_bytes(invalid.as_bytes()).is_err(),
                "accepted {invalid}"
            );
        }
    }
}
