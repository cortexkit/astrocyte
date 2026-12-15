pub(in crate::store) const V100: &str = r#"
CREATE TABLE charge_basis_cache (
    id INTEGER PRIMARY KEY CHECK(id=1),
    rates_version INTEGER NOT NULL,
    read_at_ms INTEGER NOT NULL CHECK(read_at_ms>=0),
    facts_json TEXT NOT NULL CHECK(json_valid(facts_json))
) STRICT, WITHOUT ROWID;
"#;
