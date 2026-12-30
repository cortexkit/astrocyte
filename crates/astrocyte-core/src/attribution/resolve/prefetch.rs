//! Indexed reads for the session names in one ledger chunk. Prefetch fills the
//! same caches as point reads, but never records an execution input: a caller
//! may ultimately take a run fact instead of any of these session facts.

use super::*;

const ALIASES: &str = "
    SELECT j.value->>0,j.value->>2,a.bound_session
      FROM json_each(?1) j CROSS JOIN session_alias a INDEXED BY session_alias_host
      ON a.host_session=j.value->>2 AND a.runner=j.value->>1
    UNION ALL
    SELECT j.value->>0,j.value->>2,a.host_session
      FROM json_each(?1) j CROSS JOIN session_alias a INDEXED BY session_alias_bound
      ON a.bound_session=j.value->>2 AND a.runner=j.value->>1";

const SUBJECTS: &str = "
    SELECT j.value->>0,j.value->>2,f.subject_runner,f.subject_harness,f.subject_session
      FROM json_each(?1) j CROSS JOIN attribution_fact f INDEXED BY attribution_fact_session
      ON f.subject_kind='session' AND f.subject_runner=j.value->>1 AND f.subject_session=j.value->>2
    UNION
    SELECT j.value->>0,j.value->>2,f.subject_runner,f.subject_harness,f.subject_session
      FROM json_each(?1) j CROSS JOIN attribution_session_ref r
      ON r.runner=j.value->>1 AND r.session_ref=j.value->>2
      CROSS JOIN attribution_fact f ON f.fact_id=r.fact_id AND f.subject_kind='session'";

fn candidates_sql() -> String {
    format!(
        "SELECT {COLUMNS},f.subject_runner,f.subject_harness,f.subject_session
           FROM json_each(?1) j CROSS JOIN attribution_fact f INDEXED BY attribution_fact_session
           ON f.subject_kind='session' AND f.subject_runner=j.value->>0
              AND f.subject_harness=j.value->>1 AND f.subject_session=j.value->>2
           WHERE {VALID_CORRECTION}"
    )
}

fn names_json<'a>(names: impl Iterator<Item = &'a Pair>) -> String {
    let keys: Vec<_> = names
        .flat_map(|(runner, name)| {
            let (first, second) = spellings(runner);
            std::iter::once((runner, first, name))
                .chain((first != second).then_some((runner, second, name)))
        })
        .collect();
    serde_json::to_string(&keys).expect("session keys serialize as strings")
}

impl Resolver {
    /// Preload only session evidence. Run precedence, placement at the call's
    /// time and which names are recorded as inputs still belong to resolve.
    pub(crate) fn prefetch_sessions<'a>(
        &mut self,
        conn: &Connection,
        sessions: impl Iterator<Item = (&'a str, &'a str)>,
    ) {
        let seeds = sessions
            .map(|(runner, name)| (normalized_runner(runner), name))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|(runner, name)| (runner.to_owned(), name.to_owned()))
            .collect();
        // A preloaded name may never be used (for example if a call's run
        // wins). Only point resolution of evidence actually used may report
        // an error. On a preload failure, missing cache entries are read there.
        let _ = self.prefetch_session_names(conn, &seeds).and_then(|()| {
            let mut parents = BTreeSet::new();
            for key in &seeds {
                for name in self.components.0[key].iter() {
                    let Some(id) = self.names[&(key.0.clone(), name.clone())] else {
                        continue;
                    };
                    if let Some(
                        parent @ Subject::Session {
                            runner: Some(runner),
                            ..
                        },
                    ) = &self.winners[id].parent
                    {
                        parents.extend(
                            parent
                                .names()
                                .into_iter()
                                .map(|name| (normalized_runner(runner).to_owned(), name)),
                        );
                    }
                }
            }
            self.prefetch_session_names(conn, &parents)
        });
    }

    fn prefetch_session_names(
        &mut self,
        conn: &Connection,
        seeds: &BTreeSet<Pair>,
    ) -> Result<(), String> {
        self.components.prefetch(conn, seeds)?;
        let mut names = BTreeMap::<Pair, BTreeSet<SessionSubject>>::new();
        for key in seeds {
            for name in self.components.0[key].iter() {
                let key = (key.0.clone(), name.clone());
                if !self.names.contains_key(&key) {
                    names.entry(key).or_default();
                }
            }
        }
        if names.is_empty() {
            return Ok(());
        }
        let mut statement = sql(conn.prepare_cached(SUBJECTS))?;
        let rows = sql(statement.query_map([names_json(names.keys())], |row| {
            Ok((
                (row.get(0)?, row.get(1)?),
                (row.get(2)?, row.get(3)?, row.get(4)?),
            ))
        }))?;
        let mut groups = BTreeMap::<SessionSubject, Vec<Candidate>>::new();
        for row in rows {
            let (key, subject) = sql(row)?;
            if !self.groups.contains_key(&subject) {
                groups.entry(subject.clone()).or_default();
            }
            names
                .get_mut(&key)
                .expect("subject read for a requested name")
                .insert(subject);
        }
        self.prefetch_groups(conn, groups)?;
        for (key, subjects) in names {
            let best = subjects.into_iter().fold(None, |best, subject| {
                self.newer(best, self.groups[&subject])
            });
            self.names.insert(key, best);
        }
        Ok(())
    }

    fn prefetch_groups(
        &mut self,
        conn: &Connection,
        mut groups: BTreeMap<SessionSubject, Vec<Candidate>>,
    ) -> Result<(), String> {
        if groups.is_empty() {
            return Ok(());
        }
        let keys = serde_json::to_string(&groups.keys().collect::<Vec<_>>())
            .expect("session subjects serialize as strings");
        let mut statement = sql(conn.prepare_cached(&candidates_sql()))?;
        let rows = sql(statement.query_map([keys], |row| {
            Ok((
                (row.get(14)?, row.get(15)?, row.get(16)?),
                Candidate::read(row)?,
            ))
        }))?;
        for row in rows {
            let (subject, candidate) = sql(row)?;
            groups
                .get_mut(&subject)
                .expect("candidate read for a requested subject")
                .push(candidate);
        }
        for (subject, candidates) in groups {
            let id = self.keep(winner(candidates));
            self.groups.insert(subject, id);
        }
        Ok(())
    }
}

impl Components {
    fn prefetch(&mut self, conn: &Connection, seeds: &BTreeSet<Pair>) -> Result<(), String> {
        let mut next: BTreeSet<_> = seeds
            .iter()
            .filter(|key| !self.0.contains_key(*key))
            .cloned()
            .collect();
        if next.is_empty() {
            return Ok(());
        }
        let mut edges = HashMap::<Pair, Vec<String>>::new();
        let mut statement = sql(conn.prepare_cached(ALIASES))?;
        while !next.is_empty() {
            let wave = std::mem::take(&mut next);
            for key in &wave {
                edges.insert(key.clone(), Vec::new());
            }
            let rows = sql(statement.query_map(
                [names_json(wave.iter())],
                |row| -> rusqlite::Result<(Pair, String)> {
                    Ok(((row.get(0)?, row.get(1)?), row.get(2)?))
                },
            ))?;
            for row in rows {
                let (key, neighbor) = sql(row)?;
                let other = (key.0.clone(), neighbor.clone());
                if !edges.contains_key(&other) {
                    next.insert(other);
                }
                edges
                    .get_mut(&key)
                    .expect("alias read for a requested name")
                    .push(neighbor);
            }
        }
        for (runner, name) in seeds {
            let Some(neighbors) = edges.remove(&(runner.clone(), name.clone())) else {
                continue;
            };
            let mut members = BTreeSet::from([name.clone()]);
            let mut stack = neighbors;
            while let Some(other) = stack.pop() {
                if let Some(neighbors) = edges.remove(&(runner.clone(), other.clone())) {
                    members.insert(other);
                    stack.extend(neighbors);
                }
            }
            self.remember(runner, members);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::StatementStatus;

    #[test]
    fn resolver_session_batches_seek_evidence_without_repreparing_on_bind() {
        let conn = crate::test_support::conn();
        let aliases = [
            "SEARCH a USING COVERING INDEX session_alias_host",
            "SEARCH a USING COVERING INDEX session_alias_bound",
        ];
        let name = "SEARCH f USING INDEX attribution_fact_session (subject_runner=? AND subject_session=?)";
        let subjects = [
            name,
            "SEARCH r USING PRIMARY KEY (runner=? AND session_ref=?)",
            "SEARCH f USING PRIMARY KEY (fact_id=?)",
        ];
        let groups = [name, "SEARCH p USING PRIMARY KEY (fact_id=?)"];
        for (sql, expected) in [
            (ALIASES, aliases.as_slice()),
            (SUBJECTS, subjects.as_slice()),
            (&candidates_sql(), groups.as_slice()),
        ] {
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap()
                .query_map(["[]"], |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
                .join("\n");
            for step in expected {
                assert!(plan.contains(step), "missing {step}\n{plan}");
            }
            let mut statement = conn.prepare(sql).unwrap();
            for keys in [
                "[]",
                r#"[["runner","runner","name"]]"#,
                r#"[["runner","runner","other"],["thalamus","thalamus","chat"]]"#,
            ] {
                let mut rows = statement.query([keys]).unwrap();
                while rows.next().unwrap().is_some() {}
            }
            assert_eq!(statement.get_status(StatementStatus::RePrepare), 0, "{sql}");
        }
    }
}
