//! The drive letter of a Windows project folder.
//!
//! Windows doesn't distinguish `c:\` from `C:\`, and one program can write both:
//! VS Code starts Claude Code with a small letter, a terminal with a capital one.
//! The ledger stores the capital letter, so that one folder is one project. Only
//! the letter is folded. The rest of a path keeps its case, because a folder can
//! be made to distinguish case.
//!
//! Calls recorded before that keep the letter they came with.

/// Whether `path` begins with a drive: one letter, a colon and a slash or
/// backslash.
pub(crate) fn has_drive(path: &str) -> bool {
    matches!(path.as_bytes(), [letter, b':', b'/' | b'\\', ..] if letter.is_ascii_alphabetic())
}

/// `path` with a capital drive letter, or `None` if it is right as it is.
pub(crate) fn with_capital_drive(path: &str) -> Option<String> {
    if !has_drive(path) {
        return None;
    }
    let mut folded = path.to_owned();
    folded[..1].make_ascii_uppercase();
    (folded != path).then_some(folded)
}

/// Whether two paths are equal, or differ only in the case of the drive letter.
pub(crate) fn same(left: Option<&str>, right: Option<&str>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => {
            left == right
                || (has_drive(left)
                    && has_drive(right)
                    && left[..1].eq_ignore_ascii_case(&right[..1])
                    && left[1..] == right[1..])
        }
        (left, right) => left == right,
    }
}

/// The values of a filter by project, with both spellings of a drive letter. The
/// ledger can hold a folder's older calls under the small letter.
pub(crate) fn both_spellings(values: &[Option<String>]) -> Vec<Option<String>> {
    let mut spellings = Vec::with_capacity(values.len());
    for value in values {
        spellings.push(value.clone());
        if let Some(path) = value.as_deref().filter(|path| has_drive(path)) {
            for letter in [
                path[..1].to_ascii_uppercase(),
                path[..1].to_ascii_lowercase(),
            ] {
                let spelling = Some(letter + &path[1..]);
                if !spellings.contains(&spelling) {
                    spellings.push(spelling);
                }
            }
        }
    }
    spellings
}

#[cfg(test)]
mod tests {
    use crate::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest, RecordDisposition};
    use crate::test_support::conn;
    use rusqlite::{params, Connection};

    fn call(producer_ref: &str, project_root: &str) -> EventRecordRequest {
        serde_json::from_value(serde_json::json!({
            "producer":"claude-code","producer_ref":producer_ref,"project_root":project_root,
            "occurred_at_ms":1_000,"charge_basis":"unknown",
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture",
                "quantity_units":12,"quantity_exponent":0}]
        }))
        .unwrap()
    }

    fn record(conn: &mut Connection, request: &EventRecordRequest) -> RecordDisposition {
        let tx = conn.transaction().unwrap();
        let outcome = record_event_in_tx(&tx, request, 2_000, DeliveryPath::Read).unwrap();
        tx.commit().unwrap();
        outcome.disposition
    }

    /// The rows an earlier version wrote for `request`, with the path as it came.
    fn record_as_before(conn: &Connection, request: &EventRecordRequest) {
        let id = crate::event_id(&request.producer, None, &request.producer_ref).unwrap();
        conn.execute(
            "INSERT INTO usage_event(event_id,producer,producer_ref,project_root,
                 occurred_at_ms,recorded_at_ms,charge_basis,pricing_generation)
             VALUES (?1,?2,?3,?4,?5,1500,'unknown',0)",
            params![
                id,
                request.producer,
                request.producer_ref,
                request.project_root,
                request.occurred_at_ms
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
             SELECT event_key,'input','token','billed','fixture',12,0
             FROM usage_event WHERE event_id=?1",
            [id],
        )
        .unwrap();
    }

    fn roots(conn: &Connection) -> Vec<String> {
        conn.prepare("SELECT project_root FROM usage_event ORDER BY producer_ref")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    fn rejected(conn: &Connection) -> i64 {
        conn.query_row("SELECT COUNT(*) FROM rejected_delivery", [], |row| {
            row.get(0)
        })
        .unwrap()
    }

    #[test]
    fn a_new_call_is_recorded_with_a_capital_drive_letter() {
        let mut conn = conn();
        for (index, (path, stored)) in [
            ("c:/Work/Repo", "C:/Work/Repo"),
            (r"d:\Work\Repo", r"D:\Work\Repo"),
            ("C:/Work/repo", "C:/Work/repo"),
            // None of these begins with a drive.
            ("/c:/work", "/c:/work"),
            ("c:work", "c:work"),
            ("cc:/work", "cc:/work"),
            ("é:/work", "é:/work"),
            ("//server/share", "//server/share"),
            ("c", "c"),
        ]
        .into_iter()
        .enumerate()
        {
            let request = call(&index.to_string(), path);
            assert_eq!(record(&mut conn, &request), RecordDisposition::Recorded);
            assert_eq!(roots(&conn)[index], stored);
            // The next start reads the call with the letter it was written with.
            assert_eq!(
                record(&mut conn, &request),
                RecordDisposition::ExactRedelivery,
                "{path}"
            );
        }
        assert_eq!(rejected(&conn), 0);
    }

    #[test]
    fn a_call_recorded_with_a_small_drive_letter_stays_the_same_call() {
        let mut conn = conn();
        let request = call("a", "c:/Work/Repo");
        record_as_before(&conn, &request);
        for path in ["c:/Work/Repo", "C:/Work/Repo"] {
            let again = record(&mut conn, &call("a", path));
            assert_eq!(again, RecordDisposition::ExactRedelivery, "{path}");
        }
        assert_eq!(roots(&conn), ["c:/Work/Repo"]);
        assert_eq!(rejected(&conn), 0);

        // Any other difference is still a contradiction.
        for path in ["c:/work/Repo", "D:/Work/Repo"] {
            let other = record(&mut conn, &call("a", path));
            assert_eq!(other, RecordDisposition::QuarantinedRedelivery, "{path}");
        }
        assert_eq!(rejected(&conn), 2);
    }

    /// A report still lists an older call under the letter it came with. Choosing
    /// either row finds the calls of both.
    #[test]
    fn a_report_filter_finds_both_spellings_of_a_drive() {
        let mut conn = conn();
        record_as_before(&conn, &call("a", "c:/Work/Repo"));
        record(&mut conn, &call("b", "c:/Work/Repo"));
        record(&mut conn, &call("c", "c:/Work/Other"));
        let projects = |filter: &str| {
            let request = serde_json::from_value(serde_json::json!({
                "grain":"day","timezone":"UTC","grouping":["project"],
                "from_ms":0,"to_ms":86_400_000,"where":{"project":[filter],"origin":["unmanaged"]}
            }))
            .unwrap();
            let report = crate::report::spend_report(&conn, &request, 10_000).unwrap();
            let mut projects: Vec<_> = report
                .rows
                .iter()
                .map(|row| row.grouping["project"].clone().unwrap())
                .collect();
            projects.sort();
            projects
        };
        for filter in ["c:/Work/Repo", "C:/Work/Repo"] {
            assert_eq!(projects(filter), ["C:/Work/Repo", "c:/Work/Repo"]);
        }
        assert_eq!(projects("C:/Work/Other"), ["C:/Work/Other"]);
        assert!(projects("C:/work/repo").is_empty());
    }

    #[test]
    fn worker_folders_merge_old_drive_case_but_keep_the_recorded_separators() {
        use crate::report::{spend_report, ReportRequest, WorkerFoldersMode};
        use sha2::{Digest, Sha256};

        let mut conn = conn();
        record_as_before(&conn, &call("a", r"c:\Work\Repo"));
        record(&mut conn, &call("b", r"C:\Work\Repo"));
        record(&mut conn, &call("slash", "C:/Work/Repo"));
        let hash = format!("{:x}", Sha256::digest(br"c:\Work\Repo"));
        let checkout = format!(r"D:\workers\{}\bg_x", &hash[..16]);
        record(&mut conn, &call("checkout", &checkout));
        let mut request: ReportRequest = serde_json::from_value(serde_json::json!({
            "grain":"day","timezone":"UTC","grouping":["project"],
            "from_ms":0,"to_ms":86_400_000,"where":{"origin":["unmanaged"]}
        }))
        .unwrap();
        let legacy = spend_report(&conn, &request, 10_000).unwrap();
        assert_eq!(legacy.rows.len(), 4);
        request.worker_folders = Some(WorkerFoldersMode::InRepository);
        let folded = spend_report(&conn, &request, 10_000).unwrap();
        assert_eq!(folded.rows.len(), 2);
        let merged = folded
            .rows
            .iter()
            .find(|r| r.grouping["project"].as_deref() == Some(r"C:\Work\Repo"))
            .unwrap();
        assert_eq!(merged.events_total, 3);
        assert_eq!(merged.worker_checkouts, 1);
        for path in [r"c:\Work\Repo", r"C:\Work\Repo"] {
            request
                .filters
                .insert("project".into(), vec![Some(path.into())]);
            let filtered = spend_report(&conn, &request, 10_000).unwrap();
            assert_eq!(filtered.rows, std::slice::from_ref(merged));
        }
    }
}
