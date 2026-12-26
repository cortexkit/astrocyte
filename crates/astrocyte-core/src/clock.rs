//! Ages measured on the wall clock, which a person or a time server can set back.

/// Whether something that last happened at `last` is due again after `interval`.
/// It is due if it never happened, and also if `last` lies in the future: the
/// clock was set back since, and waiting would last until it has caught up.
pub fn due(last: Option<i64>, interval: i64, now: i64) -> bool {
    last.is_none_or(|last| last > now || now.saturating_sub(last) >= interval)
}

#[cfg(test)]
mod tests {
    use super::due;

    #[test]
    fn a_time_in_the_future_is_due() {
        assert!(due(None, 60, 100));
        assert!(!due(Some(41), 60, 100));
        assert!(due(Some(40), 60, 100));
        assert!(!due(Some(100), 60, 100));
        assert!(due(Some(101), 60, 100));
    }
}
