//! An activation whose journal came in parts.
//!
//! A journal too large for one message is sent to a worker that says it
//! reads parts (`reads_journal_parts`) as its first part, with the last
//! entry of the whole (`journal_end_entry_id`). The worker reads the entries
//! after the ones it has with `ReadActivationJournal`, page by page, and
//! joins them on before anything else sees the activation, so the kernel and
//! the language SDK always get one whole journal.
//!
//! The parts must join exactly: each page's entries number on from the last
//! entry held, and the last page ends at `journal_end_entry_id`. Anything
//! else ([`Broken`]) leaves the activation unread; it is handed back.
//!
//! The entries after are counted from the activation's own: from its last
//! entry, or when it carried none, from `history_after_entry_id` (the
//! entries the process holds for the run), or from the start.

use orcher_proto::orcher::v1::{
    PollWorkflowExecutionResponse, ReadActivationJournalRequest, ReadActivationJournalResponse,
};

/// A page did not join on to the journal read so far.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Broken(pub(crate) String);

impl std::fmt::Display for Broken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Whether `response` carries only the first part of its journal.
pub(crate) fn in_parts(response: &PollWorkflowExecutionResponse) -> bool {
    response.journal_end_entry_id > 0
}

/// The last entry `response` has of its journal so far.
fn held_to(response: &PollWorkflowExecutionResponse) -> i64 {
    response
        .journal
        .last()
        .map_or(response.history_after_entry_id, |entry| entry.entry_id)
}

/// The request for the next page of `response`'s journal, of at most
/// `max_bytes` (0: the engine's own page size).
pub(crate) fn next_page(
    response: &PollWorkflowExecutionResponse,
    namespace: &str,
    identity: &str,
    worker_instance_id: &str,
    max_bytes: u64,
) -> ReadActivationJournalRequest {
    ReadActivationJournalRequest {
        namespace: namespace.to_string(),
        identity: identity.to_string(),
        worker_instance_id: worker_instance_id.to_string(),
        workflow_id: response.workflow_id.clone(),
        execution_id: response.execution_id.clone(),
        stream_entry_id: response.stream_entry_id.clone(),
        after_entry_id: held_to(response),
        max_bytes,
        ..Default::default()
    }
}

/// Joins `page`, whose payloads are opened, on to `response`'s journal.
/// `Ok(true)` once the journal is whole: `journal_end_entry_id` is then
/// cleared, and the activation reads as one sent whole. The page's claim
/// term, when it carries one, becomes the activation's: the read renewed
/// the claim.
pub(crate) fn join(
    response: &mut PollWorkflowExecutionResponse,
    page: ReadActivationJournalResponse,
) -> Result<bool, Broken> {
    let end = response.journal_end_entry_id;
    let after = held_to(response);
    if page.entries.is_empty() {
        return Err(Broken(format!(
            "the engine answered no entries after entry {after}, short of entry {end}"
        )));
    }
    if let Some((i, entry)) = page
        .entries
        .iter()
        .enumerate()
        .find(|(i, entry)| entry.entry_id != after + *i as i64 + 1)
    {
        return Err(Broken(format!(
            "entry {} came where entry {} belongs",
            entry.entry_id,
            after + i as i64 + 1
        )));
    }
    let last = after + page.entries.len() as i64;
    if last > end {
        return Err(Broken(format!(
            "the engine answered entries up to {last}, past the activation's last, {end}"
        )));
    }
    if page.complete != (last == end) {
        return Err(Broken(format!(
            "the engine said the journal was {} at entry {last}, of {end}",
            if page.complete { "whole" } else { "not whole" }
        )));
    }
    if page.claim_term.is_some() {
        response.claim_term = page.claim_term;
    }
    response.journal.extend(page.entries);
    if last == end {
        response.journal_end_entry_id = 0;
    }
    Ok(last == end)
}

#[cfg(test)]
mod tests {
    use super::*;
    use orcher_proto::orcher::v1::JournalEntry;

    /// Entries `from` to `to`; none when `to` is before `from`.
    fn entries(from: i64, to: i64) -> Vec<JournalEntry> {
        (from..to + 1)
            .map(|entry_id| JournalEntry {
                entry_id,
                ..Default::default()
            })
            .collect()
    }

    fn first_part((from, to): (i64, i64), end: i64) -> PollWorkflowExecutionResponse {
        PollWorkflowExecutionResponse {
            workflow_id: "wf".into(),
            execution_id: "run".into(),
            stream_entry_id: "1-0".into(),
            journal: entries(from, to),
            journal_end_entry_id: end,
            ..Default::default()
        }
    }

    fn page((from, to): (i64, i64), complete: bool) -> ReadActivationJournalResponse {
        ReadActivationJournalResponse {
            entries: entries(from, to),
            complete,
            ..Default::default()
        }
    }

    fn ids(response: &PollWorkflowExecutionResponse) -> Vec<i64> {
        response.journal.iter().map(|e| e.entry_id).collect()
    }

    #[test]
    fn pages_join_on_until_the_journal_is_whole() {
        let mut response = first_part((1, 3), 7);
        assert!(in_parts(&response));
        let request = next_page(&response, "ns", "me", "proc", 1024);
        assert_eq!(request.after_entry_id, 3);
        assert_eq!(request.stream_entry_id, "1-0");
        assert_eq!(request.max_bytes, 1024);

        assert_eq!(join(&mut response, page((4, 5), false)), Ok(false));
        assert_eq!(
            next_page(&response, "ns", "me", "proc", 0).after_entry_id,
            5
        );
        let mut last = page((6, 7), true);
        last.claim_term = Some(orcher_proto::prost_types::Duration {
            seconds: 30,
            nanos: 0,
        });
        assert_eq!(join(&mut response, last), Ok(true));
        assert_eq!(ids(&response), (1..=7).collect::<Vec<_>>());
        assert!(!in_parts(&response));
        assert_eq!(response.claim_term.map(|t| t.seconds), Some(30));
    }

    #[test]
    fn an_empty_first_part_reads_on_from_the_entries_held() {
        let mut response = first_part((1, 0), 9);
        response.history_after_entry_id = 6;
        assert_eq!(
            next_page(&response, "ns", "me", "proc", 0).after_entry_id,
            6
        );
        assert_eq!(join(&mut response, page((7, 9), true)), Ok(true));
        assert_eq!(ids(&response), [7, 8, 9]);

        let fresh = first_part((1, 0), 4);
        assert_eq!(next_page(&fresh, "ns", "me", "proc", 0).after_entry_id, 0);
    }

    #[test]
    fn a_page_that_does_not_join_exactly_is_refused() {
        // A gap.
        assert!(join(&mut first_part((1, 3), 7), page((5, 6), false)).is_err());
        // Past the end.
        assert!(join(&mut first_part((1, 3), 5), page((4, 6), true)).is_err());
        // Nothing, short of the end.
        assert!(join(&mut first_part((1, 3), 5), page((4, 3), false)).is_err());
        // Whole too early, or not whole at the end.
        assert!(join(&mut first_part((1, 3), 7), page((4, 5), true)).is_err());
        assert!(join(&mut first_part((1, 3), 5), page((4, 5), false)).is_err());
        // Nothing was joined on.
        let mut response = first_part((1, 3), 7);
        let _ = join(&mut response, page((5, 6), false));
        assert_eq!(ids(&response), [1, 2, 3]);
    }
}
