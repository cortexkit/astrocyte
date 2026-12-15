# Spending Tracker card wait (`budget-card-wait-v1`)

These are synthetic JSON frame bodies for a search that crosses the $1.00 daily
limit with a $2.00 estimate on January 1, 2026 UTC. Spender principals are shown
beside requests; the daemon supplies them at route bind, not in the params.
Card and hold IDs are fixed example values. Use the actual IDs returned by the
Spending Tracker when making calls.

| Sample | Meaning |
| --- | --- |
| `search-card.json` | The verdict waits for approval. The card says that an approval covers only this search, including when the agent later resumes it. |
| `withdraw-other-spender.json` | A different spender cannot withdraw the open card. |
| `withdraw-unknown.json` | No card exists for this request ID. |
| `withdraw-pending.json` | The spender that asked for the verdict withdraws its open card. |
| `fresh-check.json` | The same request ID is checked fresh after withdrawal. The limit still applies, so this check files a different card. |
| `withdraw-approved.json` | The person has already approved the second card. Withdrawal loses and the next verdict allows the request. |

Verify the pinned bytes with `sha256sum --check SHA256SUMS`. See
[SOURCE.md](SOURCE.md) for regeneration.
