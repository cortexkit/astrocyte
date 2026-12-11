# Cingulate requester samples for budget cards

These are unmodified handler samples from the Cingulate repository
(`cortexkit/cingulate`), version 0.42.0, commit `1878c8d`.
Astrocyte files `kind: consent`, not `flow_decision`. The no-answer samples
pin the common field and reply envelopes. The text samples pin the refusal
for sending install-only `dry_run_text` on generic consent; budget cards use
the common `facts` field instead.

| Upstream vector set | Files used |
| --- | --- |
| `consent-card-no-answer-v1` | `file-request.json`, `file-reply.json`, `requester-get-reply.json` |
| `consent-card-text-v1` | `dry-run-text-on-consent-request.json`, `dry-run-text-on-consent-reply.json` |
