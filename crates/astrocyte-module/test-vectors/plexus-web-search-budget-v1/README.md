# Captured Plexus Spending Tracker requests

`budget.verdict.request.json` and `budget.release.request.json` are real SUBC
management request frame bodies captured at the stand-in `astrocyte` in the
Plexus conformance test `search_budget::live_daemon_web_search_budget_verdicts_attribution_and_outages`.
The final newline is added for the files. The wire method's body is the
`params` member; both files keep the `method`/`params` envelope for replay.

The pair comes from one Exa search attempt: routing supplied USD 0.01 per
request and USD 0.001 per result, and the prepared search requested at most
five results. The reply used the published allow-with-hold sample with hold id
`example-hold`. The fixture then made the provider credential unavailable, so
the attempt did not reach the provider and Plexus released that hold. The
agent id is the daemon-stamped worker's `on_behalf_of_agent`; the project id
is from the same scope stamp. The numbers and identities are synthetic test
data, and no search text or credential material is present.

When replaying, arrange for the owner to place a hold on the verdict. Release
the hold id returned by that owner if it differs from `example-hold`.
