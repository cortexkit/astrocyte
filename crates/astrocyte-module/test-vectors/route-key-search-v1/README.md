# Spending Tracker key search

`pairs.json` records synthetic JSON frame bodies from the queued `route.account_for` handler. Each case lists the runner's bound capabilities and the Tracker's provided capabilities. Within each step, send the runner request first, then replay each Tracker question and its response in array order, then read the runner reply. `answer: null` means the Tracker sent no frame; it is not a JSON response body. Omitted members in frame bodies stay omitted.

- `missing-alternate`: A refuses, B sends nothing, and the repeat asks the identical B question. Only a binding with both `spend-check-wait/v1` and `account-final-on-resume/v1` gets `spend_check_unavailable`; each partial binding gets the legacy refusal. The older Tracker gets one ordinary A question per attempt.
- `missing-final`: after A and B refuse, Routing omits `card` on the final question to A so the Tracker can open an approval card. That question receives no answer, then repeats exactly. The older Tracker gets one ordinary A question per attempt.
- `limit-reached`: the strict Tracker refuses both keys with `card: "never"`. The retry asks A and B in order again, since either key's limit could have been raised. If both still refuse, the reply names A's limit. Only a runner with `spend-keys-exhausted/v1` gets `spend_limit_reached.detail.keys_exhausted`. The older Tracker refuses A; since B was not checked, the reply cannot claim exhaustion.
- `no-other-key`: the first admission gets a hold on A. The second names that admission and lists A in `other_key.limited_keys`; the Tracker then refuses B at B's own limit. Both bindings get `no_other_key.detail.keys_exhausted` with either Tracker, including on the repeat.
- `wider-limit`: a project refusal ends the search; the final and replay questions name B on the strict Tracker. The older Tracker sees one ordinary A question per attempt. No reply claims exhaustion.

Verify the packet from this directory with `sha256sum --check SHA256SUMS`.

## Independent reader replay

| Reader | Result |
| --- | --- |
| Runner | Model Runner 0.4.300 and its private wait reader c41eec78, 30 December, all 48 replies read safely; neither asks for another key yet |
| Spending Tracker | 0.1.0, 0.1.4 and 6f766c33 (0.1.5), 30 December, no difference |

The independent reader results above are from the capture before the strict `limit-reached` retry began rechecking both keys. The revised frames were recorded through Routing.
