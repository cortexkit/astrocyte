# Spending Tracker withdraw samples, v1

Served samples of Spending Tracker (`reserved:astrocyte`) withdrawing its own
spending cards through the real handler. Every case files the verbatim
`rule-ask` media filing from
`../consent-requester-astrocyte-media-v1.3/filing-rule-ask.json` (astrocyte tag
`budget-media-v1.6`, commit `bb303b9a92047fb5dd32d275fb5454343222b18b`),
which carries no `require_presence` member, so the paired-phone `allow_once`
answer settles with no presence mark and no `operator.confirm` prompt.

Each case runs in its own isolated store with a fresh card, so every id is
`el_1`. The clock starts at 10,000 ms and the store's change-log instance is
pinned to `0123456789abcdef0123456789abcdef`, so the recorded bytes are
reproducible. Routes come only from the daemon stamp, never from a request
body. The filer is `reserved:astrocyte` with a fixed provider session. The
paired phone route is `reserved:callosum` with harness
`fed-phone:11111111111111111111111111111111` through Connected Devices,
federated peer class `phone`, with the production build mark
(`peer_build: "production"`) the existing phone samples carry.

The four cases pin the
[withdraw half of the requester contract](../../docs/contracts/consent-requester-v1.md#updating-or-withdrawing-an-open-card):
a pending card becomes `withdrawn` with settlement time and no
`answered_choice_id`; an already-settled card is returned unchanged because
the first settlement wins; and an unknown id is refused `elicitation_not_owner`
like any id outside this route's owner.

| Case | What happens |
|---|---|
| `withdraw-pending` | File, then `consent.withdraw` from `reserved:astrocyte`: the requester record has `state: "withdrawn"` with settlement time and no `answered_choice_id`. The requester's `consent.get` returns the same withdrawn record. A paired-phone `consent.answer` sent after the withdraw settles nothing: it returns `ok: false` with `code: "conflict"` and the withdrawn card, a normal reply rather than a transport refusal. |
| `answered-then-withdraw` | File, then the paired phone answers `allow_once` (the card needs no presence check), then `consent.withdraw`: the reply is the existing answered record unchanged, with `state: "answered"` and `answered_choice_id: "allow_once"`. A withdraw cannot reverse an answer. |
| `withdraw-twice` | File, withdraw, then withdraw again: the second reply is the same withdrawn record as the first. |
| `withdraw-unknown` | Withdraw `el_missing` in a store that holds no card: the refusal `elicitation_not_owner`, recorded as the `code`/`message` pair the handler returns for an id outside this route's owner. |

| Files | What they show |
|---|---|
| `filing-rule-ask.json` | Verbatim upstream media rule-ask filing both media cases file (input for every card here). |
| `withdraw-pending-filing-{request,reply}.json` | Filing the card as `reserved:astrocyte`; reply carries the new id. |
| `withdraw-pending-withdraw-{request,reply}.json` | Requester `consent.withdraw` on the pending card; reply is the withdrawn record. |
| `withdraw-pending-requester-get-{request,reply}.json` | Requester `consent.get` after the withdraw; the same withdrawn record. |
| `withdraw-pending-phone-answer-{request,reply}.json` | Paired-phone `consent.answer` after the withdraw; `ok: false`, `code: "conflict"`, with the withdrawn card. |
| `answered-then-withdraw-filing-{request,reply}.json` | Filing the card as `reserved:astrocyte`; reply carries the new id. |
| `answered-then-withdraw-phone-answer-{request,reply}.json` | Paired-phone `consent.answer` with `allow_once`; settles the card with no presence mark. |
| `answered-then-withdraw-withdraw-{request,reply}.json` | Requester `consent.withdraw` on the answered card; reply is the answered record unchanged. |
| `withdraw-twice-filing-{request,reply}.json` | Filing the card as `reserved:astrocyte`; reply carries the new id. |
| `withdraw-twice-withdraw-{request,reply}.json` | Requester `consent.withdraw` on the pending card; reply is the withdrawn record. |
| `withdraw-twice-withdraw-again-{request,reply}.json` | Requester `consent.withdraw` on the withdrawn card; the same withdrawn record. |
| `withdraw-unknown-withdraw-request.json` | Requester `consent.withdraw` for `el_missing`, which names no card. |
| `withdraw-unknown-withdraw-refusal.json` | The `elicitation_not_owner` refusal for that id. |
| `SHA256SUMS` | Hashes of every JSON file and this README. |
| `README.md` | This index and reproduction instructions. |

Requests are complete management call bodies. Successful replies are the
handler's exact JSON response bytes, and the refusal file is the exact
`code`/`message` pair the handler returns. See the
[requester contract](../../docs/contracts/consent-requester-v1.md#updating-or-withdrawing-an-open-card)
for admission and identity and the
[phone contract](../../docs/contracts/consent-phone-v1.md) for the answer
readback.

The integration test regenerates every file and checks the exact file set and
bytes, including `SHA256SUMS`. To write a new set after changing the handler:

```sh
CK_EMIT_ASTROCYTE_WITHDRAW_VECTORS=1 cargo test --locked -p cingulate-vectors --test consent_requester_astrocyte astrocyte_withdraw_cards_match_real_handler -- --exact
```
