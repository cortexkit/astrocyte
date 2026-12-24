# Cache history v1

How an app reads a chat back to its start with `usage.cache.steps`: the exact bytes
of the operation's handler for a chat on Model Runner (`harness` is `broca`) in three
pages and a chat of Oh My Pi in two. All names, times and counts are invented.

The app asks for the newest steps, and then for the steps before the `cursor` of the
first one it has, while `earlier_steps` is true. A step's values are those of one read
of the whole chat, on every page.

The chat on Model Runner also has the sum of a whole run from before its attempts were
recorded one by one, and one attempt that two models answered. Neither is a step: they
are in no file, and no step is compared with them. A step's `step_ref` is the attempt's
id, as in the live feed. `finish` is how the attempt ended: `completed`, `cancelled`,
`cut` when some content had arrived, or `failed`. There is no `context_limit`.

| File | Request parameters | Shows | SHA-256 |
| --- | --- | --- | --- |
| `reply-model-runner-1-newest.json` | `{"harness":"broca","limit":2,"session":"ses_ck_runner_chat"}` | The newest two attempts, a cancelled one and one on another model that lost the cache. `earlier_steps` is true. Both are also in the live feed, so they carry its evidence, and the lost cache has a `cause`. | `cd342432b35fe8627132a03a264fc97702d6e3714b0a516472e381607d3a8b7c` |
| `reply-model-runner-2-middle.json` | `{"before_cursor":8,"harness":"broca","limit":2,"session":"ses_ck_runner_chat"}` | The two attempts before them: one that failed without counts, and one that was cut, with an estimated output. | `c2966e14b18fa3d7da357f5874d511f977626674b9aae30918cfe176f787e2b3` |
| `reply-model-runner-3-oldest.json` | `{"before_cursor":4,"harness":"broca","limit":2,"session":"ses_ck_runner_chat"}` | The start of the chat: `earlier_steps` is false, and the first step is a `cold_start`, the verdict of a chat's first step. The second one asked for the fast level, and its reply says `priority`, the provider's own word for it. | `4e45ffd8a2fbeb89aadeb93ab1818a9bc305f6b869f6b558b73206c6c602858e` |
| `reply-omp-1-newest.json` | `{"harness":"omp","limit":2,"session":"ses_ck_omp_chat"}` | The newest two steps of a chat of Oh My Pi, which has three steps with a time and one without. Every page counts the step without a time and none places it. | `0b22aa41ee57eac9bcfa350376af663c799c397523bfe6ac06ec17dbbf9a0187` |
| `reply-omp-2-oldest.json` | `{"before_cursor":11,"harness":"omp","limit":2,"session":"ses_ck_omp_chat"}` | The step before them. It has the same time as the step it comes before. | `220ac29bc3b8d120787a2224fdb9369bed792189c939f2997a6bd58d0a058316` |
| `rejected/reply-unknown-cursor.json` | `{"before_cursor":9999,"harness":"omp","limit":2,"session":"ses_ck_omp_chat"}` | `before_cursor` names no step. | `2b42e234b103a71e5ad42511211043383355180543f248e14729a4ce75308926` |
| `rejected/reply-cursor-of-another-chat.json` | `{"before_cursor":4,"harness":"omp","limit":2,"session":"ses_ck_omp_chat"}` | `before_cursor` is a step of the chat on Model Runner. | `c82c66b8f109322d071ad2965f4a3e383608f0258e701670c9570096d5684bf4` |
| `rejected/reply-cursor-of-an-undated-step.json` | `{"before_cursor":12,"harness":"omp","limit":2,"session":"ses_ck_omp_chat"}` | `before_cursor` is the step without a time, which has no place to go back from. | `a6671e900179d63955dafc530dc185b01eb099e34c26913e06993ed16479e903` |
| `rejected/reply-both-cursors.json` | `{"after_cursor":11,"before_cursor":11,"harness":"omp","limit":2,"session":"ses_ck_omp_chat"}` | `before_cursor` together with `after_cursor`. | `95d0d96d4e03fc7617f4ce85d29ec1de31bf58d6131af31b168a03ae6ba8428e` |
| `request-before-cursor.json` | `{"before_cursor":8,"harness":"broca","limit":2,"session":"ses_ck_runner_chat"}` | The whole request frame of the middle page. | `5ccefb8f3de5c72dc5f04fa2ab9403635134481ce219a978b1d704b45057b189` |

Regenerate with `ASTROCYTE_REGENERATE_CACHE_HISTORY=1 cargo test --workspace --locked
--lib cache_history_samples`. Without the switch the test compares every file, this one
included. Once a Git tag names the set, its bytes stay as they are, and a change gets a
new folder.
