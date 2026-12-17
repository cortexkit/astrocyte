# thalamus-payer-no-charge-basis-v1

Payer rows (`payer_record`, every column, as `json_object` reads them) from Thalamus at
commit `04b54065f` on the task branch `alfonso/task/bg_b9d61388ac37420b-…`. Rows Thalamus
makes itself no longer carry a `charge_basis`. They name the paying sign-in by
`auth_selection`, set to the vault's exact credential id. The sign-in method is the part
before the first `:` (`oauth`, `apikey`). A sign-in plugin's own `charge_basis` is still
stored as the plugin sent it.

Recorded on the Linux build server with
`THALAMUS_PAYER_NO_CHARGE_BASIS_SAMPLES=<dir>` set. Each file is written by the test named
below, which reads the row back from a real payer store after the real handlers wrote it.

| File | Row | `auth_selection` | `charge_basis` | Written by |
|---|---|---|---|---|
| `claude-code-main.json` | Claude Code `main`, company gateway credential (metered before this change) | `apikey:anthropic-gw-acme` | null | `runner::tests_claude_code_real::real_claude_code_uses_a_per_credential_company_gateway_and_writes_its_payer_row` (real Claude Code 2.1.346, loopback company gateway; gateway → runner intake → payer store) |
| `claude-code-refused.json` | Claude Code `main`, the request the provider refused | `oauth:anthropic:two` | null | `runner::tests_claude_code_real::payer_refusal_sample::real_claude_code_records_refusal_and_retry_payer_sample` (real Claude Code, loopback model) |
| `claude-code-refusal-retry.json` | Claude Code `main`, its credited fallback retry | `oauth:anthropic:two` | null | same test |
| `claude-code-fork.json` | Claude Code `fork_answer`; the head's login has plan `max` (`subscription_included` before this change) | `oauth:anthropic:one` | null | `runner::tests_claude_code::forks::each_answered_fork_request_is_billed_once_under_the_forks_declared_session` (runner fork ops → gateway fork lane → payer store; stand-in provider) |
| `claude-code-keep-warm.json` | Claude Code `keep_warm`; the login has plan `max_20x` (`subscription_included` before this change) | `oauth:anthropic:one` | null | `claude_code::gateway::warm::tests::a_due_warm_resends_the_last_request_and_keeps_the_cache` (the gateway's warmer builds the report; it goes through the runner store's billing intake into a fresh payer store) |
| `plugin-reported-main.json` | OpenCode `main` from a sign-in plugin's billing report, joined to its stored row | `cred-1` (the plugin's own value) | `subscription_included` (as the plugin sent it) | `runner::store::payer_queue_tests::a_plugin_reported_charge_basis_is_stored_as_sent` (runner store intake → payer store; stand-in report) |

Pi fork rows (`fork_answer`, harness `pi`) are not in this set and are unchanged. They copy
`auth_selection` and `charge_basis` from the head's newest payer row, which the Pi sign-in
plugin reported, and that plugin's `auth_selection` is its own selection (for example
`["local","<hash>","<uuid>",1]`), not a vault credential id. Once the plugin stops sending
`charge_basis`, the copied value is null too.

Ids, sessions, models and counts come from test stand-ins; `recorded_at_ms` is the clock of
the run (or a test clock). `SHA256SUMS` covers every JSON file here.
