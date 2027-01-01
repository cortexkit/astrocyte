# A step that a subscription pays from bought credit asks first (Model Runner, planned for 0.4.307, switched off)

Each file holds the whole list of questions that one step sends. All names are synthetic. Recorded at `6725e2751` by `paid_extras_first_and_later_steps_ask_only_for_their_mark` and
`paid_extras_flip_keeps_the_admission_and_checks_only_the_paid_step`; the same bytes are compared in every test run.

- `01-covered-step.request.json`: the plan covers the step. Nothing is asked, as today.
- `02-paid-step.request.json`: Routing's decision carries `paid_credits: true`. The step asks `budget.verdict` as a step with an API key does, with the subscription's sign-in as `credential_id`. `est_cost_nanos` is the
  credit's price from the Model Catalog (`costs[].charge: "provider_credits"`) at the minute of the request. Without such a price the step asks the unpriced question, never with 0.
- `03-covered-to-paid.request.json`: the run began covered and a later step is paid from credit. Its first question is the run's first at all, so it opens the hold under the run's own admission.

## Against today

Until 0.4.306 no step of a subscription asks, whether the plan or bought credit pays. The usage facts don't change: they name `paid_credits` since the version that you accepted as `broca-paid-attempts-v2`.

## What a pass means

You would count such a question into the same limits as the facts of these steps, match the facts to the hold by the run's admission, and treat a run whose steps are partly covered as one hold with only the paid steps in it.
