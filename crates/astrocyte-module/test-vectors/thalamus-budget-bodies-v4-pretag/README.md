# thalamus-budget-bodies-v4

`budget.verdict` requests of runs that began without a hold, when the person sets the first spending
limit while the work runs. The owner lists `budget-unpriced/v1` and `budget-unpriced-extend/v1`. v2
stays valid for an owner that takes only amounts: there the first question is about zero.

`requests.json` holds the bodies by name:

- `without-a-hold`: a run on a sign-in that is paid by use has no hold. Before each main step it
  asks whether a limit applies by now. What the step will cost isn't known, so `est_cost_nanos` is
  absent, and a limit that is already reached refuses the step or asks the person. `request_id` is
  the id under which routing admitted the run. An `allow` with a hold counts for this step, too.
- `on-the-new-hold`: a later step on that hold whose price isn't known.
- `next-step`: a later step with a price, as in every run with a hold.

An owner that lists `budget-run-approval/v1` also gets `run_id` (see v3). The request ids are made
up. All else is as sent, by the tests `a_limit_set_in_the_middle_of_a_run_holds_from_its_next_step`
and `a_first_step_that_finds_its_hold_is_asked_about_once`.
