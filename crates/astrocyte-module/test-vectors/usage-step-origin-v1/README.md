# Selecting steps by origin

`cases.json` shows one Pi chat with an outside step and a later step from
CortexKit. Each operation is called three times: with no origin, with
`"origin":"cortexkit"` and with `"origin":"unmanaged"`. These are the requests
and replies of `step_origin_samples_are_the_served_replies`. The data is invented.

The first two replies in each group are identical. Only the last one includes
the outside step. That step's cache read affects neither the CortexKit hit
ratio nor the verdict of the CortexKit step. The live feed reports the same
`through` cursor for both origins. Start without a cursor when switching.

These three operations take a single string at the top level of `params`.
`spend.report` takes a list of one string in `where.origin` instead. An older
Spending Tracker refuses the step filter with `malformed`. Retrying without
it would mix the two sources.
