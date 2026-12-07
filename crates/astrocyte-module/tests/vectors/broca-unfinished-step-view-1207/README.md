# Model Runner unfinished steps carry their view

Four recorded `step.finished.v1` bodies from Model Runner (broca commit
`464ad129b`, 7 Dec 2026), with synthetic sessions. A refused step
(`terminal_status: failed`) and a step cut by a graceful restart
(`interrupted`), each as sent before the fix and after it. After the fix,
each carries the `view_version` of the request it sent; the cut step also
gains both digests. `SHA256SUMS` is the producer's, unmodified.
