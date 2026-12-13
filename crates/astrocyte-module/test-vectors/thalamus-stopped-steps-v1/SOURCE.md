# Source

These are reference samples for the Thalamus stopped-step contract. The original
`SHA256SUMS` manifest is preserved verbatim;
its SHA-256 is `5e539d8cc4667916c2a0be807fa0f144e96f6d21f834c971001d17c1b8448fbc`.
See [README.md](README.md) for the recorded host versions, the reconciliation
cases, and the capture and checksum instructions.

The samples do not include the native transcript files. The reader tests build
minimal host records with the same join IDs and zero or partial host counters.
They also replay metered copies to check pricing without inferring a charge
basis for the original rows. Feed replay rebases only the event times to keep
the recorded steps within the feed's retention window.
