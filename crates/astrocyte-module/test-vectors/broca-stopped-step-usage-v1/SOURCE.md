# BROCA stopped-step usage samples

These are the BROCA synthetic loopback-provider captures supplied for the stopped-step
usage contract (`cortexkit-role-llm-runner` 0.10.25 §14.3). The payloads, checksum
manifest and accompanying README are pinned without changes. The SHA-256 of
`SHA256SUMS` is `3fb4cf5b9eb3a84b8883656f5c2185d85d40f3cce2d4396e6f98c3424ead65bc`.

The test transport adds a synthetic `auth_selection` to the captured attempt
facts at replay time because the captures omit that required stamp. BROCA
supplied the interrupt step event but no interrupt attempt fact. The test
derives a synthetic attempt with the reported input and cache-read counters
from that step event, without any estimated marks. Neither test adaptation
changes the pinned bytes.
