# Colliculus spending-limit exchanges

`astro/` contains the exact Astrocyte-facing files from Colliculus's
`spend-limit-v1.1` sample pack. `SHA256SUMS` is the original full pack manifest;
its SHA-256 is `f2480fccfe773335d609f3e39ee0d47cfdf8d2854bf1d87244585f903a90db0a`.
The upstream top-level README and app-facing exchanges named by the manifest
are not part of this copy.

To verify the files included here, run from this directory:

```sh
awk '$2 ~ /^astro\//' SHA256SUMS | sha256sum --check -
```
