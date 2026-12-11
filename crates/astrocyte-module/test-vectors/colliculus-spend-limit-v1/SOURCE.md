# Colliculus spending-limit exchanges

`astro/` contains the exact Astrocyte-facing files from Colliculus's
`spend-limit-v1` sample pack. `SHA256SUMS` is the original full pack manifest;
its SHA-256 is `46c1ed76545bb216f0e070fe5a7b5c6c5a1114eae668b57cd91ec9379bbdcaf2`.
The upstream top-level README and app-facing exchanges named by the manifest
are not part of this copy.

To verify the files included here, run from this directory:

```sh
awk '$2 ~ /^astro\//' SHA256SUMS | sha256sum --check -
```
