# Colliculus spending-limit exchanges

`astro/` contains the exact Astrocyte-facing files from Colliculus's
`spend-limit-v1` sample pack. `SHA256SUMS` is the original full pack manifest;
its SHA-256 is `2577d5a5cd355c469064241dd434411ffc1c00a1e0e3859e0e4ceed282c9dd96`.
The app-facing files named by the manifest are not part of this copy.

To verify the files included here, run from this directory:

```sh
awk '$2 ~ /^astro\//' SHA256SUMS | sha256sum --check -
```
