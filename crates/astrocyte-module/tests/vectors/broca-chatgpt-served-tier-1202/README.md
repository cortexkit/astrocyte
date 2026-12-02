# ChatGPT attempt exports before and after the served-tier change

These are exact attempt export bytes from two synthetic ChatGPT sign-in runs.
Both requested `ultrafast`; the loopback provider returned `service_tier: "default"`.
The BROCA test uses its production serve adapter and export serializers without
a live account. The runs have different fact identifiers and timestamps.

| File | Exported served tier | SHA-256 |
| --- | --- | --- |
| `after/export-attempt.json` | Absent | `d2ea8166d7f45b6518b85cdaf5fdcb0474964ceddb3ac6a3ac931d686d1e732a` |
| `before/export-attempt.json` | `default` | `efeb4c0a98a40805bcced81e240b86e3d179014a2791aa1d0fa15d963c1773f9` |

The source capture is `chatgpt-served-tier-1202` from BROCA test
`executor::tests::chatgpt_service_tier_admission_does_not_require_api_prices`.
Its source `SHA256SUMS` digest is
`683ed1671f9f0b9576dbfb9fbc939b0d4f7a12e709494f1ba927f12925160be8`.
Run `shasum -a 256 -c SHA256SUMS` from this directory to verify the copies.
