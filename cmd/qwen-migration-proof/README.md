# Qwen migration preflight (read-only)

Build from the Core repository with `go build -o qwen-migration-proof ./cmd/qwen-migration-proof` (use `qwen-migration-proof.exe` on Windows). Run the binary with `-config <local-config.yaml>` against an offline snapshot of the intended **file-backed** setup. Use a config copy whose auth directory is an absolute path to the snapshot's auth files. The host Config declares a flat `auth-dir`, and the v8 file layout nests the same value under `oauth.auth-dir`; the proof reads either declaration, and rejects a snapshot that declares both with different values. Do not run this as a server startup hook. The command does not start Core or the plugin, load `.env`, access remote stores, or read credentials from environment variables.

This first proof handles exactly one literal legacy `api-keys` entry for an enabled Qwen plugin. It requires the plugin to declare `base-url` explicitly and matches the exact key, product, and endpoint against the durable auth file, not a filename, label, ID, or key digest. Endpoints are compared after trimming spaces and trailing slashes, and only these official endpoints are recognized:

- Coding Plan: `https://coding.dashscope.aliyuncs.com/v1` and `https://coding-intl.dashscope.aliyuncs.com/v1`
- Token Plan: `https://token-plan.cn-beijing.maas.aliyuncs.com/compatible-mode/v1`

Each recognized endpoint maps to exactly one product, so a legacy entry without its own product marker is attributed from the declared endpoint. A durable `product` value must be exactly `coding-plan` or `token-plan` and must agree with the row's official endpoint; other spellings or mismatched endpoint/product pairs make the snapshot unverifiable. The old plugin's `sk-sp-` key prefix identifies Coding Plan (not an upstream account verification), so a known Coding Plan key paired with a Token Plan endpoint is a contradiction and is never reported as a duplicate. An additional Qwen row for the same key counts against uniqueness even if its endpoint differs.

The output is a fixed status, never config, filenames, or credential values:

- `exact_duplicate_migration_blocked`: only the durable key/product/endpoint evidence matched. **Do not remove YAML on the strength of this result.**
- `no_exact_duplicate`, `ambiguous`, `unverifiable`, `no_legacy_keys`: no proven exact duplicate. An unreadable or malformed JSON file, unsupported config, a missing or unknown plugin `base-url`, an unknown or conflicting product marker, or a non-literal key value can make the snapshot unverifiable.
- `input_changed`: the two read-only observations disagreed. Re-create an offline snapshot and retry.

All statuses exit zero; invalid arguments exit 2. There is no apply flag, authorization token, or alternate HTTP route. The two observations detect differing bytes or file inventories, not transient changes between reads; this is not a transactional snapshot or a read/write fence.

Removing the YAML row changes catalog membership and selected source generation even if the JSON auth file is unchanged. The installed legacy plugin also requires YAML keys. Actual migration therefore needs an upgraded zero-key plugin and a separate, verified contract for quota bindings, scheduling and exclusions on the surviving credential. Gate history must not be reassigned to the new projection. This tool writes neither YAML nor credentials and makes no claim that a matching row is enrolled, active, or safe to cut over.
