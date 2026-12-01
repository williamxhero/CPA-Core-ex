# Qwen migration preflight (read-only)

Build from the Core repository with `go build -o qwen-migration-proof ./cmd/qwen-migration-proof` (use `qwen-migration-proof.exe` on Windows). Run the binary with `-config <local-config.yaml>` against an offline snapshot of the intended **file-backed** setup. Use a config copy whose `auth-dir` is an absolute path to the snapshot's auth directory. Do not run this as a server startup hook. The command does not start Core or the plugin, load `.env`, access remote stores, or read credentials from environment variables.

This first proof handles exactly one literal legacy `api-keys` entry for an enabled Qwen plugin. It recognizes Coding Plan using the old plugin's `sk-sp-` convention (not an upstream account verification), on the known domestic/international Coding Plan endpoints or the old plugin's default Token Plan inference endpoint. It compares the actual durable key and explicit auth-file endpoint, not a filename, label, ID, or key digest. Endpoints are compared with trailing slashes removed. A conflicting explicit product marker is not accepted. An additional Qwen row for the same key counts against uniqueness even if its endpoint differs.

The output is a fixed status, never config, filenames, or credential values:

- `exact_duplicate_migration_blocked`: only the durable key/product/endpoint evidence matched. **Do not remove YAML on the strength of this result.**
- `no_exact_duplicate`, `ambiguous`, `unverifiable`, `no_legacy_keys`: no proven exact duplicate. An unreadable or malformed JSON file, unsupported config, or unrecognized product can make the snapshot unverifiable.
- `input_changed`: the two read-only observations disagreed. Re-create an offline snapshot and retry.

All statuses exit zero; invalid arguments exit 2. There is no apply flag, authorization token, or alternate HTTP route. The two observations detect differing bytes or file inventories, not transient changes between reads; this is not a transactional snapshot or a read/write fence.

Removing the YAML row changes catalog membership and selected source generation even if the JSON auth file is unchanged. The installed legacy plugin also requires YAML keys. Actual migration therefore needs an upgraded zero-key plugin and a separate, verified contract for quota bindings, scheduling and exclusions on the surviving credential. Gate history must not be reassigned to the new projection. This tool writes neither YAML nor credentials and makes no claim that a matching row is enrolled, active, or safe to cut over.
