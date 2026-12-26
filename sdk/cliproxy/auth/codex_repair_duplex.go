package auth

import "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"

// CodexRepairForbidden applies the scheduler's replay policy to a new create
// on a bound duplex socket, where a follow-up bypasses request dispatch.
func CodexRepairForbidden(opts executor.Options) bool { return streamReplayForbidden(opts) }
