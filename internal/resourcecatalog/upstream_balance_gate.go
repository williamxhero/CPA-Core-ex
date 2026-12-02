package resourcecatalog

import (
	"encoding/hex"
	"strconv"
	"strings"
)

const UpstreamBalanceGateOwner = "core.upstream-balance.v1"
const upstreamBalanceEvidencePrefix = "upstream-balance/v1/"

// IsCoreBalanceGateOwner reserves the balance owner and its namespaced variants.
func IsCoreBalanceGateOwner(owner string) bool {
	return owner == UpstreamBalanceGateOwner || strings.HasPrefix(owner, UpstreamBalanceGateOwner+"/")
}

// BalanceGateObservedAtMS returns the observation timestamp from sealed gate
// evidence, or zero when the owner or evidence format is unrecognized.
func BalanceGateObservedAtMS(owner, evidence string) int64 {
	if !IsCoreBalanceGateOwner(owner) || !strings.HasPrefix(evidence, upstreamBalanceEvidencePrefix) {
		return 0
	}
	stamp, digest, ok := strings.Cut(strings.TrimPrefix(evidence, upstreamBalanceEvidencePrefix), "/")
	if !ok || len(digest) != 32 {
		return 0
	}
	if _, err := hex.DecodeString(digest); err != nil {
		return 0
	}
	observedMS, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil || observedMS <= 0 {
		return 0
	}
	return observedMS
}
