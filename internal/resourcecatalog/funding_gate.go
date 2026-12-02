package resourcecatalog

import (
	"strconv"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
)

const fundingGateOwner = "core.funding.v1/deepseek"
const deepInfraGateOwner = "core.funding.v1/deepinfra"
const fundingEvidencePrefix = "funding/deepseek/v1/"
const deepInfraEvidencePrefix = "funding/deepinfra/v1/"

// Reserve retired owners before operation replay. Their existing gates remain
// effective on the same lifecycle, but no caller can write or clear them here.
func isRetiredBalanceGateOwner(owner string) bool {
	return IsCoreBalanceGateOwner(owner) || owner == "core.funding.v1" ||
		strings.HasPrefix(owner, "core.funding.v1/") ||
		owner == "cpa-manager.provider-balance.v1" || strings.HasPrefix(owner, "cpa-manager.provider-balance.v1/") ||
		owner == "provider-balance" || strings.HasPrefix(owner, "provider-balance/")
}

func IsCoreAdmissionGateOwner(owner string) bool {
	return owner == pluginQuotaOwner || IsCoreQuotaGateOwner(owner) || isRetiredBalanceGateOwner(owner)
}

func FundingGateDetails(owner, evidence string) *resource.FundingGateEvidence {
	prefix, adapter := fundingEvidencePrefix, "deepseek"
	if owner == deepInfraGateOwner {
		prefix, adapter = deepInfraEvidencePrefix, "deepinfra"
	} else if owner != fundingGateOwner {
		return nil
	}
	if !strings.HasPrefix(evidence, prefix) {
		return nil
	}
	fields := strings.Split(strings.TrimPrefix(evidence, prefix), "/")
	if len(fields) != 2 || !validID(fields[1]) {
		return nil
	}
	date, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil || date <= 0 {
		return nil
	}
	return &resource.FundingGateEvidence{Source: adapter, ObservedAtMS: date}
}
