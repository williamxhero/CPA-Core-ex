package resource

// FundingGateEvidence is read-only metadata for historical gate records.
type FundingGateEvidence struct {
	Source       string `json:"source"`
	ObservedAtMS int64  `json:"observedAtMs"`
}
