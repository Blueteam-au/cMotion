package main

// origin binds a Pod that predates the trial's RuntimeClass to independent
// execution and data witnesses. It survives every UID change. No payload
// bytes, Pod environment values or restart material belong in the ledger.
type origin struct {
	UID, ID, ServiceUID, RunID, Hostname, ResidentSHA256, SpecSHA256 string
}

func (s state) validOrigin() bool {
	o := s.Origin
	if o == (origin{}) {
		return s.Source.Container != "catalog" && s.Before.ResidentSHA256 == "" && s.After.ResidentSHA256 == "" &&
			s.SourceSpec == "" && s.DestinationSpec == "" && s.FinalSpec == ""
	}
	if s.Source.Container != "catalog" || s.Kind != "Pod" || s.Storage != "none" || s.DirectTCP ||
		!s.DirectCRI || s.SourceRoutes == nil || s.Group != nil || s.ServiceIsolation || s.DirtyPages ||
		o.ServiceUID != s.Service.UID || o.UID == "" || !txID.MatchString(o.ID) || !token.MatchString(o.RunID) ||
		!txID.MatchString(o.ResidentSHA256) || !txID.MatchString(o.SpecSHA256) || o.Hostname == "" {
		return false
	}
	var destination, final string
	switch s.Phase {
	case "Committed":
		final = o.SpecSHA256
		fallthrough
	case "Commit", "Publishing", "Activated":
		destination = o.SpecSHA256
	}
	if s.SourceSpec != o.SpecSHA256 || s.DestinationSpec != destination || s.FinalSpec != final {
		return false
	}
	if s.Source.UID == o.UID {
		return s.Source.ID == o.ID && s.Source.Name == o.Hostname && s.SourceRuntime.CRI.Handler == ""
	}
	return s.Source.ID != o.ID && s.SourceRuntime.CRI.Handler == "cmotion"
}

func (s state) residentMatches(w witness) bool {
	o := s.Origin
	if o == (origin{}) {
		return w.ResidentSHA256 == ""
	}
	return w.RunID == o.RunID && w.ResidentSHA256 == o.ResidentSHA256 && w.Hostname == o.Hostname
}
