package main

// origin binds a Pod that predates the trial's RuntimeClass to independent
// execution and data witnesses. It survives every UID change. No payload
// bytes, Pod environment values or restart material belong in the ledger.
type origin struct {
	Layout                                                           string `json:",omitempty"`
	ResidentBytes                                                    int64  `json:",omitempty"`
	ControllerUID, ParentUID                                         string `json:",omitempty"`
	UID, ID, ServiceUID, RunID, Hostname, ResidentSHA256, SpecSHA256 string
}

func (s state) validOrigin() bool {
	o := s.Origin
	if o == (origin{}) {
		return s.Source.Container != "catalog" && s.Before.ResidentSHA256 == "" && s.After.ResidentSHA256 == "" &&
			s.SourceSpec == "" && s.DestinationSpec == "" && s.FinalSpec == ""
	}
	standalone := s.Source.Container == "catalog" && s.Kind == "Pod" && o.ControllerUID == "" && o.ParentUID == ""
	managed := s.Source.Container == "redis" && (s.Kind == "Deployment" || s.Kind == "StatefulSet") &&
		s.Control != nil && s.Control.UID == o.ParentUID && o.ParentUID != "" && s.SubjectUID == o.ControllerUID &&
		o.ControllerUID != "" && s.Sibling != nil && (s.Kind == "StatefulSet") == (o.ParentUID == o.ControllerUID)
	if !standalone && !managed || s.Storage != "none" || s.DirectTCP ||
		!s.DirectCRI || s.SourceRoutes == nil || s.Group != nil || s.ServiceIsolation ||
		(s.DirtyPages || o.ResidentBytes != 0) && (!standalone || !s.SourceRuntime.SystemdCgroup || o.ResidentBytes != 4<<20) ||
		o.ServiceUID != s.Service.UID || o.UID == "" || !txID.MatchString(o.ID) || !token.MatchString(o.RunID) ||
		!txID.MatchString(o.ResidentSHA256) || !txID.MatchString(o.SpecSHA256) || o.Hostname == "" {
		return false
	}
	var destination, final string
	switch s.Phase {
	case "Committed":
		final = o.SpecSHA256
		fallthrough
	case "Commit", "Publishing", "Resuming", "Activated":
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
