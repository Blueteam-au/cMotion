package main

import (
	"regexp"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
)

// The disposable HTTP service exposes a read-only descriptor whose
// position advances by one byte per acknowledged write. No exec or
// in-container client is necessary to check this witness.
type httpWitness struct {
	Container, Image string
	FD               int64
}

type templateBinding struct{ Pod, Service string }

var serviceName = regexp.MustCompile("^[a-z]([-a-z0-9]{0,61}[a-z0-9])?$")

func (o origin) routeName(app string) string {
	if o.Template != (templateBinding{}) {
		return o.Template.Service
	}
	return app
}

// origin binds a Pod that predates the trial's RuntimeClass to independent
// execution and data witnesses. It survives every UID change. No payload
// bytes, Pod environment values or restart material belong in the ledger.
type origin struct {
	Local                                                            importedLocal      `json:",omitzero"`
	Single                                                           importedController `json:",omitzero"`
	Template                                                         templateBinding    `json:",omitzero"`
	HTTP                                                             httpWitness        `json:",omitzero"`
	Layout                                                           string             `json:",omitempty"`
	ResidentBytes                                                    int64              `json:",omitempty"`
	ControllerUID, ParentUID                                         string             `json:",omitempty"`
	UID, ID, ServiceUID, RunID, Hostname, ResidentSHA256, SpecSHA256 string
}

func (s state) validOrigin() bool {
	if !s.validTemplate() {
		return false
	}
	o := s.Origin
	if o == (origin{}) {
		return !s.GuardedRestore && s.Source.Container != "catalog" && s.Source.Container != "orders" && s.Before.ResidentSHA256 == "" && s.After.ResidentSHA256 == "" &&
			s.SourceSpec == "" && s.DestinationSpec == "" && s.FinalSpec == ""
	}
	external := o.HTTP != (httpWitness{})
	originalName := o.Hostname
	if v := o.Template; v != (templateBinding{}) {
		// With a live template the queue slot is independent of the Pod,
		// container and Service names. Bind all three to the first task.
		if !external || !s.GuardedRestore || !serviceName.MatchString(v.Service) || v.Pod == "" ||
			!s.SourceRuntime.CRI.Identity.Valid() || s.SourceRuntime.CRI.Container != s.Source.Container {
			return false
		}
		originalName = v.Pod
	} else if external != (s.Source.Container == "orders") {
		return false
	}
	if external && (s.Kind != "Pod" || s.App != "solo" || s.restartPolicy() != "Never" && !s.guardedRetirement() ||
		s.PodPreview == nil || !s.validReservation() || s.DirtyPages || o.ResidentBytes != 0 ||
		o.Layout == "" || o.HTTP.Container != s.Source.Container || o.HTTP.Image != s.Source.Image ||
		!ocistatus.Pinned(o.HTTP.Image) || o.HTTP.FD < 3) {
		return false
	}
	standalone := (external || s.Source.Container == "catalog") && s.Kind == "Pod" && o.ControllerUID == "" && o.ParentUID == ""
	managed := s.Source.Container == "redis" && (s.Kind == "Deployment" || s.Kind == "StatefulSet") &&
		s.Control != nil && s.Control.UID == o.ParentUID && o.ParentUID != "" && s.SubjectUID == o.ControllerUID &&
		o.ControllerUID != "" && (s.Kind == "StatefulSet") == (o.ParentUID == o.ControllerUID)
	if o.Local != (importedLocal{}) {
		if !standalone || external || !s.validImportedLocal() {
			return false
		}
	} else if o.Single != (importedController{}) {
		if !managed || !s.validSingleController() {
			return false
		}
	} else if s.Storage != "none" || managed && s.Sibling == nil {
		return false
	}
	if !standalone && !managed || s.DirectTCP ||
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
	case "Commit", "Publishing", "Switching", "Resuming", "Activated":
		destination = o.SpecSHA256
	}
	if s.SourceSpec != o.SpecSHA256 || s.DestinationSpec != destination || s.FinalSpec != final {
		return false
	}
	if s.Source.UID == o.UID {
		return s.Source.ID == o.ID && s.Source.Name == originalName && s.SourceRuntime.CRI.Handler == ""
	}
	return s.Source.ID != o.ID && s.SourceRuntime.CRI.Handler == "cmotion"
}

func (s state) residentMatches(w witness) bool {
	o := s.Origin
	if d := o.Local; d != (importedLocal{}) {
		if !s.validImportedLocal() || w.PrefixSHA256 != d.PrefixSHA256 || w.FD != d.FD || w.Offset <= d.Offset ||
			!txID.MatchString(w.StorageSHA256) {
			return false
		}
	} else if w.PrefixSHA256 != "" {
		return false
	}
	if o == (origin{}) {
		return w.ResidentSHA256 == ""
	}
	if o.HTTP != (httpWitness{}) && (w.FD != o.HTTP.FD || w.Count <= 0 || w.Offset != w.Count || w.StorageSHA256 != "") {
		return false
	}
	return w.RunID == o.RunID && w.ResidentSHA256 == o.ResidentSHA256 && w.Hostname == o.Hostname
}
