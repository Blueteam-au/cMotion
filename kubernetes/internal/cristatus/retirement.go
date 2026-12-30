package cristatus

// PodScope identifies the one local runtime observed before and after
// retirement. An empty list from an unrelated socket proves nothing.
type PodScope struct {
	UID            string `json:"uid"`
	ID             string `json:"id"`
	Sandbox        string `json:"sandbox"`
	Endpoint       string `json:"endpoint"`
	RuntimeVersion string `json:"runtimeVersion"`
	State          string `json:"state"`
}

func (p PodScope) ActiveFor(i Identity) bool {
	return i.Valid() && i.Attempt == 0 && i.SandboxAttempt == 0 && p.UID == i.UID &&
		p.ID == i.ID && p.Sandbox == i.Sandbox && p.RuntimeVersion == i.RuntimeVersion &&
		id.MatchString(p.Endpoint) && p.State == "active"
}

func (p PodScope) RetiredFrom(active PodScope, i Identity) bool {
	if !active.ActiveFor(i) {
		return false
	}
	active.State = "retired"
	return p == active
}
