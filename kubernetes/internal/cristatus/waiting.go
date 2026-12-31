package cristatus

import "net/netip"

// WaitingSandbox deliberately has no PID, start time or running-task
// identity. It binds a waiting reservation to one observed CNI address.
type WaitingSandbox struct {
	Scope     PodScope `json:"scope"`
	Namespace string   `json:"namespace"`
	Name      string   `json:"name"`
	IP        string   `json:"ip"`
	Handler   string   `json:"handler"`
}

func (w WaitingSandbox) Valid() bool {
	p := w.Scope
	ip, err := netip.ParseAddr(w.IP)
	return p.State == "waiting" && Target(p.UID, p.ID) && id.MatchString(p.Sandbox) && p.Sandbox != p.ID &&
		version.MatchString(p.RuntimeVersion) && id.MatchString(p.Endpoint) &&
		label.MatchString(w.Namespace) && name.MatchString(w.Name) && w.Handler == "cmotion" &&
		err == nil && ip.Is4() && ip.IsGlobalUnicast()
}
