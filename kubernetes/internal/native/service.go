package native

import (
	"errors"
	"maps"
	"net/netip"
)

// The stable route is part of admission. A matching gateway process alone
// is insufficient if a second endpoint can receive client traffic.
type serviceRef struct{ UID, IP string }

type service struct {
	Metadata identity
	Spec     struct {
		Type, ClusterIP          string
		Selector                 map[string]string
		PublishNotReadyAddresses bool
		Ports                    []struct {
			Protocol         string
			Port, TargetPort int
		}
	}
}
type endpoints struct {
	Items []struct {
		Metadata    identity
		AddressType string
		Endpoints   []struct {
			Addresses  []string
			Conditions struct{ Ready, Terminating *bool }
			TargetRef  struct{ UID, Name, Kind, Namespace string }
		}
	}
}

func routeIdentity(s service, slices endpoints, gate Ref) (serviceRef, error) {
	spec := s.Spec
	ip, err := netip.ParseAddr(spec.ClusterIP)
	if err != nil || !ip.Is4() || s.Metadata.Name != "motion" || s.Metadata.UID == "" || s.Metadata.DeletionTimestamp != "" ||
		spec.Type != "ClusterIP" || spec.PublishNotReadyAddresses || !maps.Equal(spec.Selector, map[string]string{"app": "motion-gateway"}) ||
		len(spec.Ports) != 1 || spec.Ports[0].Port != 8080 || spec.Ports[0].TargetPort != 8080 || spec.Ports[0].Protocol != "TCP" {
		return serviceRef{}, errors.New("expected the private motion ClusterIP Service on TCP 8080")
	}
	if len(slices.Items) != 1 || len(slices.Items[0].Endpoints) != 1 || slices.Items[0].AddressType != "IPv4" || slices.Items[0].Metadata.DeletionTimestamp != "" {
		return serviceRef{}, errors.New("expected exactly one live gateway EndpointSlice and endpoint")
	}
	endpoint := slices.Items[0].Endpoints[0]
	target := endpoint.TargetRef
	cond := endpoint.Conditions
	if target.UID != gate.UID || target.Name != gate.Name || target.Namespace != "cmotion-lab" || target.Kind != "Pod" ||
		len(endpoint.Addresses) != 1 || endpoint.Addresses[0] != gate.IP ||
		cond.Ready == nil || !*cond.Ready || cond.Terminating != nil && *cond.Terminating {
		return serviceRef{}, errors.New("Service endpoint does not match the ready gateway")
	}
	return serviceRef{s.Metadata.UID, spec.ClusterIP}, nil
}

func (c *controller) checkService() error {
	var s service
	if err := c.k.Resource(c.ctx, nil, &s, "get", "service", "motion"); err != nil {
		return err
	}
	var slices endpoints
	if err := c.k.Resource(c.ctx, nil, &slices, "get", "endpointslices.discovery.k8s.io", "-l", "kubernetes.io/service-name=motion"); err != nil {
		return err
	}
	current, err := routeIdentity(s, slices, c.j.Gateway)
	if err != nil {
		return err
	}
	if c.j.Service.UID != "" && current != c.j.Service {
		return errors.New("Service UID or ClusterIP changed")
	}
	c.j.Service = current
	return nil
}
