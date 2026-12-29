package native

import (
	"errors"
	"fmt"
	"slices"
)

// Only the two pre-bound, static local claims in local.yaml are eligible.
// Even a matching storage class cannot authorize a CSI or shared mount.
type Binding struct{ Node, ClaimUID, PVUID string }
type volume struct {
	Name                  string
	PersistentVolumeClaim *struct {
		ClaimName string
		ReadOnly  bool
	}
}
type mount struct {
	Name, MountPath, SubPath, SubPathExpr string
	ReadOnly                              bool
}
type identity struct{ Name, UID, DeletionTimestamp string }
type claim struct {
	Metadata identity
	Spec     struct {
		VolumeName, StorageClassName, VolumeMode string
		AccessModes                              []string
	}
	Status struct{ Phase string }
}
type pv struct {
	Metadata identity
	Spec     struct {
		StorageClassName, VolumeMode, PersistentVolumeReclaimPolicy string
		AccessModes                                                 []string
		ClaimRef                                                    struct{ Namespace, Name, UID string }
		Local                                                       struct{ Path string }
		NodeAffinity                                                struct {
			Required struct {
				NodeSelectorTerms []struct {
					MatchFields      []any
					MatchExpressions []struct {
						Key, Operator string
						Values        []string
					}
				}
			}
		}
	}
	Status struct{ Phase string }
}

func validateBinding(node string, v claim, p pv) (Binding, error) {
	name := "cmotion-" + node
	fail := errors.New("requires a dedicated, bound local lab PV with exact topology and RWO filesystem mode")
	if node != "worker-a" && node != "worker-b" || v.Metadata.Name != name || v.Spec.VolumeName != name || p.Metadata.Name != name || v.Metadata.UID == "" || p.Metadata.UID == "" ||
		v.Metadata.DeletionTimestamp != "" || p.Metadata.DeletionTimestamp != "" || v.Status.Phase != "Bound" || p.Status.Phase != "Bound" ||
		p.Spec.ClaimRef.UID != v.Metadata.UID || p.Spec.ClaimRef.Name != name || p.Spec.ClaimRef.Namespace != "cmotion-lab" ||
		v.Spec.StorageClassName != "" || p.Spec.StorageClassName != "" || v.Spec.VolumeMode != "Filesystem" || p.Spec.VolumeMode != "Filesystem" ||
		!slices.Equal(v.Spec.AccessModes, []string{"ReadWriteOnce"}) || !slices.Equal(p.Spec.AccessModes, v.Spec.AccessModes) ||
		p.Spec.PersistentVolumeReclaimPolicy != "Retain" || p.Spec.Local.Path != "/var/lib/cmotion-lab/"+node {
		return Binding{}, fail
	}
	terms := p.Spec.NodeAffinity.Required.NodeSelectorTerms
	if len(terms) != 1 || len(terms[0].MatchFields) != 0 || len(terms[0].MatchExpressions) != 1 {
		return Binding{}, fail
	}
	e := terms[0].MatchExpressions[0]
	if e.Key != "kubernetes.io/hostname" || e.Operator != "In" || !slices.Equal(e.Values, []string{node}) {
		return Binding{}, fail
	}
	return Binding{node, v.Metadata.UID, p.Metadata.UID}, nil
}
func (c *controller) bindings(allowed ...Ref) ([]Binding, error) {
	var result []Binding
	for _, node := range []string{"worker-a", "worker-b"} {
		var v claim
		var p pv
		if err := c.k.Resource(c.ctx, nil, &v, "get", "pvc", "cmotion-"+node); err != nil {
			return nil, err
		}
		if err := c.k.Resource(c.ctx, nil, &p, "get", "pv", "cmotion-"+node); err != nil {
			return nil, err
		}
		b, err := validateBinding(node, v, p)
		if err != nil {
			return nil, err
		}
		result = append(result, b)
	}
	if result[0].PVUID == result[1].PVUID || result[0].ClaimUID == result[1].ClaimUID {
		return nil, errors.New("claims must be distinct")
	}
	if len(c.j.Bindings) > 0 && !slices.Equal(c.j.Bindings, result) {
		return nil, errors.New("claim or PV identity changed")
	}
	var list struct{ Items []pod }
	if err := c.k.Resource(c.ctx, nil, &list, "get", "pods"); err != nil {
		return nil, err
	}
	for _, p := range list.Items {
		if p.Status.Phase == "Succeeded" || p.Status.Phase == "Failed" {
			continue
		}
		for _, vol := range p.Spec.Volumes {
			pvc := vol.PersistentVolumeClaim
			if pvc == nil {
				continue
			}
			ok := slices.ContainsFunc(allowed, func(r Ref) bool { return r.UID == p.Metadata.UID && "cmotion-"+r.Node == pvc.ClaimName })
			if !ok {
				return nil, fmt.Errorf("unexpected PVC consumer %s", p.Metadata.Name)
			}
		}
	}
	return result, nil
}
