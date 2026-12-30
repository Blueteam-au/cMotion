package main

import (
	"context"
	"errors"
	"slices"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
)

// Return only local diagnostics. A CSI status or provider error may contain
// a volume handle, backend, credentials, topology or a path.
func (r request) sample(ctx context.Context, cc grpc.ClientConnInterface) (csistatus.Sample, error) {
	var s csistatus.Sample
	client := csi.NewIdentityClient(cc)
	probe, err := client.Probe(ctx, &csi.ProbeRequest{})
	if err != nil || probe == nil || probe.Ready != nil && !probe.Ready.Value {
		return s, errors.New("CSI Probe failed or driver not ready")
	}
	info, err := client.GetPluginInfo(ctx, &csi.GetPluginInfoRequest{})
	if err != nil || info.GetName() != r.driver || info.GetVendorVersion() == "" {
		return s, errors.New("CSI plugin identity or version missing or unexpected")
	}
	s.Driver = r.driver
	s.Version = csistatus.Version(info.VendorVersion)
	caps, err := client.GetPluginCapabilities(ctx, &csi.GetPluginCapabilitiesRequest{})
	if err != nil || caps == nil {
		return s, errors.New("CSI GetPluginCapabilities failed")
	}
	var topology, controller bool
	for _, c := range caps.Capabilities {
		switch c.GetService().GetType() {
		case csi.PluginCapability_Service_VOLUME_ACCESSIBILITY_CONSTRAINTS:
			topology = true
		case csi.PluginCapability_Service_CONTROLLER_SERVICE:
			controller = true
		}
	}
	if r.node != "" {
		s.Node, err = r.worker(ctx, csi.NewNodeClient(cc), topology)
	} else if controller {
		s.Controller, err = r.control(ctx, csi.NewControllerClient(cc))
	} else {
		return s, errors.New("CSI controller service not advertised on this endpoint")
	}
	return s, err
}

func (r request) worker(ctx context.Context, client csi.NodeClient, topology bool) (*csistatus.Node, error) {
	info, err := client.NodeGetInfo(ctx, &csi.NodeGetInfoRequest{})
	if err != nil || info.GetNodeId() == "" || len(info.NodeId) > 256 || info.MaxVolumesPerNode < 0 {
		return nil, errors.New("CSI NodeGetInfo failed or invalid node details")
	}
	segments := info.GetAccessibleTopology().GetSegments()
	if info.AccessibleTopology != nil && (!topology || len(segments) == 0) {
		return nil, errors.New("inconsistent CSI topology capability")
	}
	for key, value := range segments {
		if key == "" || value == "" {
			return nil, errors.New("incomplete CSI topology")
		}
	}
	n := &csistatus.Node{Name: r.node, ID: csistatus.NodeID(info.NodeId), Limit: info.MaxVolumesPerNode, Topology: csistatus.Topology(segments)}
	caps, err := client.NodeGetCapabilities(ctx, &csi.NodeGetCapabilitiesRequest{})
	if err != nil || caps == nil {
		return nil, errors.New("CSI NodeGetCapabilities failed")
	}
	var stats, condition bool
	for _, c := range caps.Capabilities {
		switch c.GetRpc().GetType() {
		case csi.NodeServiceCapability_RPC_GET_VOLUME_STATS:
			stats = true
		case csi.NodeServiceCapability_RPC_VOLUME_CONDITION:
			condition = true
		case csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME:
			n.Stage = true
		case csi.NodeServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER:
			n.SingleNodeMultiWriter = true
		case csi.NodeServiceCapability_RPC_VOLUME_MOUNT_GROUP:
			n.VolumeMountGroup = true
		}
	}
	if len(r.publications) > 0 {
		if !stats {
			return nil, errors.New("CSI node does not advertise GET_VOLUME_STATS")
		}
		n.Health, err = r.health(ctx, client, condition, r.mounts)
		if err != nil {
			return nil, err
		}
	}
	return n, nil
}

func (r request) control(ctx context.Context, client csi.ControllerClient) (*csistatus.Controller, error) {
	caps, err := client.ControllerGetCapabilities(ctx, &csi.ControllerGetCapabilitiesRequest{})
	if err != nil || caps == nil {
		return nil, errors.New("CSI ControllerGetCapabilities failed")
	}
	c := new(csistatus.Controller)
	for _, cap := range caps.Capabilities {
		switch cap.GetRpc().GetType() {
		case csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME:
			c.Publish = true
		case csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT:
			c.Snapshots = true
		case csi.ControllerServiceCapability_RPC_CLONE_VOLUME:
			c.Clone = true
		case csi.ControllerServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER:
			c.SingleNodeMultiWriter = true
		case csi.ControllerServiceCapability_RPC_GET_VOLUME:
			c.GetVolume = true
		case csi.ControllerServiceCapability_RPC_LIST_VOLUMES_PUBLISHED_NODES:
			c.PublishedNodes = true
		case csi.ControllerServiceCapability_RPC_VOLUME_CONDITION:
			c.VolumeCondition = true
		}
	}
	// Do not discover volumes with ListVolumes or send any credentials.
	for _, handle := range r.handles {
		if !c.GetVolume || !c.PublishedNodes {
			return nil, errors.New("driver does not advertise both GET_VOLUME and LIST_VOLUMES_PUBLISHED_NODES")
		}
		v, err := client.ControllerGetVolume(ctx, &csi.ControllerGetVolumeRequest{VolumeId: handle})
		if err != nil || v.GetVolume().GetVolumeId() != handle || v.GetVolume().GetCapacityBytes() < 0 || v.Status == nil ||
			c.VolumeCondition && v.Status.VolumeCondition == nil {
			return nil, errors.New("CSI ControllerGetVolume failed or returned inconsistent details")
		}
		p := csistatus.Publication{CapacityBytes: v.Volume.CapacityBytes, Volume: csistatus.VolumeID(handle), Nodes: []string{}, Abnormal: v.Status.GetVolumeCondition().GetAbnormal()}
		for _, id := range v.Status.PublishedNodeIds {
			if id == "" || len(id) > 256 {
				return nil, errors.New("invalid CSI publication identity")
			}
			p.Nodes = append(p.Nodes, csistatus.NodeID(id))
		}
		slices.Sort(p.Nodes)
		c.Publications = append(c.Publications, p)
	}
	return c, nil
}
