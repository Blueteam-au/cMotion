package csistatus

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestStrictObservations(t *testing.T) {
	now := time.Unix(1800000000, 0)
	a, err := New(Sample{Driver: "example.org", Version: Version("1"), Node: &Node{Name: "worker", ID: NodeID("id")}}, now)
	if err != nil || !a.Fresh(now) || a.Fresh(now.Add(-6*time.Second)) || a.Fresh(now.Add(121*time.Second)) {
		t.Fatal(a, err)
	}
	nodes := []string{NodeID("a"), NodeID("b")}
	slices.Sort(nodes)
	c, err := New(Sample{Driver: "example.org", Version: Version("1"), Controller: &Controller{GetVolume: true, PublishedNodes: true,
		Publications: []Publication{{Volume: VolumeID("id"), Nodes: nodes}}}}, now)
	if err != nil || VolumeID("id") == a.Node.ID {
		t.Fatal(c, err)
	}
	line, _ := json.Marshal(a)
	control, _ := json.Marshal(c)
	rows, err := Read(strings.NewReader(string(line) + "\n" + string(control)))
	if err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	for _, bad := range []string{"", "null", string(line) + string(line), string(control) + string(control), string(line) + "[]",
		strings.Replace(string(line), "worker", "other", 1),
		strings.Replace(string(line), "schema", "Schema", 1),
		strings.Replace(string(line), "{", `{"extra":"private",`, 1),
		strings.Replace(string(line), "{", `{"node":null,`, 1),
		string(line) + strings.Repeat(" ", 4<<20)} {
		if got, err := Read(strings.NewReader(bad)); err != ErrReceipt || got != nil {
			t.Fatal("unexpected receipt", got, err)
		}
	}
	a.Node.Stage = true
	if a.Fresh(now) {
		t.Fatal("altered observation")
	}
}

func TestInvalidSamples(t *testing.T) {
	good := Node{Name: "worker", ID: NodeID("id")}
	for _, s := range []Sample{
		{Node: &good, Controller: &Controller{}}, {},
		{Node: &Node{Name: "node", ID: NodeID("")}},
		{Node: &Node{Name: "node", ID: NodeID("a"), Limit: -1}},
		{Node: &Node{Name: "node", ID: NodeID("a"), Topology: "unhashed"}},
		{Controller: &Controller{GetVolume: true, Publications: []Publication{{Volume: VolumeID("id"), Nodes: []string{}}}}},
		{Controller: &Controller{GetVolume: true, PublishedNodes: true, Publications: []Publication{{Volume: VolumeID("id")}}}},
		{Controller: &Controller{GetVolume: true, PublishedNodes: true, Publications: []Publication{{Volume: VolumeID("id"), Nodes: []string{good.ID, good.ID}}}}},
		{Controller: &Controller{GetVolume: true, PublishedNodes: true, Publications: []Publication{{Volume: VolumeID("id"), Nodes: []string{}}, {Volume: VolumeID("id"), Nodes: []string{}}}}},
	} {
		s.Driver, s.Version = "test.csi", Version("v1")
		if _, err := New(s, time.Now()); err == nil {
			t.Fatal("invalid sample accepted")
		}
	}
}
