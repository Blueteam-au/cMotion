package plan

import (
	"slices"
	"strings"
	"testing"
)

func TestWorkerPinCannotMaskAnotherConstraint(t *testing.T) {
	c := base()
	for _, name := range []string{"a", "b"} {
		c["nodes "+name] = strings.Replace(c["nodes "+name], `"labels":{`, `"labels":{"kubernetes.io/hostname":"`+name+`",`, 1)
	}
	const taint = `"spec":{"taints":[{"key":"pool","value":"lab","effect":"NoSchedule"}]},`
	c["nodes b"] = strings.Replace(c["nodes b"], `"status":`, taint+`"status":`, 1)
	const common = `"tolerations":[{"key":"pool","operator":"Equal","value":"lab","effect":"NoSchedule"}],
	"affinity":{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"size","operator":"Gt","values":["6"]}]}]}}},`
	const pin = `"runtimeClassName":"cmotion","nodeSelector":{"zone":"east","kubernetes.io/hostname":"a"},`
	original := c["pods"]
	check := func(fields string, want NodeFit) {
		t.Helper()
		c["pods"] = strings.Replace(original, `"nodeName":"a",`, `"nodeName":"a",`+fields, 1)
		r := inspect(t, c, "pod/db-0").Pods[0]
		if r.NodeFit != want || want == SourceHostname && !slices.Contains(r.Blockers, "node selector or required node affinity excludes the destination") {
			t.Fatal(fields, r.NodeFit, r.Blockers)
		}
	}
	check(common, NodeMatch)
	check(pin+common, SourceHostname)
	for _, m := range [][2]string{{"east", "west"}, {"lab", "other"}, {`"6"`, `"10"`}, {"cmotion", "alt"}, {"hostname", "unrelated"}} {
		check(strings.Replace(pin+common, m[0], m[1], 1), NodeBlocked)
	}
	check(pin+common+`"topologySpreadConstraints":[{}],`, NodeBlocked)
	c["nodes b"] = strings.Replace(c["nodes b"], `"status":"True"`, `"status":"False"`, 1)
	check(pin+common, NodeBlocked)
}

func TestReportReadinessActionOnly(t *testing.T) {
	for _, tc := range []struct{ input, want string }{
		{`{"tcpSocket":{"port":6379}}`, "tcpSocket"},
		{`{"exec":{"command":["dont-print"]}}`, "exec"},
		{`{"httpGet":{"path":"dont-print"}}`, "httpGet"},
		{`{"grpc":{"service":"dont-print"}}`, "grpc"},
		{`{"tcpSocket":{},"exec":{}}`, "unknown"},
		{`{"tcpSocket":"dont-print"}`, "unknown"},
	} {
		c := base()
		c["pods"] = strings.Replace(c["pods"], `"securityContext":`, `"readinessProbe":`+tc.input+`,"securityContext":`, 1)
		p := inspect(t, c, "pod/db-0").Pods[0]
		if p.Containers[0].Readiness != tc.want || len(p.Blockers) != 1 || !strings.Contains(p.Blockers[0], "readiness") {
			t.Fatal(p)
		}
	}
}

func TestWholeQueueResourceBounds(t *testing.T) {
	initial := []Capacity{{"cpu", "2", "0.5", "1.5", false}, {"pods", "3", "1", "2", false}, {"memory", "500", "100", "200", false}}
	r := Report{Capacity: slices.Clone(initial), DriverCapacity: []DriverCapacity{{"driver", 1, 0, 1, false}}}
	if !r.FitsVisibleRequests(2) || r.FitsVisibleRequests(1) {
		t.Fatal("incorrect queue size")
	}
	for _, mod := range []func(*Capacity){
		func(c *Capacity) { c.Resource = "pods" },
		func(c *Capacity) { c.VisibleRequests = "bad" },
		func(c *Capacity) { c.Exceeds = true },
		func(c *Capacity) { c.IncomingRequests = "1.500000001" },
		func(c *Capacity) { c.Allocatable = "0" },
	} {
		r.Capacity = slices.Clone(initial)
		mod(&r.Capacity[0])
		if r.FitsVisibleRequests(2) {
			t.Fatal(r.Capacity)
		}
	}
	r.Capacity = initial
	r.DriverCapacity[0].Visible = 1
	if r.FitsVisibleRequests(2) {
		t.Fatal("ignored disk limit")
	}
}
