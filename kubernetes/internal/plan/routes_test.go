package plan

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

const (
	sliceResource = "endpointslices.discovery.k8s.io"
	serviceRecord = `{"metadata":{"name":"db","namespace":"app","uid":"service"},"spec":{"selector":{"app":"db"},
		"type":"ClusterIP","clusterIP":"10.1.1.1","clusterIPs":["10.1.1.1"],"ipFamilies":["IPv4"],
		"ports":[{"name":"front","port":8080,"protocol":"TCP","targetPort":"private"}]}}`
	sliceRecord = `{"metadata":{"name":"db-slice","namespace":"app","uid":"slice",
		"labels":{"endpointslice.kubernetes.io/managed-by":"endpointslice-controller.k8s.io","kubernetes.io/service-name":"db"},
		"ownerReferences":[{"name":"db","uid":"service","controller":true,"kind":"Service","apiVersion":"v1"}]},
		"addressType":"IPv4","ports":[{"name":"front","port":4321,"protocol":"TCP"}],
		"endpoints":[{"addresses":["1.2.3.4"],"nodeName":"a",
			"conditions":{"ready":true,"serving":true,"terminating":false},
			"targetRef":{"kind":"Pod","namespace":"app","name":"db-0","uid":"pod"}}]}`
)

func routeCluster() cluster {
	c := base()
	c["nodes b"] = strings.Replace(c["nodes b"], `"status":{`, `"status":{"allocatable":{"cpu":"4","memory":"4Gi","pods":"100"},`, 1)
	c["services"] = `{"items":[` + serviceRecord + `]}`
	c[sliceResource] = `{"items":[` + sliceRecord + `]}`
	c["pods"] = strings.Replace(c["pods"], `"image":`, `"ports":[{"containerPort":4321,"protocol":"TCP","name":"private"}],"image":`, 1)
	return c
}

func routed(t *testing.T, c cluster, ok bool) RoutePlan {
	t.Helper()
	rep, err := Inspect(context.Background(), c, Options{Namespace: "app", To: "b", Resource: "pod/db-0", AuditRoutes: true})
	if err != nil || !rep.RoutesAudited || rep.Executable || len(rep.Pods) != 1 || rep.Pods[0].Routes == nil {
		t.Fatal(rep, err)
	}
	row := rep.Pods[0]
	if ok != (len(row.Blockers) == 0) || ok != (len(rep.Blockers) == 0) {
		t.Fatal(row.Blockers, rep.Blockers, row.Routes)
	}
	out, _ := json.Marshal(rep)
	for _, secret := range []string{"1.2.3.4", "10.1.1.1", "4321", "8080", "private", "dont-print"} {
		if strings.Contains(string(out), secret) {
			t.Fatal("private routing data escaped", secret)
		}
	}
	return *row.Routes
}

func addSlice(c cluster, value string) {
	c[sliceResource] = strings.TrimSuffix(c[sliceResource], "]}") + "," + value + "]}"
}

func TestServiceRouting(t *testing.T) {
	c := routeCluster()
	r := routed(t, c, true)
	if r.AdditionalServices != 0 || len(r.Services) != 1 || r.Services[0].ReadyPods != 1 || r.Services[0].Slices != 1 || r.Services[0].Headless {
		t.Fatal(r)
	}
	duplicate := strings.NewReplacer(`"slice"`, `"duplicate"`, `"db-slice"`, `"db-other"`).Replace(sliceRecord)
	addSlice(c, duplicate)
	r = routed(t, c, true)
	if r.Services[0].ReadyPods != 1 || r.Services[0].Slices != 2 {
		t.Fatal(r)
	}
	addSlice(c, strings.Replace(duplicate, "1.2.3.4", "1.2.3.5", 1))
	routed(t, c, false)
	c = routeCluster()
	c["services"] = strings.Replace(c["services"], `"targetPort":"private"`, `"targetPort":4321`, 1)
	routed(t, c, true)
	c["services"] = strings.ReplaceAll(c["services"], "10.1.1.1", "None")
	if r = routed(t, c, true); !r.Services[0].Headless {
		t.Fatal(r)
	}
	c[sliceResource] = `{"items":[]}`
	routed(t, c, false)
}

func TestRouteReferenceIntegrity(t *testing.T) {
	for _, change := range [][2]string{
		{"endpointslice-controller.k8s.io", "other"},
		{`"uid":"service"`, `"uid":"stale"`}, {`"uid":"slice"`, `"uid":""`}, {`"controller":true`, `"controller":false`},
		{`"uid":"slice"`, `"uid":"slice","deletionTimestamp":"now"`},
		{`"uid":"pod"`, `"uid":"other"`}, {`"name":"db-0"`, `"name":"db-1"`},
		{`"kind":"Pod"`, `"kind":"Node"`}, {`"nodeName":"a"`, `"nodeName":"b"`},
		{`"ready":true`, `"ready":false`}, {`"serving":true`, `"serving":null`}, {`"terminating":false`, `"terminating":true`},
		{"1.2.3.4", "1.2.3.5"}, {"1.2.3.4", `1.2.3.4","1.2.3.5`}, {"IPv4", "IPv6"},
		{"4321", "4322"}, {"TCP", "UDP"}, {"front", "back"}, {`"nodeName"`, `"hints":{},"nodeName"`},
	} {
		t.Run(change[0]+change[1], func(t *testing.T) {
			c := routeCluster()
			c[sliceResource] = strings.Replace(c[sliceResource], change[0], change[1], 1)
			routed(t, c, false)
		})
	}
	for _, field := range []string{`"internalTrafficPolicy":"Local"`, `"externalIPs":["host"]`, `"sessionAffinity":"ClientIP"`,
		`"trafficDistribution":"PreferClose"`, `"publishNotReadyAddresses":true`} {
		c := routeCluster()
		c["services"] = strings.Replace(c["services"], `"selector":`, field+`,"selector":`, 1)
		routed(t, c, false)
	}
}

func TestPooledAndDualStack(t *testing.T) {
	c := routeCluster()
	other := strings.NewReplacer("db-0", "db-1", "1.2.3.4", "1.2.3.5", `"uid":"pod"`, `"uid":"sibling"`)
	firstPod := strings.TrimSuffix(strings.TrimPrefix(c["pods"], `{"items":[`), `]}`)
	c["pods"] = strings.TrimSuffix(c["pods"], `]}`) + "," + other.Replace(firstPod) + `]}`
	routed(t, c, false)
	addSlice(c, strings.NewReplacer(`"slice"`, `"peer"`, `"db-slice"`, `"db-peer"`).Replace(other.Replace(sliceRecord)))
	r := routed(t, c, true)
	if r.Services[0].SelectedPods != 2 || r.Services[0].ReadyPods != 2 {
		t.Fatal(r)
	}

	c = routeCluster()
	c["pods"] = strings.Replace(c["pods"], `"podIP":`, `"podIPs":[{"ip":"1.2.3.4"},{"ip":"fd01::3"}],"podIP":`, 1)
	c["services"] = strings.NewReplacer(`["IPv4"]`, `["IPv4","IPv6"]`, `["10.1.1.1"]`, `["10.1.1.1","fd01::a"]`).Replace(c["services"])
	routed(t, c, false)
	addSlice(c, strings.NewReplacer("IPv4", "IPv6", "1.2.3.4", "fd01::3", `"slice"`, `"dual"`, `"db-slice"`, `"db-dual"`).Replace(sliceRecord))
	r = routed(t, c, true)
	if len(r.Services[0].Families) != 2 || r.Services[0].ReadyPods != 1 {
		t.Fatal(r)
	}
}

func TestAdditionalRoutesAndPermissions(t *testing.T) {
	for _, e := range []string{`"addresses":["1.2.3.4"]`, `"targetRef":{"uid":"pod"}`} {
		c := routeCluster()
		addSlice(c, `{"metadata":{"namespace":"app","labels":{"kubernetes.io/service-name":"unmanaged"}},"endpoints":[{`+e+`}]}`)
		if r := routed(t, c, false); r.AdditionalServices != 1 {
			t.Fatal(r)
		}
	}
	c := routeCluster()
	delete(c, sliceResource)
	o := Options{Namespace: "app", To: "b", Resource: "pod/db-0"}
	if r, err := Inspect(context.Background(), c, o); err != nil || r.RoutesAudited || r.Pods[0].Routes != nil {
		t.Fatal(err, r)
	}
	o.AuditRoutes = true
	if _, err := Inspect(context.Background(), c, o); !errors.Is(err, errForbidden) {
		t.Fatal(err)
	}
}

func TestSidecarNamedPort(t *testing.T) {
	c := routeCluster()
	c["pods"] = strings.Replace(c["pods"], `"containers":[{"name":"db","ports":[`, `"initContainers":[{"name":"edge","restartPolicy":"Always","ports":[`, 1)
	c["pods"] = strings.Replace(c["pods"], `],"image":`, `]}],"containers":[{"name":"db","image":`, 1)
	var all struct{ Items []pod }
	if err := json.Unmarshal([]byte(c["pods"]), &all); err != nil {
		t.Fatal(err)
	}
	p := all.Items[0]
	port := servicePort{TargetPort: "private", Protocol: "TCP"}
	if target(&p, port) != 4321 {
		t.Fatal("restartable sidecar missing")
	}
	p.Spec.InitContainers[0].RestartPolicy = ""
	if target(&p, port) != 0 {
		t.Fatal("matched an ordinary init container")
	}
}

func TestRouteFingerprint(t *testing.T) {
	if Membership("b", "a") != Membership("a", "b") || Membership("b", "a") == Membership("b", "c") {
		t.Fatal("unexpected membership fingerprint")
	}
	c := routeCluster()
	initial := routed(t, c, true).Services[0]
	c["services"] = strings.Replace(c["services"], `"uid":"service"`, `"uid":"service","resourceVersion":"7"`, 1)
	if x := routed(t, c, true).Services[0]; x.Configuration != initial.Configuration || x.Membership != Membership("pod") {
		t.Fatal("unstable configuration")
	}
	c["services"] = strings.ReplaceAll(c["services"], "10.1.1.1", "10.1.1.8")
	if x := routed(t, c, true).Services[0]; x.Configuration == initial.Configuration {
		t.Fatal("Service change missed")
	}
}
