package plan

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

const exampleVolume = `{"Volumes":[{
    "Size":1,"VolumeId":"vol-0123456789abcdef0","AvailabilityZone":"ap-southeast-2a","State":"in-use",
	"MultiAttachEnabled":false,"Tags":[{"Key":"private","Value":"dont-print"}],
	"Attachments":[{"VolumeId":"vol-0123456789abcdef0","State":"attached",
		"InstanceId":"i-0123456789abcdef0","DeleteOnTermination":false,"Device":"/dev/hidden"}]
}]}`

func ebsCluster() cluster {
	c := withCSI()
	for key, data := range c {
		c[key] = strings.NewReplacer("disk.csi", standardEBS, "dont-print", "vol-0123456789abcdef0").Replace(data)
	}
	c["persistentvolumes"] = `{"items":[` + c["persistentvolumes disk"] + `]}`
	delete(c, "persistentvolumes disk")
	for n, id := range map[string]string{"a": "i-0123456789abcdef0", "b": "i-11111111111111111"} {
		k := "csinodes.storage.k8s.io"
		c[k] = strings.Replace(c[k], `"nodeID":"`+n+`"`, `"nodeID":"`+id+`"`, 1)
		c["nodes "+n] = strings.NewReplacer(`"labels":{`, `"labels":{"topology.kubernetes.io/zone":"ap-southeast-2a",`,
			`"status":`, `"spec":{"providerID":"aws:///ap-southeast-2a/`+id+`"},"status":`).Replace(c["nodes "+n])
	}
	return c
}

func inspectEBS(t *testing.T, c cluster, raw string) VolumePlan {
	t.Helper()
	observations, err := ReadEBSEvidence(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	o := Options{Resource: "pod/db-0", Namespace: "app", To: "b", EBS: observations}
	r, err := Inspect(context.Background(), c, o)
	if err != nil || r.Executable || len(r.Blockers) == 0 || len(r.Pods) != 1 || len(r.Pods[0].Volumes) != 1 {
		t.Fatal(r, err)
	}
	b, _ := json.Marshal(r)
	for _, private := range []string{"vol-0123", "i-0123", "i-1111", "dont-print", "dev/hidden", "aws:///", "ap-southeast-2a"} {
		if strings.Contains(string(b), private) {
			t.Fatal("private provider data in report")
		}
	}
	v := r.Pods[0].Volumes[0]
	if !v.AliasesAudited || v.EBS == nil || !v.EBS.Found {
		t.Fatal(v)
	}
	return v
}

func TestEBSComparison(t *testing.T) {
	c := ebsCluster()
	v := inspectEBS(t, c, exampleVolume)
	if *v.EBS != (EBSComparison{Found: true, WorkerIDsMatch: true, ZoneMatches: true, SingleAttachment: true, SourceMatches: true, CapacityMatches: true}) || len(v.Blockers) != 1 || v.Strategy != "detach-reattach" {
		t.Fatal(v.EBS, v.Blockers)
	}
	for _, tc := range []struct{ field, old, next string }{
		{"reply", `"Size":1,`, ""},
		{"reply", `"Size":1`, `"Size":2`},
		{"reply", `"Size":1`, `"Size":9223372036854775807`},
		{"reply", "ap-southeast-2a", "ap-southeast-2b"},
		{"reply", `"MultiAttachEnabled":false`, `"MultiAttachEnabled":true`},
		{"reply", `"MultiAttachEnabled":false,`, ""},
		{"reply", `"DeleteOnTermination":false`, `"DeleteOnTermination":true`},
		{"reply", `"DeleteOnTermination":false,`, ""},
		{"reply", `"in-use"`, `"available"`},
		{"reply", `"attached"`, `"detaching"`},
		{"reply", `"Attachments":[`, `"Attachments":[{},`},
		{"reply", `"Attachments":[`, `"OutpostArn":"private","Attachments":[`},
		{"reply", `"Attachments":[`, `"Operator":{"Managed":true},"Attachments":[`},
		{"reply", "i-0123456789abcdef0", "i-11111111111111111"},
		{"reply", `"InstanceId"`, `"InstanceOwningService":"other","InstanceId"`},
		{"reply", `[{"VolumeId":"vol-0123456789abcdef0","State"`, `[{"VolumeId":"vol-22222222","State"`},
		{"nodes a", "aws:///ap-southeast-2a", "aws:///ap-southeast-2b"},
		{"nodes b", "aws:///ap-southeast-2a", "aws:///ap-southeast-2b"},
		{"nodes b", "topology.kubernetes.io/zone", "unknown-zone"},
		{"csinodes.storage.k8s.io", "i-0123456789abcdef0", "i-22222222"},
		{"csinodes.storage.k8s.io", "i-11111111111111111", "i-0123456789abcdef0"},
		{"volumeattachments.storage.k8s.io", `"attached":true`, `"attached":true,"detachError":{}`},
		{"volumeattachments.storage.k8s.io", `"attacher":"ebs.csi.aws.com"`, `"attacher":"other"`},
		{"csidrivers.storage.k8s.io", `"spec":{}`, `"spec":{"attachRequired":false}`},
	} {
		t.Run(tc.field+"-"+tc.old, func(t *testing.T) {
			c := ebsCluster()
			c["reply"] = exampleVolume
			if !strings.Contains(c[tc.field], tc.old) {
				t.Fatal("fixture did not include field")
			}
			c[tc.field] = strings.Replace(c[tc.field], tc.old, tc.next, 1)
			v := inspectEBS(t, c, c["reply"])
			if len(v.Blockers) < 2 {
				t.Fatal(v.EBS, v.Blockers)
			}
			if tc.field == "volumeattachments.storage.k8s.io" && v.EBS.SourceMatches {
				t.Fatal("unhealthy Kubernetes publication")
			}
		})
	}
}

func TestEBSIndexAndScope(t *testing.T) {
	data, err := ReadEBSEvidence(strings.NewReader(exampleVolume))
	if err != nil {
		t.Fatal(err)
	}
	c := ebsCluster()
	o := Options{Resource: "pod/db-0", Namespace: "app", To: "b", EBS: data}
	for _, test := range []cluster{base(), withCSI()} {
		if _, err := Inspect(context.Background(), test, o); err == nil {
			t.Fatal("unrelated evidence")
		}
	}
	_, err = Inspect(context.Background(), c, o)
	if err != nil {
		t.Fatal(err)
	}
	delete(c, "persistentvolumes")
	if _, err := Inspect(context.Background(), c, o); !errors.Is(err, errForbidden) {
		t.Fatal("did not require alias audit", err)
	}
	c = ebsCluster()
	for key, raw := range c {
		c[key] = strings.ReplaceAll(raw, standardEBS, autoEBS)
	}
	v := inspectEBS(t, c, exampleVolume)
	if v.EBS.SourceMatches || !strings.Contains(strings.Join(v.Blockers, " "), "Auto Mode") {
		t.Fatal(v)
	}
}

func TestEBSRejectMalformed(t *testing.T) {
	for _, data := range []string{"", "null", "{}", `{"Volumes":[]}`, exampleVolume + exampleVolume, strings.Repeat(" ", maxEBSBytes) + exampleVolume,
		strings.Replace(exampleVolume, "vol-0123456789abcdef0", "bad", 1),
		strings.Replace(exampleVolume, `"Volumes":[`, `"Volumes":[{"VolumeId":"vol-0123456789abcdef0"},`, 1),
		strings.Replace(exampleVolume, `"Volumes":`, `"NextToken":"dont-print","Volumes":`, 1)} {
		if _, err := ReadEBSEvidence(strings.NewReader(data)); err == nil || strings.Contains(err.Error(), "dont-print") {
			t.Fatal("invalid reply", err)
		}
	}
}

func TestEBSAliasAcrossProvisioners(t *testing.T) {
	for _, alias := range []string{`"csi":{"driver":"ebs.csi.eks.amazonaws.com","volumeHandle":"vol-0123456789abcdef0"}`,
		`"awsElasticBlockStore":{"volumeID":"aws://ap-southeast-2a/vol-0123456789abcdef0"}`} {
		c := ebsCluster()
		c["persistentvolumes"] = strings.Replace(c["persistentvolumes"], `"items":[`, `"items":[{"metadata":{"name":"alias","uid":"other"},"spec":{`+alias+`}},`, 1)
		v := inspectEBS(t, c, exampleVolume)
		if len(v.Aliases) != 1 || len(v.Blockers) < 2 {
			t.Fatal("missed same disk under another provisioner", v)
		}
	}
}
