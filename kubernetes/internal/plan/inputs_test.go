package plan

import (
	"slices"
	"strings"
	"testing"
)

func TestFileInputReferencesOnly(t *testing.T) {
	c := base()
	c["pods"] = strings.Replace(c["pods"], `"containers":`, `"volumes":[
		{"name":"settings","configMap":{"name":"dont-print"}},
		{"name":"token","projected":{"sources":[{"serviceAccountToken":{"audience":"dont-print"}}]}},
		{"name":"password","secret":{"secretName":"dont-print"}},
		{"name":"identity","downwardAPI":{"items":[{"path":"dont-print"}]}},
		{"name":"temporary","emptyDir":{}}],
		"containers":`, 1)
	c["pods"] = strings.Replace(c["pods"], `"env":`, `"volumeMounts":[
		{"name":"settings","mountPath":"/dont-print","readOnly":true},
		{"name":"token","mountPath":"/dont-print-2","readOnly":true}],"env":`, 1)
	r := inspect(t, c, "pod/db-0").Pods[0]
	if len(r.Volumes) != 0 || !slices.Equal(r.FileInputs, []FileInput{
		{Kind: "ConfigMap", Volume: "settings", Mounts: 1, ReadOnlyMounts: 1},
		{Kind: "Projected", Volume: "token", Mounts: 1, ReadOnlyMounts: 1, ServiceAccountToken: true},
		{Kind: "Secret", Volume: "password"}, {Kind: "DownwardAPI", Volume: "identity"},
	}) {
		t.Fatal(r.FileInputs)
	}
	for _, want := range []string{"require immutable ConfigMap identity and matching mounted files: settings",
		"projected service account token is bound to the source Pod: token",
		"non-PVC volume needs a separate restore contract: temporary"} {
		if !slices.Contains(r.Blockers, want) {
			t.Fatal(want, r.Blockers)
		}
	}
	for _, edit := range [][2]string{
		{`"configMap":{`, `"configMap":{"optional":true,`},
		{`"configMap":{`, `"configMap":{"items":[{"key":"dont-print"}],`},
		{`"readOnly":true`, `"readOnly":false`}, {`"readOnly":true`, `"readOnly":true,"subPath":"dont-print"`},
	} {
		d := base()
		d["pods"] = strings.Replace(c["pods"], edit[0], edit[1], 1)
		if !slices.Contains(inspect(t, d, "pod/db-0").Pods[0].Blockers, "unsupported ConfigMap mount or key selection: settings") {
			t.Fatal(edit)
		}
	}
}
