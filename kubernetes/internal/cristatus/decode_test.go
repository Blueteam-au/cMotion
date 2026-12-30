package cristatus

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRead(t *testing.T) {
	a := Receipt{Identity: Identity{UID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", Namespace: "a", Name: "db-0", Container: "db",
		ID: strings.Repeat("1", 64), Sandbox: strings.Repeat("2", 64), Image: "sha256:" + strings.Repeat("3", 64),
		StartedAt: 1798588665123456789, PID: 99, RuntimeVersion: "v2.1.4-k3s2", RuntimeType: "io.containerd.runc.v2", IP: "fd01::1"}}
	raw, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	rows, err := Read(strings.NewReader(s + "\n" + s + "\n"))
	if err != nil || len(rows) != 2 || rows[0] != a || rows[1] != a {
		t.Fatal(rows, err)
	}
	for _, bad := range []string{"", "null", "{}", s + " {}", s + " !",
		strings.Replace(s, `"pid":99`, `"pid":98,"pid":99`, 1),
		strings.Replace(s, `"handler":"",`, "", 1),
		strings.Replace(s, `"attempt":0`, `"attempt":null`, 1),
		strings.Replace(s, `"cpuNs"`, `"CPUNs"`, 1),
		strings.Replace(s, `"memoryBytes"`, `"env":"secret","memoryBytes"`, 1),
		strings.Replace(s, `"1798588665123456789"`, "1798588665123456789", 1),
		strings.Replace(s, "1798588665123456789", "9223372036854775808", 1),
		strings.Replace(s, "fd01::1", "0.0.0.0", 1),
		strings.Repeat(s, 4097),
		s + strings.Repeat(" ", 8<<20),
	} {
		if got, err := Read(strings.NewReader(bad)); err != ErrReceipt || got != nil {
			t.Fatal("accepted missing or ambiguous receipt")
		}
	}
}
