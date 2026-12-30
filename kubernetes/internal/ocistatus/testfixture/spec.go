// Package testfixture supplies synthetic containerd inputs to the CRI
// client and planner tests. Production code must never reconstruct a spec.
package testfixture

import (
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
)

func Spec(t ocistatus.Target) string {
	return strings.NewReplacer("$UID", t.UID, "$ID", t.ID, "$NS", t.Namespace, "$NAME", t.Name, "$CONTAINER", t.Container, "$IMAGE", t.Image, "$SANDBOX", t.Sandbox).Replace(`{
	"process":{"user":{"uid":999,"gid":999},"capabilities":{},"noNewPrivileges":true,"args":["private-command"],"env":["hidden=secret"]},
	"root":{"path":"rootfs","readonly":true},
	"annotations":{
		"io.kubernetes.cri.sandbox-name":"$NAME","io.kubernetes.cri.sandbox-uid":"$UID",
		"io.kubernetes.cri.sandbox-namespace":"$NS","io.kubernetes.cri.sandbox-id":"$SANDBOX",
		"io.kubernetes.cri.container-type":"container","io.kubernetes.cri.container-name":"$CONTAINER",
		"io.kubernetes.cri.image-name":"$IMAGE","other":"private-annotation"
	},
	"linux":{"cgroupsPath":"/kubepods/burstable/pod$UID/$ID","seccomp":{},
		"namespaces":[{"type":"cgroup"},{"type":"mount"},{"type":"pid"},
			{"type":"network","path":"/proc/33/ns/net"},{"type":"ipc","path":"/proc/33/ns/ipc"},{"type":"uts","path":"/proc/33/ns/uts"}]},
	"mounts":[
		{"type":"proc","source":"proc","destination":"/proc"},
		{"type":"tmpfs","source":"tmpfs","destination":"/dev"},
		{"type":"devpts","source":"devpts","destination":"/dev/pts"},
		{"type":"mqueue","source":"mqueue","destination":"/dev/mqueue"},
		{"type":"sysfs","source":"sysfs","destination":"/sys"},
		{"type":"cgroup","source":"cgroup","destination":"/sys/fs/cgroup"},
		{"type":"bind","source":"/var/lib/kubelet/pods/$UID/etc-hosts","destination":"/etc/hosts"},
		{"type":"bind","source":"/var/lib/kubelet/pods/$UID/containers/$CONTAINER/aa00ee44","destination":"/dev/termination-log"},
		{"type":"bind","source":"/run/containerd/io.containerd.grpc.v1.cri/sandboxes/$SANDBOX/shm","destination":"/dev/shm"},
		{"type":"bind","source":"/var/lib/containerd/io.containerd.grpc.v1.cri/sandboxes/$SANDBOX/hostname","destination":"/etc/hostname"},
		{"type":"bind","source":"/var/lib/containerd/io.containerd.grpc.v1.cri/sandboxes/$SANDBOX/resolv.conf","destination":"/etc/resolv.conf"}
	]
}`)
}
