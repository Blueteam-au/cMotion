package main

import (
	"errors"
	"io/fs"
	"os"
	"strconv"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/execlayout"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/restorefs"
)

var errExecution = errors.New("cannot confirm a stable layout for the selected container init process")

func liveExecution(id cristatus.Identity, facts ocistatus.Facts) (string, error) {
	path, err := executionScope(os.DirFS("/"), id, facts)
	if err != nil {
		return "", err
	}
	if err := restorefs.CheckPivot(id.PID, path); err != nil {
		return "", err
	}
	return execlayout.Read(id.PID, path)
}

// Use the trusted CRI PID only with its exact OCI-derived cgroup leaf.
// Do not accept a worker path or a PID from the command line.
func executionScope(host fs.FS, id cristatus.Identity, facts ocistatus.Facts) (string, error) {
	if !id.Valid() || id.Attempt != 0 || id.SandboxAttempt != 0 ||
		!facts.SandboxLayout || facts.IDMappings || !facts.NonRoot ||
		facts.CgroupDriver != "cgroupfs" && facts.CgroupDriver != "systemd" {
		return "", errExecution
	}
	var kernel string
	for _, leaf := range ocistatus.CgroupPaths(id.UID, id.ID) {
		if leaf.QoS == facts.QoS && leaf.Systemd == (facts.CgroupDriver == "systemd") {
			kernel = leaf.Kernel
			break
		}
	}
	if kernel == "" {
		return "", errExecution
	}
	pid := strconv.Itoa(id.PID)
	members, err := fs.ReadFile(host, "sys/fs/cgroup"+kernel+"/cgroup.procs")
	if err != nil || strings.TrimSpace(string(members)) != pid {
		return "", errExecution
	}
	status, err := fs.ReadFile(host, "proc/"+pid+"/status")
	if err != nil {
		return "", errExecution
	}
	found := false
	for _, line := range strings.Split(string(status), "\n") {
		if !strings.HasPrefix(line, "NSpid:") {
			continue
		}
		f := strings.Fields(line)
		if found || len(f) != 3 || f[0] != "NSpid:" || f[1] != pid || f[2] != "1" {
			return "", errExecution
		}
		found = true
	}
	if !found {
		return "", errExecution
	}
	return kernel, nil
}
