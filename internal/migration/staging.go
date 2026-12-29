package migration

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Docker signals the container init process. Trees with additional processes
// require a different all-tasks resume protocol. Refuse them before the hold.
func (n *node) singleProcess(app *instance) error {
	if err := n.verifyLimit(app); err != nil {
		return err
	}
	procs, err := os.ReadFile(filepath.Join("/sys/fs/cgroup/system.slice", "docker-"+app.ID+".scope", "cgroup.procs"))
	if err != nil || strings.TrimSpace(string(procs)) != strconv.Itoa(app.State.Pid) {
		return errors.New("stopped restore requires a single container process")
	}
	return nil
}

func (n *node) stoppedTarget() (*instance, error) {
	if n.source || !n.h.StageStopped || !n.reserved || !n.memoryReady {
		return nil, errors.New("no stopped restore in this worker")
	}
	app, err := n.find("app")
	if err != nil {
		return nil, err
	}
	if err := n.singleProcess(app); err != nil {
		return nil, err
	}
	if err := n.checkPages(); err != nil {
		return nil, err
	}
	status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", app.State.Pid))
	if err != nil || !signalStopped(string(status)) {
		return nil, errors.New("CRIU did not leave the receiver stopped")
	}
	return app, nil
}

func signalStopped(status string) bool {
	for _, line := range strings.Split(status, "\n") {
		if strings.HasPrefix(line, "State:") {
			fields := strings.Fields(line)
			return len(fields) >= 2 && fields[1] == "T"
		}
	}
	return false
}

func (n *node) resumeTarget() error {
	if n.stagedID == "" {
		return errors.New("no staged target to resume")
	}
	app, err := n.stoppedTarget()
	if err != nil {
		return err
	}
	if app.ID != n.stagedID {
		return errors.New("staged receiver changed")
	}
	n.stagedID = ""
	return containerAction(engine, app.ID, "kill?signal=SIGCONT")
}
