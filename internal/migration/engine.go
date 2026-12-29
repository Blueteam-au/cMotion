package migration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Cutover performs several mandatory owner and exit checks. Keep one
// connection to the local engine and never use ambient proxy settings.
var engine = &http.Client{
	Timeout:       45 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "unix", "/run/docker.sock")
		},
	},
}

// Docker 26 and 29 both expose v1.45. Use the same inspection and lifecycle
// contract on both, including the service aliases used by Compose.
const engineURL = "http://docker/v1.45/"

var errDockerNotFound = errors.New("Docker object not found")

func engineGet(client *http.Client, path string, dst any) error {
	return engineGetContext(context.Background(), client, path, dst)
}

func engineGetContext(ctx context.Context, client *http.Client, path string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, engineURL+path, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return errDockerNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("inspect %s: Docker HTTP %d", path, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 2*mib)).Decode(dst)
}

func inspectObject[T any](kind, name string) (*T, error) {
	var obj T
	err := engineGet(engine, kind+"/"+name, &obj)
	if err == errDockerNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &obj, nil
}

func inspectContainer(client *http.Client, name string) (*instance, error) {
	return inspectContainerContext(context.Background(), client, name)
}

func inspectContainerContext(ctx context.Context, client *http.Client, name string) (*instance, error) {
	var i instance
	err := engineGetContext(ctx, client, "containers/"+name+"/json", &i)
	if err == errDockerNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if i.Name != "/"+name || !containerID.MatchString(i.ID) {
		return nil, errors.New("unexpected Docker container identity")
	}
	return &i, nil
}

// Fetch each document once per check. Never reuse host or image metadata
// across transactions. Keep the existing CLI fingerprint field ordering.
func (n *node) dockerCompatibility(client *http.Client) ([]string, error) {
	// Bound preflight reads independently of the longer start/stop timeout.
	client = &http.Client{Transport: client.Transport, CheckRedirect: client.CheckRedirect, Timeout: 15 * time.Second}
	var server struct {
		Version    string
		Components []struct{ Name, Version string }
	}
	var info struct {
		ExperimentalBuild                                   bool
		CgroupVersion, CgroupDriver, Driver, DefaultRuntime string
		Runtimes                                            map[string]*struct{}
		SecurityOptions                                     []string
	}
	if err := engineGet(client, "version", &server); err != nil {
		return nil, err
	}
	if err := engineGet(client, "info", &info); err != nil {
		return nil, err
	}
	if server.Version == "" || info.Driver == "" {
		return nil, errors.New("missing Docker version or storage driver")
	}
	versions := []string{server.Version}
	for _, component := range server.Components {
		if component.Name == "runc" {
			if err := checkRuncVersion(component.Version); err != nil {
				return nil, err
			}
		}
		versions = append(versions, component.Name+"="+component.Version)
	}
	for _, option := range info.SecurityOptions {
		if option == "name=selinux" {
			versions = append(versions, option)
		}
	}
	type image struct {
		ID     string
		Config *struct{ Volumes map[string]struct{} }
	}
	var images [2]image
	for i, ref := range []string{n.w.Image, helperImage} {
		if err := engineGet(client, "images/"+url.PathEscape(ref)+"/json", &images[i]); err != nil {
			return nil, fmt.Errorf("inspect image %s: %w", ref, err)
		}
		if images[i].ID == "" || i == 0 && images[i].Config == nil {
			return nil, errors.New("incomplete Docker image inspection")
		}
	}
	if !info.ExperimentalBuild || info.Runtimes[n.runtime()] == nil || info.CgroupVersion != "2" ||
		info.CgroupDriver != "systemd" || info.DefaultRuntime != "runc" {
		return nil, errors.New("configure experimental rootful Docker with c4-restore, runc and systemd cgroup v2")
	}
	for path := range images[0].Config.Volumes {
		found := false
		for _, d := range n.disks() {
			found = found || d.w.Volume.Target == path
		}
		if !found {
			return nil, errors.New("all image volumes must match the managed data mount")
		}
	}
	return []string{strings.Join(versions, " "), info.CgroupVersion + " " + info.CgroupDriver + " " + info.Driver,
		images[0].ID + "\n" + images[1].ID}, nil
}

func startContainer(client *http.Client, id string) error {
	return containerAction(client, id, "start")
}

func containerAction(client *http.Client, id, action string) error {
	if !containerID.MatchString(id) {
		return errors.New("invalid container ID")
	}
	return engineAction(client, http.MethodPost, "containers/"+id+"/"+action)
}

// Delete the already inspected object by its exact ID or managed name.
// Never request removal of anonymous volumes as a side effect.
func removeContainer(client *http.Client, id string, force bool) error {
	if !containerID.MatchString(id) {
		return errors.New("invalid container ID")
	}
	path := "containers/" + id
	if force {
		path += "?force=1"
	}
	return engineAction(client, http.MethodDelete, path)
}

func engineAction(client *http.Client, method, path string) error {
	req, err := http.NewRequest(method, engineURL+path, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("Docker %s %s HTTP %d, check the daemon logs", method, path, resp.StatusCode)
	}
	return nil
}
