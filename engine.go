package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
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

const containersURL = "http://docker/v1.52/containers/"

func inspectContainer(client *http.Client, name string) (*instance, error) {
	resp, err := client.Get(containersURL + name + "/json")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("inspect %s: Docker HTTP %d", name, resp.StatusCode)
	}
	var i instance
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2*mib)).Decode(&i); err != nil {
		return nil, err
	}
	if i.Name != "/"+name || !containerID.MatchString(i.ID) {
		return nil, errors.New("unexpected Docker container identity")
	}
	return &i, nil
}

func startContainer(client *http.Client, id string) error {
	return containerAction(client, id, "start")
}

func containerAction(client *http.Client, id, action string) error {
	if !containerID.MatchString(id) {
		return errors.New("invalid container ID")
	}
	resp, err := client.Post(containersURL+id+"/"+action, "", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("Docker %s HTTP %d, check the daemon and CRIU logs", action, resp.StatusCode)
	}
	return nil
}
