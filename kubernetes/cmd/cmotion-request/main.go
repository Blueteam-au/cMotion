// Command cmotion-request reconciles exactly one identified NativeMigration
// in the disposable K3s lab. It neither watches untrusted submissions nor
// drives any checkpoint, workload or storage operation.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
)

type decide func(nativejob.Object) (nativejob.Progress, error)

func reconcile(ctx context.Context, k nativejob.Client, transition decide, name, uid string, finish bool, published func()) (nativejob.Object, error) {
	var empty nativejob.Object
	j, err := nativejob.Read(ctx, k, name)
	if err != nil || j.Metadata.UID != uid {
		return empty, errors.New("request identity changed")
	}
	if !finish {
		if err = j.Recheck(ctx, k); err != nil {
			return empty, err
		}
	}
	p, err := transition(j)
	if err != nil {
		return empty, err
	}
	if !p.Confirmed {
		if finish {
			if err = j.CheckOwners(ctx, k, p); err != nil {
				return empty, err
			}
		} else if p.Status.Phase != "Running" {
			return empty, errors.New("request was not accepted")
		}
		j, err = nativejob.Publish(ctx, k, j, p.Status)
		if err != nil {
			return empty, err
		}
		if published != nil {
			published()
		}
		p, err = transition(j)
		if err != nil {
			return empty, err
		}
	}
	if !p.Confirmed || !reflect.DeepEqual(j.Status, &p.Status) || (j.Status.Phase == "Running") == finish {
		return empty, errors.New("no durable acknowledgment of this request")
	}
	return j, nil
}

// Give the decision subprocess no cluster configuration. The coordinator
// is trusted to supply the observations, as with the migration driver.
func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) != 6 || args[0] != "start" && args[0] != "finish" ||
		!filepath.IsAbs(args[1]) || !filepath.IsAbs(args[2]) || !filepath.IsAbs(args[3]) ||
		!nativejob.ValidName(args[4]) || args[5] == "" {
		return errors.New("expected start|finish KUBECONFIG DECISION-BINARY JOURNAL NAME UID in an isolated lab")
	}
	k, err := (kube.Kubectl{Kubeconfig: args[1]}).SelectedNamespace(ctx)
	if err != nil {
		return err
	}
	k.Namespace = nativejob.Namespace
	transition := func(j nativejob.Object) (nativejob.Progress, error) {
		var p nativejob.Progress
		input, err := json.Marshal(j)
		if err != nil {
			return p, err
		}
		cmd := exec.CommandContext(ctx, args[2], args[0]+"-request", args[3], args[4])
		cmd.Stdin = bytes.NewReader(input)
		cmd.Stderr = os.Stderr
		cmd.Env = []string{}
		response, err := cmd.Output()
		if err != nil {
			return p, err
		}
		err = json.Unmarshal(response, &p)
		return p, err
	}
	j, err := reconcile(ctx, k, transition, args[4], args[5], args[0] == "finish", afterPublish())
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(j)
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
