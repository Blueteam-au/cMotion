package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

var (
	txID        = regexp.MustCompile("^[a-f0-9]{64}$")
	token       = regexp.MustCompile("^[a-f0-9]{40}$")
	sessionName = regexp.MustCompile("^cmotion-[0-9a-f]{32}$")
)

type task struct{ UID, ID, Node, Name, Image, IP, Container, QoS string }
type service struct{ UID, IP string }
type sessionService struct{ UID, IP, SliceUID, ClientUID, ClientIP, ClientID string }

func (s sessionService) pair() (client, endpoint string) {
	if s == (sessionService{}) {
		return "10.80.0.1", "10.80.2.21:6379"
	}
	return s.ClientIP, "10.42.250.21:6379"
}

func (s sessionService) target() string {
	if s == (sessionService{}) {
		return "10.80.2.21:6379"
	}
	ip, err := netip.ParseAddr(s.IP)
	client, clientErr := netip.ParseAddr(s.ClientIP)
	if err != nil || !netip.MustParsePrefix("10.43.0.0/16").Contains(ip) ||
		clientErr != nil || !netip.MustParsePrefix("10.42.0.0/24").Contains(client) || s.ClientUID == "" ||
		!strings.HasPrefix(s.ClientID, "containerd://") || !txID.MatchString(strings.TrimPrefix(s.ClientID, "containerd://")) ||
		s.UID == "" || s.SliceUID == "" || s.SliceUID == s.UID {
		return ""
	}
	return s.IP + ":6379"
}

type witness struct {
	MemorySHA256                          string `json:",omitempty"`
	PrefixSHA256                          string `json:",omitempty"`
	ResidentSHA256                        string `json:",omitempty"`
	BackendPID, PostmasterUS              int64  `json:",omitempty"`
	AppPID                                int    `json:",omitempty"`
	RunID, Chain, StorageSHA256, Hostname string
	Count, FD, Offset                     int64
	Session, SocketPeer                   string
	SocketFD                              int64
}
type progress struct {
	ReleaseTx                            string `json:",omitempty"`
	ReleaseHoldUS                        int64  `json:",omitempty"`
	DatabaseToken                        string `json:",omitempty"`
	Count                                int64
	Chain                                string
	DirectName, DirectAddr, DirectTarget string
	DirectID, DirectProbes               int64
	SocketWrites, SocketWriteUS          int64
}

// Match the server-side CLIENT LIST fields at the exact socket FD.
func (p progress) socketDigest(endpoint string, fd int64) string {
	payload := fmt.Sprintf(`["%d", %q, %q, %q, "%d"]`, p.DirectID, p.DirectName, p.DirectAddr, endpoint, fd)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(payload)))
}

type layer struct {
	TrafficBefore, TrafficDisk, TrafficAfter progress
	Layer, Digest                            string
	Bytes                                    int64
	Method, ParentDigest                     string
	PageBytes                                int64
	FSVerity, Packed, Primed                 bool
}
type state struct {
	HTTPStream    *progress        `json:"httpStream,omitempty"`
	NativeRequest *nativejob.Scope `json:"nativeRequest,omitempty"`
	HoldMs        float64          `json:"holdMs,omitempty"`
	LiveTemplate  *templateReceipt `json:",omitempty"`
	ClaimState    *plan.ClaimState `json:",omitempty"`
	podRetirement
	executionLayout
	restoreControl
	ToFrozenMS, ToPodEvictedMS             float64              `json:",omitempty"`
	FirstWrite                             *firstWrite          `json:",omitempty"`
	SupervisedRelay                        bool                 `json:",omitempty"`
	ResumeRoutes                           *plan.RoutePlan      `json:",omitempty"`
	PodPreview, PodReservation             *plan.AdmissionAudit `json:",omitempty"`
	RetirementMode                         string               `json:",omitempty"`
	ToEvictedMS                            float64              `json:",omitempty"`
	Retirement                             *retirement          `json:",omitempty"`
	SourceSpec, DestinationSpec, FinalSpec string               `json:",omitempty"`
	Origin                                 origin               `json:",omitzero"`
	BenchmarkMiB                           int                  `json:",omitempty"`
	BenchmarkSHA256                        string               `json:",omitempty"`
	BenchmarkVerifiedSHA256                string               `json:",omitempty"`
	BenchmarkScanMs                        float64              `json:",omitempty"`
	DirtyPages                             bool
	localJournal
	MountScope                                                    *mountScope
	MountChecks                                                   map[string][]mountstate.Receipt
	NodeStats, ControllerChecks                                   map[string]csistatus.Receipt
	AbsentStatsMs                                                 float64
	AdmissionPreview                                              string
	Admitted                                                      admittedPod
	SourceRoutes, FinalRoutes                                     *plan.RoutePlan `json:",omitempty"`
	DirectCRI                                                     bool
	RuntimeFirst                                                  bool
	Release                                                       *runtimeRelease
	ServiceIsolation                                              bool
	ReservedRoute, RestoreRoute, VerifiedRoute, PublishingRoute   *selection
	ActiveRoute, FinalRoute                                       *selection
	OriginalConfig, FreezingConfig, ReservedConfig, RestoreConfig *configuration
	VerifiedConfig, PublishingConfig, RollbackConfig              *configuration
	Profile                                                       struct {
		ConfigDigest, LocalPV, Digest string
		CSI                           bool `json:",omitempty"`
		SystemdCgroup                 bool `json:",omitempty"`
	}
	ShareSource, ShareStopped, ShareGranted, ShareTarget           *csifence.Share `json:",omitempty"`
	Control                                                        *control        `json:",omitempty"`
	Sibling, SiblingGated, SiblingAfter                            *peerSample     `json:",omitempty"`
	TreeProbeBefore, TreeProbeAfter                                progress
	FrozenDatabase, AttachedDatabase                               string
	OriginalPolicy, ReservedPolicy, ReadyPolicy, PublishedPolicy   *workloadPolicy
	OriginalPlacement, EvictionPlacement                           *placementReceipt
	Group                                                          *group
	SourceRuntime, DestinationRuntime                              process
	App, Kind, Namespace, SubjectUID, Tx, Phase, Target, Storage   string
	Source, Destination                                            task
	Service                                                        service
	Candidate                                                      struct{ UID, Name, ID string }
	Before, After                                                  witness
	Held, Resumed                                                  progress
	SocketPending                                                  *progress
	Rounds                                                         []layer
	DiskCopies                                                     []diskCopy
	VerificationGated, RouteVerified, SourceRetired, StorageFenced bool
	Binding                                                        json.RawMessage
	DurationMs                                                     float64
	StorageCandidate                                               string
	CSISource, CSIDetached, CSITarget                              *csifence.Observation
	AttachIntent                                                   *csifence.AttachGrant
	GrantReceipt                                                   *grantReceipt
	DirectTCP, SessionFenced, SessionRouted                        bool
	SessionService                                                 sessionService
}

// The speed fixture adds a fixed amount of random data. It is
// independent of catalog adoption and does not change import policy.
func (s state) benchmarkMatches(w witness) bool {
	return s.validBenchmark() && w.MemorySHA256 == s.BenchmarkSHA256
}

func (s state) validBenchmark() bool {
	bulk := s.BenchmarkMiB == 512 || s.BenchmarkMiB == 1024 || s.BenchmarkMiB == 2048
	// Large trials use a marker and the last modified page while held.
	// A successful transaction additionally requires a complete readback
	// from the new Service owner after the writer resumes.
	if bulk && s.Phase == "Committed" {
		if s.BenchmarkVerifiedSHA256 != s.BenchmarkSHA256 || !(s.BenchmarkScanMs > 0 && s.BenchmarkScanMs < s.DurationMs) {
			return false
		}
	} else if s.BenchmarkVerifiedSHA256 != "" || s.BenchmarkScanMs != 0 {
		return false
	}
	if s.BenchmarkSHA256 == "" {
		return s.BenchmarkMiB == 0
	}
	// The first 4 MiB runs predate the explicit size field.
	return (s.BenchmarkMiB == 0 || s.BenchmarkMiB == 4 || s.BenchmarkMiB == 16 || bulk) && s.Storage == "none" && s.Kind == "Pod" && s.App == "solo" && s.Source.Container == "redis" &&
		s.Origin == (origin{}) && s.ServiceIsolation && s.RuntimeFirst && s.DirectCRI && s.DirtyPages &&
		txID.MatchString(s.BenchmarkSHA256)
}

func (s state) lateSandbox() bool { return s.Kind != "Pod" || s.Storage == "local" }

// next is intentionally asymmetric. A successfully evicted process can no
// longer be thawed. An unknown API result never counts as a denied eviction.
func (s state) next() []string {
	switch s.Phase {
	case "Preparing":
		return []string{"Copying"}
	case "Copying":
		if len(s.Rounds) == 1 {
			return []string{"Copying"}
		}
		if s.lateSandbox() {
			return []string{"Prepared"}
		}
		return []string{"Reserved"}
	case "Reserved":
		return []string{"SandboxReady"}
	case "SandboxReady":
		if s.lateSandbox() {
			return []string{"Restoring"}
		}
		return []string{"Prepared"}
	case "Prepared":
		return []string{"Holding"}
	case "Holding":
		return []string{"Freezing"}
	case "Freezing":
		return []string{"Paused"}
	case "Paused":
		return []string{"Frozen", "RollingBack"}
	case "Frozen":
		if s.lateSandbox() || s.restartable() {
			return []string{"Evicting", "RollingBack"}
		}
		return []string{"Restoring", "RollingBack"}
	case "Evicting":
		return []string{"Evicted", "EvictionDenied"}
	case "EvictionDenied":
		return []string{"RollingBack"}
	case "RollingBack":
		return []string{"RolledBack"}
	case "Evicted":
		if s.restartable() {
			return []string{"Restoring"}
		}
		switch s.Storage {
		case "local":
			return []string{"RevokingLocal"}
		case "nfs":
			return []string{"ReleasingStorage"}
		case "csi":
			return []string{"AwaitingDetach"}
		}
		return []string{"Reserved"}
	case "RevokingLocal":
		return []string{"LocalRevoked"}
	case "LocalRevoked":
		if s.Origin.Local.RetainClaim {
			return []string{"RelocatingPV"}
		}
		return []string{"ActivatingLocal"}
	case "RelocatingPV":
		return []string{"ActivatingLocal"}
	case "ReleasingStorage":
		return []string{"StorageStopped"}
	case "StorageStopped":
		return []string{"StartingStorage"}
	case "AwaitingDetach":
		return []string{"Detached"}
	case "Detached":
		return []string{"AllowingAttach"}
	case "ActivatingLocal", "StartingStorage", "AllowingAttach":
		return []string{"ReleasedStorage"}
	case "ReleasedStorage":
		return []string{"Reserved"}
	case "Restoring":
		if s.GuardedRestore && !s.restartable() {
			return []string{"Commit", "RollingBack"}
		}
		return []string{"Commit"}
	case "Commit":
		return []string{"Publishing"}
	case "Publishing":
		if s.switchRelay() {
			return []string{"Switching"}
		}
		if s.SupervisedRelay {
			return []string{"Resuming"}
		}
		return []string{"Activated"}
	case "Switching":
		if s.switchRelay() {
			return []string{"Resuming"}
		}
	case "Resuming":
		if s.SupervisedRelay {
			return []string{"Activated"}
		}
	case "Activated":
		return []string{"Committed"}
	}
	return nil
}

// Resume only at documented, durable boundaries. All live fences must be
// checked again by the driver before performing the returned instruction.
func (s state) recovery() (string, error) {
	if !s.validGuard() {
		return "", errors.New("unverified restore choice during recovery")
	}
	if !s.validLayout() {
		return "", errors.New("missing or changed process layout")
	}
	if !stableClaim(s.Storage, s.ClaimState) {
		return "", errors.New("unconfirmed claim state during recovery")
	}
	if !s.validPodScope() {
		return "", errors.New("invalid restartable Pod source fence")
	}
	if !s.validReservation() {
		return "", errors.New("missing or changed standalone reservation")
	}
	switch s.Phase {
	case "Paused", "Frozen", "EvictionDenied":
		if s.guardedRetirement() && s.Phase != "Paused" {
			if s.PendingRestore == nil || s.PodEvicted || s.SourceRetired {
				return "", errors.New("unconfirmed reversible restore")
			}
			return "withdraw-frozen", nil
		}
		return "rollback", nil
	case "Evicted":
		if s.Storage != "local" || s.localBaseline() {
			return "complete-eviction", nil
		}
	case "LocalRevoked":
		if s.inspectLocal() {
			return "complete-eviction", nil
		}
	case "AllowingAttach":
		if s.inspectGrant() {
			return "inspect-grant", nil
		}
	case "StorageStopped", "AwaitingDetach", "Detached":
		return "complete-eviction", nil
	case "RevokingLocal", "RelocatingPV", "ActivatingLocal":
		if s.inspectLocal() {
			return "inspect-local", nil
		}
	case "RollingBack":
		if s.GuardedRestore && s.RestoreDecision != nil {
			return "verify-withdrawal", nil
		}
	case "Restoring":
		if s.inspectable() {
			if s.guardedRetirement() {
				return "complete-retired-restore", nil
			}
			if s.GuardedRestore {
				return "resolve-restore", nil
			}
			return "inspect-restore", nil
		}
	case "Commit":
		return "publish", nil
	case "Publishing", "Switching", "Resuming", "Activated":
		if s.inspectPublication() {
			return "inspect-publication", nil
		}
	case "Committed", "RolledBack":
		return "done", nil
	}
	return "", fmt.Errorf("ambiguous phase %q, keep traffic held", s.Phase)
}

// Restoring is a permit, not a receipt. An interruption may have happened
// on either side of the runtime call. Only inspect the exact single task.
// This decision cannot create another task or publish a route. A guarded
// task can only return to its source with an exclusive worker withdrawal,
// the complete retirement of the waiting Pod and a separate rollback permit.
func (s state) inspectable() bool {
	c := s.Candidate
	if !s.validReservation() || !s.isolatedBeforeRestore() || !s.validTracking() || !s.validOrigin() || !s.benchmarkMatches(s.Before) || !s.residentMatches(s.Before) {
		return false
	}
	if !s.sealedConfig() || s.Group != nil || s.DirectTCP || s.VerificationGated || s.RouteVerified ||
		s.SourceRetired != (s.lateSandbox() || s.restartable()) || s.StorageFenced != (s.Storage != "none") ||
		c.UID == "" || c.Name == "" || c.UID == s.Source.UID || c.ID == s.Source.ID || !txID.MatchString(c.ID) ||
		s.Target == "" || s.Target == s.Source.Node || s.Destination != (task{}) || s.After != (witness{}) ||
		len(s.Rounds) != 3 || s.Rounds[2].Layer != "final" || !txID.MatchString(s.Rounds[2].Digest) ||
		s.Held.Count < 1 || s.Before.Count != s.Held.Count || !token.MatchString(s.Before.RunID) ||
		!token.MatchString(s.Held.Chain) || s.Before.Chain != s.Held.Chain {
		return false
	}
	if s.Storage == "nfs" && (s.StorageCandidate != c.UID ||
		s.ShareTarget.Republished(s.ShareSource, s.ShareStopped, s.ShareGranted, s.Source.Node, s.Target, c.UID) != nil) {
		return false
	}
	if s.Storage == "csi" && (s.StorageCandidate != c.UID ||
		s.CSITarget.Reattached(s.CSISource, s.CSIDetached, s.Source.Node, s.Target, c.UID) != nil) {
		return false
	}
	return s.Source.Container != "postgres" || s.AttachedDatabase == s.FrozenDatabase && txID.MatchString(s.AttachedDatabase)
}

// Bind each incremental round to the preceding verified image. Keep the
// full-image protocol separate, including when inspecting a lost response.
func (s state) validTracking() bool {
	local := s.Storage == "local" && s.App == "solo" && s.Kind == "Pod" && s.Source.Container == "redis" &&
		s.Profile.LocalPV == "cmotion-"+s.Source.Node && s.DirectCRI && s.MountScope != nil && s.SourceRuntime.SystemdCgroup
	if s.DirtyPages && (s.Storage != "none" && !local || s.DirectTCP || s.Group != nil || s.Profile.ConfigDigest != "" ||
		s.SourceRuntime.Tree != (tasktree.Receipt{}) || s.Source.Container != "redis" && s.Source.Container != "memcached" &&
		!(s.Source.Container == "catalog" && s.validOrigin())) {
		return false
	}
	if len(s.Rounds) > 3 {
		return false
	}
	parent := ""
	seen := map[string]bool{}
	for i, r := range s.Rounds {
		if r.FSVerity || r.Packed || r.Primed {
			if !s.DirtyPages || !s.validBenchmark() || s.BenchmarkMiB < 512 || r.FSVerity && i != 0 ||
				r.Packed && (i != 2 || !s.Rounds[0].FSVerity) || r.Primed && !r.Packed {
				return false
			}
		}
		if !s.DirtyPages {
			if r.Method != "" || r.ParentDigest != "" || r.PageBytes != 0 {
				return false
			}
			continue
		}
		limit := int64(native.MaxImage)
		if i == 0 && s.BenchmarkSHA256 != "" && s.validBenchmark() {
			limit = 36 << 20
			if s.BenchmarkMiB == 16 {
				limit = native.MaxInitialPages
			} else if s.BenchmarkMiB >= 512 {
				limit = native.MaxBulkPages
				if s.BenchmarkMiB == 2048 {
					if !r.FSVerity {
						return false
					}
					limit = native.MaxVerityPages
				}
				if r.PageBytes < int64(s.BenchmarkMiB)<<20 || r.Bytes <= r.PageBytes || r.Bytes > r.PageBytes+(9<<20) {
					return false
				}
			}
		}
		if r.Method != []string{"pre-dump", "pre-dump", "incremental"}[i] || r.Layer != []string{"initial", "delta", "final"}[i] ||
			r.ParentDigest != parent || !txID.MatchString(r.Digest) || seen[r.Digest] || r.PageBytes <= 0 || r.PageBytes > limit ||
			r.PageBytes%4096 != 0 || r.Bytes < 0 || r.Bytes == 0 && i != 1 {
			return false
		}
		seen[r.Digest] = true
		parent = r.Digest
	}
	return true
}

func (s state) start() error {
	if !s.validGuard() {
		return errors.New("unexpected restore control at preparation")
	}
	if !s.validLayout() {
		return errors.New("missing or changed process layout")
	}
	if !stableClaim(s.Storage, s.ClaimState) {
		return errors.New("incomplete or unsettled claim state")
	}
	if !s.validPodScope() {
		return errors.New("invalid or missing source Pod scope")
	}
	if !s.initialRelay() {
		return errors.New("invalid supervised relay reservation")
	}
	if !s.validReservation() {
		return errors.New("invalid standalone admission preview")
	}
	if !s.initialRetirement() {
		return errors.New("invalid initial retirement profile")
	}
	if !s.validOrigin() || s.Before.ResidentSHA256 != "" || s.After.ResidentSHA256 != "" {
		return errors.New("invalid initial Pod origin")
	}
	if !s.validBenchmark() || s.Before.MemorySHA256 != "" || s.After.MemorySHA256 != "" {
		return errors.New("invalid initial benchmark witness")
	}
	if !s.validTracking() {
		return errors.New("unsupported incremental checkpoint profile")
	}
	if !s.initialLocal() {
		return errors.New("invalid local bindings or source directory identity")
	}
	if !s.beginMounts() {
		return errors.New("unverified kubelet publication or mount audit scope")
	}
	if _, ok := s.binding(s.SourceRoutes, s.Source.UID); !ok || s.FinalRoutes != nil || s.SourceRoutes != nil && s.DirectTCP {
		return errors.New("unexpected or inconsistent source route audit")
	}
	if s.Profile.SystemdCgroup != s.SourceRuntime.SystemdCgroup || s.DestinationRuntime.SystemdCgroup {
		return errors.New("unexpected cgroup driver in runtime profile")
	}
	if !s.initialCRI() {
		return errors.New("unverified initial CRI identity")
	}
	if !s.initialSelection() {
		return errors.New("unsupported initial Service isolation")
	}
	if !s.validConfig() || s.FreezingConfig != nil || s.ReservedConfig != nil || s.RestoreConfig != nil ||
		s.VerifiedConfig != nil || s.PublishingConfig != nil || s.RollbackConfig != nil {
		return errors.New("invalid initial configuration evidence")
	}
	if !slices.Contains([]string{"Guaranteed", "Burstable", "BestEffort"}, s.Source.QoS) || s.Source.QoS != s.SourceRuntime.QoS {
		return errors.New("missing QoS class or unexpected cgroup")
	}
	if !s.initialDatabase() {
		return errors.New("unverified database identity or storage")
	}
	if s.DestinationRuntime.Tree != (tasktree.Receipt{}) || s.Before.AppPID != 0 || s.After.AppPID != 0 {
		return errors.New("premature process tree observations")
	}
	if tree := s.SourceRuntime.Tree; tree != (tasktree.Receipt{}) && (!tree.Valid() || s.DirectTCP ||
		s.Group != nil || s.Source.Container != "redis" && s.Source.Container != "postgres" ||
		!txID.MatchString(s.SourceRuntime.Sandbox) || s.SourceRuntime.PID < 2) {
		return errors.New("unqualified process tree")
	}
	if !s.initialPolicy() {
		return errors.New("unexpected placement or readiness observations")
	}
	if err := s.beginGroup(); err != nil {
		return err
	}
	if s.Phase != "Preparing" || !txID.MatchString(s.Tx) || s.App == "" || s.SubjectUID == "" || s.Namespace == "" ||
		s.Service.UID == "" || s.Service.IP == "" || !txID.MatchString(s.Source.ID) || s.Source.UID == "" || s.Source.Name == "" ||
		s.Source.Image == "" || s.Source.Node == "" || s.Target == "" || s.Target == s.Source.Node || len(s.Rounds) > 0 ||
		s.RouteVerified || s.SourceRetired || s.StorageFenced || s.VerificationGated || s.Candidate.UID != "" || s.Destination.UID != "" ||
		!slices.Contains([]string{"Pod", "StatefulSet", "Deployment"}, s.Kind) ||
		!slices.Contains([]string{"none", "local", "nfs", "csi"}, s.Storage) || (s.Storage == "local" && s.Kind != "Pod") ||
		((s.Storage == "nfs" || s.Storage == "csi") && s.Kind != "StatefulSet") || s.Storage != "none" && (len(s.Binding) == 0 || s.Binding[0] != '{') {
		return errors.New("invalid transaction identity, storage or source")
	}
	if !s.validControl() || !s.initialAdmission() {
		return errors.New("unverified controller identity, slot or peer")
	}
	if s.Kind == "Pod" && s.Source.UID != s.SubjectUID {
		return errors.New("wrong standalone subject")
	}
	if s.SessionFenced || s.SessionRouted || s.SocketPending != nil || s.DirectTCP && (s.Storage != "none" || s.Kind != "Pod" || s.Source.Container != "redis") {
		return errors.New("unsupported TCP reservation")
	}
	if svc := s.SessionService; svc != (sessionService{}) && (!s.DirectTCP || svc.target() == "" || svc.IP == s.Service.IP || svc.UID == s.Service.UID) {
		return errors.New("invalid session Service")
	}
	if err := s.startShare(); err != nil {
		return err
	}
	if !s.validGrantProfile() || s.AttachIntent != nil || s.GrantReceipt != nil || s.CSIDetached != nil || s.CSITarget != nil || s.StorageCandidate != "" || (s.CSISource != nil) != (s.Storage == "csi") {
		return errors.New("unexpected initial storage evidence")
	}
	if s.Storage == "csi" {
		var b csifence.Binding
		if err := json.Unmarshal(s.Binding, &b); err != nil {
			return err
		}
		return s.CSISource.Published(b, s.Source.Node, s.Target, s.Source.UID)
	}
	return nil
}

func (s state) checkSession(n state) error {
	if s.DirectTCP != n.DirectTCP || n.SessionService != s.SessionService ||
		!reflect.DeepEqual(n.SocketPending, s.SocketPending) && (n.Phase != "Commit" || n.SessionService.IP == "") ||
		n.SessionFenced != s.SessionFenced && (!n.DirectTCP || n.Phase != "Commit" || !n.SessionFenced) ||
		n.SessionRouted != s.SessionRouted && (!n.DirectTCP || n.Phase != "Activated" || !n.SessionRouted) {
		return errors.New("invalid TCP handoff transition")
	}
	if !s.DirectTCP {
		if n.Before.Session != "" || n.Held.DirectID != 0 || n.Resumed.DirectID != 0 {
			return errors.New("unexpected direct client")
		}
		return nil
	}
	client, endpoint := n.SessionService.pair()
	switch n.Phase {
	case "Holding":
		h := n.Held
		addr, err := netip.ParseAddrPort(h.DirectAddr)
		if h.DirectProbes != h.Count || h.DirectID <= 0 || !sessionName.MatchString(h.DirectName) ||
			err != nil || addr.Addr().String() != client || addr.Port() == 0 || h.DirectTarget != n.SessionService.target() {
			return errors.New("incomplete TCP witness")
		}
	case "Freezing":
		w := n.Before
		if w.SocketFD < 3 || w.Session != n.Held.socketDigest(endpoint, w.SocketFD) || w.SocketPeer != n.Held.DirectAddr {
			return errors.New("missing server socket witness")
		}
	case "Commit":
		if !n.SessionFenced || n.SessionService.IP != "" && (n.SocketPending == nil || *n.SocketPending != n.Held) {
			return errors.New("missing TCP fence or in-flight request")
		}
	case "Activated", "RolledBack":
		h, r := n.Held, n.Resumed
		if n.SocketPending != nil && (r.SocketWrites != h.SocketWrites+1 || r.SocketWriteUS <= 0) {
			return errors.New("missing in-flight acknowledgement")
		}
		if (n.Phase == "Activated") != n.SessionRouted || r.DirectID != h.DirectID || r.DirectTarget != h.DirectTarget ||
			r.DirectName != h.DirectName || r.DirectAddr != h.DirectAddr || r.DirectProbes != r.Count || r.DirectProbes != h.DirectProbes+1 {
			return errors.New("direct session changed or unconfirmed")
		}
	}
	return nil
}

func (s state) checkCSI(n state) error {
	if err := s.checkGrant(n); err != nil {
		return err
	}
	if !reflect.DeepEqual(n.CSISource, s.CSISource) ||
		n.Phase != "Detached" && !reflect.DeepEqual(n.CSIDetached, s.CSIDetached) ||
		n.Phase != "Restoring" && !reflect.DeepEqual(n.CSITarget, s.CSITarget) {
		return errors.New("CSI evidence changed outside a verified transition")
	}
	if s.Storage != "csi" {
		if n.CSIDetached != nil || n.CSITarget != nil {
			return errors.New("unexpected CSI evidence")
		}
		return nil
	}
	if n.Phase == "AwaitingDetach" {
		if !n.SourceRetired || n.StorageCandidate == "" || n.StorageCandidate == s.Source.UID {
			return errors.New("CSI release needs a retired source and a new gated candidate")
		}
	} else if n.StorageCandidate != s.StorageCandidate {
		return errors.New("CSI reservation changed")
	}
	switch n.Phase {
	case "Detached":
		return n.CSIDetached.Detached(s.CSISource, s.Source.Node, s.Target, n.StorageCandidate)
	case "Reserved":
		if n.Candidate.UID != s.StorageCandidate {
			return errors.New("unexpected CSI claimant")
		}
	case "Restoring":
		return n.CSITarget.Reattached(s.CSISource, s.CSIDetached, s.Source.Node, s.Target, s.StorageCandidate)
	}
	return nil
}

func (s state) advance(n state) error {
	if !s.keepsGuard(n) {
		return errors.New("missing or changed restore decision, sandbox or retirement proof")
	}
	if !n.validLayout() {
		return errors.New("missing or changed process layout")
	}
	if !sameClaim(s.Storage, s.ClaimState, n.ClaimState) {
		return errors.New("claim capacity or status changed during handoff")
	}
	if !s.keepsPodScope(n) {
		return errors.New("unverified or changed restartable Pod retirement")
	}
	if !s.checkRelay(n) {
		return errors.New("transaction, route or first write changed during supervised release")
	}
	if !s.preservesReservation(n) {
		return errors.New("standalone preview or live reservation mismatch")
	}
	if s.Origin != n.Origin || !n.validOrigin() {
		return errors.New("pre-existing Pod origin changed")
	}
	if n.BenchmarkMiB != s.BenchmarkMiB || n.BenchmarkSHA256 != s.BenchmarkSHA256 || !n.validBenchmark() || n.DirtyPages != s.DirtyPages || !n.validTracking() {
		return errors.New("changed pre-copy mode or invalid CRIU ancestry")
	}
	if !s.checkLocal(n) {
		return errors.New("unverified local replica, reservation or handoff")
	}
	if !s.checkMounts(n) {
		return errors.New("missing, stale or conflicting worker mounts")
	}
	if !s.checkRetirement(n) {
		return errors.New("premature or inconsistent source retirement observation")
	}
	if !s.checkAdmission(n) {
		return errors.New("replacement admission identity or preview changed")
	}
	if !s.checkRoutes(n) {
		return errors.New("changed Service configuration or missing membership proof")
	}
	if s.Profile.LocalPV != n.Profile.LocalPV || s.Profile.SystemdCgroup != n.Profile.SystemdCgroup || s.SourceRuntime.SystemdCgroup != n.SourceRuntime.SystemdCgroup ||
		n.Phase == "Commit" && n.DestinationRuntime.SystemdCgroup != s.SourceRuntime.SystemdCgroup ||
		n.Phase != "Commit" && s.DestinationRuntime.SystemdCgroup != n.DestinationRuntime.SystemdCgroup {
		return errors.New("changed or mismatched cgroup driver")
	}
	if !s.checkCRI(n) {
		return errors.New("unverified or changed CRI task or sandbox")
	}
	if !s.checkSelection(n) {
		return errors.New("service selector, endpoint or isolation proof changed")
	}
	if !s.checkSibling(n) {
		return errors.New("controller, replica or peer progress changed")
	}
	if !s.checkDatabase(n) {
		return errors.New("unverified database session, writes or on-disk image")
	}
	if !s.checkTree(n) {
		return errors.New("unverified process tree or child execution")
	}
	if !s.preservesConfig(n) {
		return errors.New("changed or unverified configuration")
	}
	if !s.preservesPolicy(n) {
		return errors.New("missing or changed placement and readiness evidence")
	}
	if s.Tx != n.Tx || s.Source != n.Source || s.Target != n.Target || s.Service != n.Service ||
		s.Namespace != n.Namespace || s.App != n.App || s.Kind != n.Kind || s.SubjectUID != n.SubjectUID || s.Storage != n.Storage ||
		n.DurationMs < s.DurationMs || !slices.Contains(s.next(), n.Phase) {
		return fmt.Errorf("rejected transition %s to %s or changed transaction identity", s.Phase, n.Phase)
	}
	if err := s.checkShare(n); err != nil {
		return err
	}
	if err := s.checkCSI(n); err != nil {
		return err
	}
	if err := s.checkSession(n); err != nil {
		return err
	}
	if err := s.checkGroup(n); err != nil {
		return err
	}
	if n.StorageFenced != s.StorageFenced && (n.Phase != "ReleasedStorage" || !n.StorageFenced) ||
		n.SourceRetired != s.SourceRetired && (!n.SourceRetired || s.Phase != "Evicted" && n.Phase != "Committed") ||
		n.RouteVerified != s.RouteVerified && (!n.RouteVerified || n.Phase != "Activated" && n.Phase != "RolledBack") ||
		n.VerificationGated != s.VerificationGated && (!n.VerificationGated || n.Phase != "Commit") {
		return errors.New("premature or withdrawn fence evidence")
	}
	copies := len(s.Rounds)
	if n.Phase == "Copying" || n.Phase == "Frozen" {
		copies++
	}
	if copies > 3 || len(n.Rounds) != copies || !slices.Equal(s.Rounds, n.Rounds[:len(s.Rounds)]) {
		return errors.New("inconsistent copy history")
	}
	if n.Storage == "local" && len(n.DiskCopies) != copies {
		return errors.New("missing local replica delta")
	}
	for i, r := range n.Rounds {
		if r.Layer != []string{"initial", "delta", "final"}[i] || !txID.MatchString(r.Digest) || r.Bytes <= 0 && !n.DirtyPages {
			return errors.New("unverified memory layer")
		}
		if n.Storage == "local" && !n.localReceipt(i) {
			return errors.New("foreign or inconsistent local receipt")
		}
	}
	if s.Candidate.UID != "" && (s.Candidate.UID != n.Candidate.UID || s.Candidate.Name != n.Candidate.Name ||
		s.Candidate.ID != "" && n.Candidate.ID != s.Candidate.ID) {
		return errors.New("reserved Pod changed")
	}
	switch n.Phase {
	case "Reserved":
		if n.Candidate.UID == "" || n.Candidate.UID == s.Source.UID || n.Candidate.Name == "" ||
			n.Kind == "StatefulSet" && n.Candidate.Name != s.Source.Name ||
			n.lateSandbox() && !n.SourceRetired || n.Storage != "none" && !n.StorageFenced {
			return errors.New("missing replacement identity or release evidence")
		}
	case "SandboxReady":
		if !txID.MatchString(n.Candidate.ID) || n.Candidate.ID == s.Source.ID {
			return errors.New("missing sandbox claim")
		}
	case "Holding":
		if n.Held.Count < 1 || !token.MatchString(n.Held.Chain) {
			return errors.New("no held write witness")
		}
	case "Freezing":
		w := n.Before
		if !n.benchmarkMatches(w) || !n.residentMatches(w) || !token.MatchString(w.RunID) || w.Hostname == "" || w.Count != n.Held.Count || w.Chain != n.Held.Chain ||
			n.Storage != "none" && (w.FD < 3 || w.Offset <= 0 || !txID.MatchString(w.StorageSHA256)) {
			return errors.New("incomplete application or file witness")
		}
	case "Commit":
		d := n.Destination
		if !n.benchmarkMatches(n.After) || !n.residentMatches(n.After) || !n.VerificationGated || d.QoS != n.Source.QoS || d.QoS != n.DestinationRuntime.QoS ||
			d.UID != n.Candidate.UID || d.ID != n.Candidate.ID || d.Name != n.Candidate.Name ||
			d.Node != n.Target || d.Image != n.Source.Image || d.Container != n.Source.Container || d.IP == "" || n.Before != n.After {
			return errors.New("execution continuity or destination identity unproven")
		}
	case "Activated", "RolledBack":
		if !n.RouteVerified || n.Resumed.Count != n.Held.Count+1 || !token.MatchString(n.Resumed.Chain) ||
			n.Resumed.Chain == n.Held.Chain || n.Before != n.After {
			return errors.New("missing first acknowledgement or route proof")
		}
	case "Committed":
		if !n.SourceRetired {
			return errors.New("source retirement unproven")
		}
	}
	return nil
}
