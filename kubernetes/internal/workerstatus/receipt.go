// Package workerstatus binds a pairwise compatibility comparison to
// specific worker boots without exporting CPU flags or binary paths.
package workerstatus

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/observation"
)

const schema = "cmotion.worker.v1"

var (
	uuid       = regexp.MustCompile("^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")
	digest     = regexp.MustCompile("^[0-9a-f]{64}$")
	ErrInvalid = errors.New("invalid, incomplete or duplicate worker observations")
)

func Hash(kind, data string) string {
	sum := sha256.Sum256([]byte(kind + "\x00" + data))
	return hex.EncodeToString(sum[:])
}

type Host struct {
	Arch        string `json:"arch"`
	Kernel      string `json:"kernel"`
	PageBytes   int    `json:"pageBytes"`
	Processors  int    `json:"processors"`
	CPU         string `json:"cpu"`
	Controllers string `json:"controllers"`
	LSM         string `json:"lsm"`
	CRIU        string `json:"criu"`
	Runc        string `json:"runc"`
}

type Receipt struct {
	Schema       string `json:"schema"`
	Node         string `json:"node"`
	UID          string `json:"uid"`
	Boot         string `json:"boot"`
	ObservedAtMS int64  `json:"observedAtMs"`
	Host
	Checksum string `json:"checksum"`
}

func (r Receipt) checksum() string {
	r.Checksum = ""
	raw, _ := json.Marshal(r)
	return Hash(schema, string(raw))
}

func (r Receipt) valid() bool {
	if r.Schema != schema || !observation.Name(r.Node) || !uuid.MatchString(r.UID) || r.ObservedAtMS <= 0 ||
		r.Arch != "amd64" && r.Arch != "arm64" || r.Processors < 1 || r.Processors > 65536 ||
		r.PageBytes != 4096 && (r.Arch != "arm64" || r.PageBytes != 16384 && r.PageBytes != 65536) ||
		r.LSM != "" && !digest.MatchString(r.LSM) || r.CRIU == r.Runc || r.Checksum != r.checksum() {
		return false
	}
	for _, key := range []string{r.Boot, r.Kernel, r.CPU, r.Controllers, r.CRIU, r.Runc} {
		if !digest.MatchString(key) {
			return false
		}
	}
	return true
}

func New(name, uid, boot string, h Host, t time.Time) (Receipt, error) {
	r := Receipt{Schema: schema, Node: name, UID: uid, Boot: Hash("boot", boot), Host: h, ObservedAtMS: t.UnixMilli()}
	r.Checksum = r.checksum()
	if !uuid.MatchString(boot) || !r.valid() {
		return Receipt{}, ErrInvalid
	}
	return r, nil
}

func (r Receipt) Matches(name, uid, boot, arch, kernel string, now time.Time) bool {
	return r.valid() && r.Node == name && r.UID == uid && uuid.MatchString(boot) && r.Boot == Hash("boot", boot) &&
		r.Arch == arch && kernel != "" && r.Kernel == Hash("kernel", kernel) &&
		r.ObservedAtMS >= now.Add(-2*time.Minute).UnixMilli() && r.ObservedAtMS <= now.Add(5*time.Second).UnixMilli()
}

func Read(src io.Reader) ([]Receipt, error) {
	return observation.Read(src, 1<<20, ErrInvalid, func(r Receipt) (string, bool) { return r.Node, r.valid() })
}
