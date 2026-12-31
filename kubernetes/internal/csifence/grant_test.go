package csifence

import (
	"math"
	"strings"
	"testing"
)

func TestConditionalGrantPinsDetachedGenerationAndClaimant(t *testing.T) {
	a, d, b := proofs()
	tx := strings.Repeat("d", 64)
	g, err := d.GrantFor(&a, "a", "b", "new", tx)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.ConfirmGrant(&a, "a", "b", "new", tx, g, g); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*AttachGrant){
		func(x *AttachGrant) { x.Node = "a" }, func(x *AttachGrant) { x.Generation++ },
		func(x *AttachGrant) { x.Key = tx }, func(x *AttachGrant) { x.Transaction = "other" },
		func(x *AttachGrant) { x.CandidateUID = "old" }, func(x *AttachGrant) { x.SourceUID = "new" },
		func(x *AttachGrant) { x.ClaimUID = "other" }, func(x *AttachGrant) { x.VolumeUID = "other" },
		func(x *AttachGrant) { x.AttachmentUID = "other" }, func(x *AttachGrant) { x.Registration = "other" },
		func(x *AttachGrant) { x.DriverUID = "other" }, func(x *AttachGrant) { *x = AttachGrant{} },
	} {
		bad := g
		edit(&bad)
		if d.ConfirmGrant(&a, "a", "b", "new", tx, g, bad) == nil || d.ConfirmGrant(&a, "a", "b", "new", tx, bad, bad) == nil {
			t.Fatal("accepted changed grant", bad)
		}
	}
	for _, fresh := range []*Observation{nil, &a, &b} {
		if fresh.ConfirmGrant(&a, "a", "b", "new", tx, g, g) == nil {
			t.Fatal("accepted ambiguous or published device")
		}
	}
	if _, err := d.GrantFor(&a, "a", "b", "new", ""); err == nil {
		t.Fatal("missing transaction")
	}
	a.Provider.Generation = math.MaxUint64 - 1
	d.Provider.Generation = math.MaxUint64
	if _, err := d.GrantFor(&a, "a", "b", "new", tx); err == nil {
		t.Fatal("generation would wrap")
	}
}
