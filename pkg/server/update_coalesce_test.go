package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/osrg/gobgp/v4/internal/pkg/table"
	"github.com/osrg/gobgp/v4/pkg/config/oc"
	"github.com/osrg/gobgp/v4/pkg/packet/bgp"
)

// wireRoute is a route as the receiver holds it: its NLRI and, with ADD-PATH,
// its path identifier.
type wireRoute struct {
	prefix string
	id     uint32
}

// wireActions are the withdrawals and announcements of a set of UPDATEs, in
// the order they go out.
type wireActions struct {
	withdrawn, announced []wireRoute
}

func actionsOf(t *testing.T, msgs []*bgp.BGPMessage, addPath bool) []wireActions {
	t.Helper()
	route := func(n bgp.PathNLRI) wireRoute {
		r := wireRoute{prefix: n.NLRI.String()}
		if addPath {
			r.id = n.ID
		}
		return r
	}
	out := make([]wireActions, 0, len(msgs))
	for _, msg := range msgs {
		u, ok := msg.Body.(*bgp.BGPUpdate)
		require.True(t, ok)
		var a wireActions
		for _, n := range u.WithdrawnRoutes {
			a.withdrawn = append(a.withdrawn, route(n))
		}
		for _, n := range u.NLRI {
			a.announced = append(a.announced, route(n))
		}
		for _, attr := range u.PathAttributes {
			switch v := attr.(type) {
			case *bgp.PathAttributeMpUnreachNLRI:
				for _, n := range v.Value {
					a.withdrawn = append(a.withdrawn, route(n))
				}
			case *bgp.PathAttributeMpReachNLRI:
				for _, n := range v.Value {
					a.announced = append(a.announced, route(n))
				}
			}
		}
		out = append(out, a)
	}
	return out
}

// receive applies the UPDATEs in order to what the receiver held before, as
// the receiver does, and returns what it holds afterwards. Without ADD-PATH
// the identifier is not on the wire, so it is 0.
func receive(t *testing.T, held map[wireRoute]bool, msgs []*bgp.BGPMessage, addPath bool) map[wireRoute]bool {
	t.Helper()
	after := make(map[wireRoute]bool, len(held))
	for r := range held {
		after[r] = true
	}
	for _, a := range actionsOf(t, msgs, addPath) {
		for _, r := range a.withdrawn {
			delete(after, r)
		}
		for _, r := range a.announced {
			after[r] = true
		}
	}
	return after
}

// count returns the number of withdrawals and announcements in msgs.
func count(t *testing.T, msgs []*bgp.BGPMessage) (withdrawn, announced int) {
	t.Helper()
	for _, a := range actionsOf(t, msgs, false) {
		withdrawn += len(a.withdrawn)
		announced += len(a.announced)
	}
	return withdrawn, announced
}

// twoInstalledPaths returns two paths of exportTestPrefix in family, installed
// in one destination, so each has a local path ID of its own.
func twoInstalledPaths(t *testing.T, family bgp.Family) (*table.Path, *table.Path) {
	t.Helper()
	rib := table.NewTableManager(logger, []bgp.Family{family}, oc.RouteSelectionOptionsConfig{}, oc.UseMultiplePathsConfig{})
	a := exportTestPath(t, family, "10.0.0.1", 200, exportTestCommA)
	b := exportTestPath(t, family, "10.0.0.2", 100, exportTestCommB)
	rib.Update(a)
	rib.Update(b)
	require.NotZero(t, a.LocalID())
	require.NotZero(t, b.LocalID())
	require.NotEqual(t, a.LocalID(), b.LocalID())
	return a, b
}

func addPathOption(family bgp.Family, mode bgp.BGPAddPathMode) *bgp.MarshallingOption {
	return &bgp.MarshallingOption{AddPath: map[bgp.Family]bgp.BGPAddPathMode{family: mode}}
}

// TestCoalescedUpdatesKeepLastActionPerWireRoute: the send loop packs the
// queued messages of a peer into one pass, and the packer emits withdrawals
// before announcements. Without ADD-PATH send the paths of one destination
// are one route on the wire, so "announce A, announce B, withdraw B" must
// take the route from a receiver that held it. With ADD-PATH send A and B are
// two routes, and A stays.
func TestCoalescedUpdatesKeepLastActionPerWireRoute(t *testing.T) {
	for _, family := range exportTestFamilies {
		t.Run(family.String()+"/no-add-path", func(t *testing.T) {
			a, b := twoInstalledPaths(t, family)
			held := map[wireRoute]bool{{prefix: exportTestPrefix}: true}
			msgs := table.CreateUpdateMsgFromPaths([]*table.Path{a, b, b.Clone(true)}, addPathOption(family, bgp.BGP_ADD_PATH_NONE))
			require.Empty(t, receive(t, held, msgs, false), "the withdrawal is the last action for the route")
			withdrawn, announced := count(t, msgs)
			require.Equal(t, 1, withdrawn)
			require.Zero(t, announced)
		})
		t.Run(family.String()+"/add-path-send", func(t *testing.T) {
			a, b := twoInstalledPaths(t, family)
			held := map[wireRoute]bool{{exportTestPrefix, b.LocalID()}: true}
			msgs := table.CreateUpdateMsgFromPaths([]*table.Path{a, b, b.Clone(true)}, addPathOption(family, bgp.BGP_ADD_PATH_SEND))
			require.Equal(t, map[wireRoute]bool{{exportTestPrefix, a.LocalID()}: true}, receive(t, held, msgs, true))
		})
	}
}

// TestUncoalescedUpdatesAreUnchanged: what is not "an announcement, then a
// withdrawal of the same route on the wire" goes out as before.
func TestUncoalescedUpdatesAreUnchanged(t *testing.T) {
	for _, family := range exportTestFamilies {
		t.Run(family.String(), func(t *testing.T) {
			a, b := twoInstalledPaths(t, family)
			options := addPathOption(family, bgp.BGP_ADD_PATH_NONE)
			route := wireRoute{prefix: exportTestPrefix}

			// One announcement, then one withdrawal, each in a pass of its own.
			msgs := table.CreateUpdateMsgFromPaths([]*table.Path{a}, options)
			require.Equal(t, map[wireRoute]bool{route: true}, receive(t, nil, msgs, false))
			msgs = table.CreateUpdateMsgFromPaths([]*table.Path{a.Clone(true)}, options)
			withdrawn, announced := count(t, msgs)
			require.Equal(t, [2]int{1, 0}, [2]int{withdrawn, announced})

			// A withdrawal, then a replacement: both go out, the withdrawal
			// first, so the peer loses the old route even when the new one
			// cannot be sent.
			msgs = table.CreateUpdateMsgFromPaths([]*table.Path{a.Clone(true), b}, options)
			withdrawn, announced = count(t, msgs)
			require.Equal(t, [2]int{1, 1}, [2]int{withdrawn, announced})
			require.Equal(t, map[wireRoute]bool{route: true}, receive(t, map[wireRoute]bool{route: true}, msgs, false))

			// Two announcements of one destination: both go out.
			msgs = table.CreateUpdateMsgFromPaths([]*table.Path{a, b}, options)
			withdrawn, announced = count(t, msgs)
			require.Equal(t, [2]int{0, 2}, [2]int{withdrawn, announced})

			// Two destinations, one withdrawn: the other is still announced.
			other := exportTestPathFor(t, family, "198.51.100.0/24", "10.0.0.3")
			msgs = table.CreateUpdateMsgFromPaths([]*table.Path{other, a.Clone(true)}, options)
			require.Equal(t, map[wireRoute]bool{{prefix: "198.51.100.0/24"}: true},
				receive(t, map[wireRoute]bool{route: true}, msgs, false))
		})
	}
}
