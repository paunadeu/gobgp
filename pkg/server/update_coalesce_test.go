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

// receive applies the UPDATEs in order, as the receiver does, and returns the
// routes it holds afterwards. Without ADD-PATH the identifier is not on the
// wire, so it is 0.
func receive(t *testing.T, msgs []*bgp.BGPMessage, addPath bool) map[wireRoute]bool {
	t.Helper()
	held := make(map[wireRoute]bool)
	route := func(n bgp.PathNLRI) wireRoute {
		r := wireRoute{prefix: n.NLRI.String()}
		if addPath {
			r.id = n.ID
		}
		return r
	}
	for _, msg := range msgs {
		u, ok := msg.Body.(*bgp.BGPUpdate)
		require.True(t, ok)
		for _, n := range u.WithdrawnRoutes {
			delete(held, route(n))
		}
		for _, a := range u.PathAttributes {
			if un, ok := a.(*bgp.PathAttributeMpUnreachNLRI); ok {
				for _, n := range un.Value {
					delete(held, route(n))
				}
			}
		}
		for _, n := range u.NLRI {
			held[route(n)] = true
		}
		for _, a := range u.PathAttributes {
			if re, ok := a.(*bgp.PathAttributeMpReachNLRI); ok {
				for _, n := range re.Value {
					held[route(n)] = true
				}
			}
		}
	}
	return held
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

// TestCoalescedUpdatesKeepLastActionPerWireRoute: the send loop packs the
// queued messages of a peer into one pass, and the packer emits withdrawals
// before announcements. Without ADD-PATH send the paths of one destination
// are one route on the wire, so "announce A, announce B, withdraw B" must
// leave the receiver without the route. With ADD-PATH send A and B are two
// routes, and A stays.
func TestCoalescedUpdatesKeepLastActionPerWireRoute(t *testing.T) {
	for _, family := range exportTestFamilies {
		for _, tc := range []struct {
			name    string
			mode    bgp.BGPAddPathMode
			addPath bool
		}{{"no-add-path", bgp.BGP_ADD_PATH_NONE, false}, {"add-path-send", bgp.BGP_ADD_PATH_SEND, true}} {
			t.Run(family.String()+"/"+tc.name, func(t *testing.T) {
				a, b := twoInstalledPaths(t, family)
				options := &bgp.MarshallingOption{AddPath: map[bgp.Family]bgp.BGPAddPathMode{family: tc.mode}}
				held := receive(t, table.CreateUpdateMsgFromPaths([]*table.Path{a, b, b.Clone(true)}, options), tc.addPath)
				if tc.addPath {
					require.Equal(t, map[wireRoute]bool{{exportTestPrefix, a.LocalID()}: true}, held)
				} else {
					require.Empty(t, held, "the withdrawal is the last action for the route")
				}
			})
		}
	}
}

// TestUncoalescedUpdatesAreUnchanged: what is not a repeat of one route on
// the wire goes out as before, one action per path.
func TestUncoalescedUpdatesAreUnchanged(t *testing.T) {
	for _, family := range exportTestFamilies {
		t.Run(family.String(), func(t *testing.T) {
			a, b := twoInstalledPaths(t, family)
			options := &bgp.MarshallingOption{AddPath: map[bgp.Family]bgp.BGPAddPathMode{family: bgp.BGP_ADD_PATH_NONE}}

			// One announcement, then one withdrawal, each in a pass of its own.
			require.Equal(t, map[wireRoute]bool{{prefix: exportTestPrefix}: true},
				receive(t, table.CreateUpdateMsgFromPaths([]*table.Path{a}, options), false))
			msgs := table.CreateUpdateMsgFromPaths([]*table.Path{a.Clone(true)}, options)
			require.Len(t, msgs, 1)
			u := msgs[0].Body.(*bgp.BGPUpdate)
			require.Empty(t, u.NLRI)
			withdrawn := len(u.WithdrawnRoutes)
			for _, attr := range u.PathAttributes {
				if un, ok := attr.(*bgp.PathAttributeMpUnreachNLRI); ok {
					withdrawn += len(un.Value)
				}
			}
			require.Equal(t, 1, withdrawn)

			// Two destinations in one pass: both announced.
			other := exportTestPathFor(t, family, "198.51.100.0/24", "10.0.0.3")
			require.Equal(t, map[wireRoute]bool{{prefix: exportTestPrefix}: true, {prefix: "198.51.100.0/24"}: true},
				receive(t, table.CreateUpdateMsgFromPaths([]*table.Path{a, other}, options), false))

			// A replacement in one pass: the receiver holds the newer path.
			msgs = table.CreateUpdateMsgFromPaths([]*table.Path{a, b}, options)
			require.Equal(t, map[wireRoute]bool{{prefix: exportTestPrefix}: true}, receive(t, msgs, false))
			announced := 0
			for _, m := range msgs {
				u := m.Body.(*bgp.BGPUpdate)
				announced += len(u.NLRI)
				for _, attr := range u.PathAttributes {
					if re, ok := attr.(*bgp.PathAttributeMpReachNLRI); ok {
						announced += len(re.Value)
						require.Equal(t, b.GetNexthop(), re.Nexthop, "the last path is the one sent")
					}
					if nh, ok := attr.(*bgp.PathAttributeNextHop); ok {
						require.Equal(t, b.GetNexthop(), nh.Value, "the last path is the one sent")
					}
				}
			}
			require.Equal(t, 1, announced, "one announcement for one route on the wire")
		})
	}
}
