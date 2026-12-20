package server

import (
	"context"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	api "github.com/osrg/gobgp/v4/api"
	"github.com/osrg/gobgp/v4/internal/pkg/table"
	"github.com/osrg/gobgp/v4/pkg/config/oc"
	"github.com/osrg/gobgp/v4/pkg/packet/bgp"
)

// The export tests below change the export policy of a peer without a soft
// reset, delete the best path of a destination, and check what the peer gets
// when the new best path is rejected by the export policy in force. Without
// ADD-PATH send, the peer must lose the route it was sent, and must get no
// withdrawal for a route it was never sent, whatever the policy says about
// the old best path now.

const (
	exportTestPrefix    = "203.0.113.0/24"
	exportTestForbidden = "forbidden"
	exportTestAddrA     = "192.0.2.1"
	exportTestAddrB     = "192.0.2.2"
	exportTestCommA     = uint32(65000<<16 | 1)
	exportTestCommB     = uint32(65000<<16 | 2)
)

// exportTestPrefixSet returns the prefix set of forbidden space with the given
// members (each covering its longer prefixes).
func exportTestPrefixSet(t *testing.T, members ...string) *table.PrefixSet {
	t.Helper()
	list := make([]oc.Prefix, 0, len(members))
	for _, m := range members {
		list = append(list, oc.Prefix{IpPrefix: netip.MustParsePrefix(m), MasklengthRange: "24..32"})
	}
	set, err := table.NewPrefixSet(oc.PrefixSet{PrefixSetName: exportTestForbidden, PrefixList: list})
	require.NoError(t, err)
	return set
}

// newExportGuardServer starts a server with two established eBGP peers, A
// and B, without ADD-PATH send for family. Each peer's export policy is
// [guard, to-<peer>] with a reject default: the guard rejects forbidden
// space, to-<peer> accepts the paths that carry the peer's community.
func newExportGuardServer(t *testing.T, family bgp.Family) (*BgpServer, *peer, *peer) {
	t.Helper()
	ctx := context.Background()
	s := NewBgpServer()
	go s.Serve()
	require.NoError(t, s.StartBgp(ctx, &api.StartBgpRequest{
		Global: &api.Global{Asn: 65000, RouterId: "192.0.2.254", ListenPort: -1},
	}))

	// The seed member keeps the set non-empty before the prefix under test
	// is forbidden.
	require.NoError(t, s.policy.AddDefinedSet(exportTestPrefixSet(t, "198.51.100.0/24"), false))
	for name, comm := range map[string]string{"comm-a": "65000:1", "comm-b": "65000:2"} {
		set, err := table.NewCommunitySet(oc.CommunitySet{CommunitySetName: name, CommunityList: []string{comm}})
		require.NoError(t, err)
		require.NoError(t, s.policy.AddDefinedSet(set, false))
	}
	for _, def := range []oc.PolicyDefinition{
		{Name: "guard", Statements: []oc.Statement{{
			Name:       "guard-forbidden",
			Conditions: oc.Conditions{MatchPrefixSet: oc.MatchPrefixSet{PrefixSet: exportTestForbidden}},
			Actions:    oc.Actions{RouteDisposition: oc.ROUTE_DISPOSITION_REJECT_ROUTE},
		}}},
		{Name: "to-a", Statements: []oc.Statement{{
			Name:       "to-a",
			Conditions: oc.Conditions{BgpConditions: oc.BgpConditions{MatchCommunitySet: oc.MatchCommunitySet{CommunitySet: "comm-a"}}},
			Actions:    oc.Actions{RouteDisposition: oc.ROUTE_DISPOSITION_ACCEPT_ROUTE},
		}}},
		{Name: "to-b", Statements: []oc.Statement{{
			Name:       "to-b",
			Conditions: oc.Conditions{BgpConditions: oc.BgpConditions{MatchCommunitySet: oc.MatchCommunitySet{CommunitySet: "comm-b"}}},
			Actions:    oc.Actions{RouteDisposition: oc.ROUTE_DISPOSITION_ACCEPT_ROUTE},
		}}},
	} {
		p, err := table.NewPolicy(def)
		require.NoError(t, err)
		require.NoError(t, s.policy.AddPolicy(p, false))
	}

	peers := make([]*peer, 0, 2)
	for i, tc := range []struct {
		addr, policy string
	}{{exportTestAddrA, "to-a"}, {exportTestAddrB, "to-b"}} {
		p := newPeerandInfo(t, 65000, 65001+uint32(i), tc.addr, s.globalRib)
		p.policy = s.policy
		p.fsm.familyMap.Store(map[bgp.Family]bgp.BGPAddPathMode{family: bgp.BGP_ADD_PATH_NONE})
		p.fsm.state.Store(bgp.BGP_FSM_ESTABLISHED)
		require.NoError(t, s.policy.AddPolicyAssignment(tc.addr, table.POLICY_DIRECTION_EXPORT,
			[]*oc.PolicyDefinition{{Name: "guard"}, {Name: tc.policy}}, table.ROUTE_TYPE_REJECT))
		peers = append(peers, p)
	}
	require.NoError(t, s.mgmtOperation(func() error {
		for _, p := range peers {
			p.updatePolicyIDs()
			s.neighborMap[netip.MustParseAddr(p.ID())] = p
		}
		return nil
	}, true))
	t.Cleanup(func() {
		require.NoError(t, s.mgmtOperation(func() error {
			for _, p := range peers {
				delete(s.neighborMap, netip.MustParseAddr(p.ID()))
			}
			return nil
		}, false))
		for _, p := range peers {
			cleanInfiniteChannel(p.fsm.outgoingCh)
		}
		require.NoError(t, s.StopBgp(ctx, &api.StopBgpRequest{}))
	})
	return s, peers[0], peers[1]
}

// exportTestPath is a local path of exportTestPrefix in family with the
// given next hop, local preference and community. Local paths of one
// destination stay side by side (no implicit withdrawal), as API paths do.
func exportTestPath(t *testing.T, family bgp.Family, nexthop string, localPref, community uint32) *table.Path {
	t.Helper()
	return exportTestPathOf(t, family, exportTestPrefix, nexthop, localPref, community)
}

// exportTestPathFor is a local path of prefix with the defaults of the tests.
func exportTestPathFor(t *testing.T, family bgp.Family, prefix, nexthop string) *table.Path {
	t.Helper()
	return exportTestPathOf(t, family, prefix, nexthop, 100, exportTestCommA)
}

func exportTestPathOf(t *testing.T, family bgp.Family, p, nexthop string, localPref, community uint32) *table.Path {
	t.Helper()
	prefix := netip.MustParsePrefix(p)
	attrs := []bgp.PathAttributeInterface{
		bgp.NewPathAttributeOrigin(0),
		bgp.NewPathAttributeLocalPref(localPref),
		bgp.NewPathAttributeCommunities([]uint32{community}),
	}
	var nlri bgp.NLRI
	var err error
	switch family {
	case bgp.RF_IPv4_UC:
		nlri, err = bgp.NewIPAddrPrefix(prefix)
		require.NoError(t, err)
		nh, err := bgp.NewPathAttributeNextHop(netip.MustParseAddr(nexthop))
		require.NoError(t, err)
		attrs = append(attrs, nh)
	case bgp.RF_IPv4_MPLS:
		nlri, err = bgp.NewLabeledIPAddrPrefix(prefix, *bgp.NewMPLSLabelStack(100 + localPref))
		require.NoError(t, err)
		mp, err := bgp.NewPathAttributeMpReachNLRI(family, []bgp.PathNLRI{{NLRI: nlri}}, netip.MustParseAddr(nexthop))
		require.NoError(t, err)
		attrs = append(attrs, mp)
	default:
		t.Fatalf("unsupported family %s", family)
	}
	return table.NewPath(family, nil, bgp.PathNLRI{NLRI: nlri}, false, attrs, time.Now(), true)
}

// withdrawInstalled withdraws the installed path of the destination whose
// next hop is nexthop.
func withdrawInstalled(t *testing.T, s *BgpServer, family bgp.Family, nexthop string) {
	t.Helper()
	paths := s.globalRib.GetPathList(table.GLOBAL_RIB_NAME, 0, []bgp.Family{family})
	i := slices.IndexFunc(paths, func(p *table.Path) bool { return p.GetNexthop() == netip.MustParseAddr(nexthop) })
	require.GreaterOrEqual(t, i, 0, "no installed path with next hop %s", nexthop)
	s.propagateUpdate(nil, []*table.Path{paths[i].Clone(true)})
}

// requireSent checks that the peer was sent exactly one UPDATE entry for the
// prefix: a withdrawal, or an advertisement carrying community.
func requireSent(t *testing.T, got []*table.Path, withdraw bool, community uint32, msg string) {
	t.Helper()
	require.Len(t, got, 1, msg)
	require.Equal(t, exportTestPrefix, got[0].GetPrefix(), msg)
	require.Equal(t, withdraw, got[0].IsWithdraw, msg)
	if !withdraw {
		require.Contains(t, got[0].GetCommunities(), community, msg)
	}
}

var exportTestFamilies = []bgp.Family{bgp.RF_IPv4_UC, bgp.RF_IPv4_MPLS}

// twoPathsWithExportedBest installs the best path (community A, so exported
// to A) and a fallback with fallbackComm, and returns once A has the best
// path and B has nothing.
func twoPathsWithExportedBest(t *testing.T, s *BgpServer, family bgp.Family, a, b *peer, fallbackComm uint32) {
	t.Helper()
	s.propagateUpdate(nil, []*table.Path{exportTestPath(t, family, "10.0.0.1", 200, exportTestCommA)})
	requireSent(t, drainOutgoing(a), false, exportTestCommA, "A gets the best path")
	s.propagateUpdate(nil, []*table.Path{exportTestPath(t, family, "10.0.0.2", 100, fallbackComm)})
	require.Empty(t, drainOutgoing(a), "the fallback does not change the best path")
	require.Empty(t, drainOutgoing(b), "B is never sent the best path")
}

// TestExportWithdrawsSentPathWhenGrownPolicyRejectsNewBest: the prefix
// becomes forbidden after the best path was sent to A, the best path is
// deleted, and the guard rejects the fallback that is now best. A must lose
// the route; B, which was never sent anything, must get nothing.
func TestExportWithdrawsSentPathWhenGrownPolicyRejectsNewBest(t *testing.T) {
	for _, family := range exportTestFamilies {
		for _, tc := range []struct {
			name         string
			fallbackComm uint32
		}{{"fallback-same-receiver", exportTestCommA}, {"fallback-other-receiver", exportTestCommB}} {
			t.Run(family.String()+"/"+tc.name, func(t *testing.T) {
				s, a, b := newExportGuardServer(t, family)
				twoPathsWithExportedBest(t, s, family, a, b, tc.fallbackComm)

				require.NoError(t, s.policy.AddDefinedSet(exportTestPrefixSet(t, exportTestPrefix), false))
				withdrawInstalled(t, s, family, "10.0.0.1")

				requireSent(t, drainOutgoing(a), true, 0, "A loses the route it was sent")
				require.Empty(t, drainOutgoing(b), "B gets no withdrawal for a route it was never sent")
				require.Len(t, s.globalRib.GetPathList(table.GLOBAL_RIB_NAME, 0, []bgp.Family{family}), 1)
				require.Equal(t, 0, a.advertisedRoutes([]bgp.Family{family}), "A's sent state is empty")
			})
		}
	}
}

// TestExportFollowsDeletionWithUnchangedPolicy is the control: the same
// deletion with the export policy unchanged. With the fallback for A, A gets
// the fallback in place of the deleted path (an implicit replacement, no
// withdrawal); with the fallback for B, A loses the route and B gets it.
func TestExportFollowsDeletionWithUnchangedPolicy(t *testing.T) {
	for _, family := range exportTestFamilies {
		t.Run(family.String()+"/fallback-same-receiver", func(t *testing.T) {
			s, a, b := newExportGuardServer(t, family)
			twoPathsWithExportedBest(t, s, family, a, b, exportTestCommA)
			withdrawInstalled(t, s, family, "10.0.0.1")
			requireSent(t, drainOutgoing(a), false, exportTestCommA, "A gets the fallback")
			require.Empty(t, drainOutgoing(b))
		})
		t.Run(family.String()+"/fallback-other-receiver", func(t *testing.T) {
			s, a, b := newExportGuardServer(t, family)
			twoPathsWithExportedBest(t, s, family, a, b, exportTestCommB)
			withdrawInstalled(t, s, family, "10.0.0.1")
			requireSent(t, drainOutgoing(a), true, 0, "A loses the route")
			requireSent(t, drainOutgoing(b), false, exportTestCommB, "B gets the fallback")
		})
	}
}

// TestExportSendsNoWithdrawalForPathNeverSent: the best path was rejected
// by the guard when it was installed, so A was never sent it. The guard then
// shrinks (no soft reset), the best path is deleted, and A's policy rejects
// the new best. The old best passes the policy in force now, but A never had
// it: A must get no withdrawal.
func TestExportSendsNoWithdrawalForPathNeverSent(t *testing.T) {
	for _, family := range exportTestFamilies {
		t.Run(family.String(), func(t *testing.T) {
			s, a, b := newExportGuardServer(t, family)
			forbidden := exportTestPrefixSet(t, exportTestPrefix)
			require.NoError(t, s.policy.AddDefinedSet(forbidden, false))
			s.propagateUpdate(nil, []*table.Path{exportTestPath(t, family, "10.0.0.1", 200, exportTestCommA)})
			s.propagateUpdate(nil, []*table.Path{exportTestPath(t, family, "10.0.0.2", 100, exportTestCommB)})
			require.Empty(t, drainOutgoing(a), "the guard rejects the best path")
			require.Empty(t, drainOutgoing(b))

			require.NoError(t, s.policy.DeleteDefinedSet(forbidden, false))
			withdrawInstalled(t, s, family, "10.0.0.1")

			require.Empty(t, drainOutgoing(a), "A gets no withdrawal for a route it was never sent")
			requireSent(t, drainOutgoing(b), false, exportTestCommB, "B gets the new best")
		})
	}
}
