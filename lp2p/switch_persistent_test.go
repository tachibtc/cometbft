package lp2p

import (
	"context"
	"strings"
	"testing"
	"time"

	ma "github.com/multiformats/go-multiaddr"
	"github.com/stretchr/testify/require"
	"github.com/tachibtc/cometbft/libs/log"
	"github.com/tachibtc/cometbft/p2p"
	"github.com/tachibtc/cometbft/test/utils"
)

// undialable is an address the QUIC-only test hosts have no transport for, so
// every dial to it fails at once and a reconnect loop spends its time in
// backoff, which is what these tests need to observe.
func undialable(t *testing.T) ma.Multiaddr {
	t.Helper()
	addr, err := ma.NewMultiaddr("/ip4/127.0.0.1/tcp/1")
	require.NoError(t, err)
	return addr
}

func startTestSwitch(t *testing.T, host *Host, logger log.Logger) *Switch {
	t.Helper()
	sw, err := NewSwitch(nil, host, []SwitchReactor{}, p2p.NopMetrics(), logger)
	require.NoError(t, err)
	require.NoError(t, sw.Start())
	t.Cleanup(func() { _ = sw.Stop() })
	return sw
}

func TestSwitchRuntimePersistentPeers(t *testing.T) {
	t.Run("ConnectionAddsOnlyPersistentPeers", func(t *testing.T) {
		// A has no bootstrap peers. B is made persistent at runtime with no
		// address, as tachid does for a genesis validator the DHT hasn't found
		// yet. C is any other peer.
		var (
			ctx   = context.Background()
			ports = utils.GetFreePorts(t, 3)
			hostA = makeTestHost(t, ports[0], withLogging())
			hostB = makeTestHost(t, ports[1], withLogging())
			hostC = makeTestHost(t, ports[2], withLogging())
			logs  = &syncBuffer{}
		)
		switchA := startTestSwitch(t, hostA, log.NewTMLogger(logs))
		switchA.EnsurePersistentPeer(hostB.ID())

		// When B and C connect to A at the libp2p level (as a DHT would)...
		require.NoError(t, hostB.Connect(ctx, hostA.AddrInfo()))
		require.NoError(t, hostC.Connect(ctx, hostA.AddrInfo()))

		// ...B becomes a peer, persistent, and C does not.
		require.Eventually(t, func() bool {
			return switchA.Peers().Get(peerIDToKey(hostB.ID())) != nil
		}, 3*time.Second, 50*time.Millisecond, "persistent peer B should be added on connect")
		require.True(t, switchA.Peers().Get(peerIDToKey(hostB.ID())).(*Peer).IsPersistent())

		time.Sleep(500 * time.Millisecond)
		require.Nil(t, switchA.Peers().Get(peerIDToKey(hostC.ID())), "a peer that isn't persistent must not be added on connect")
	})

	t.Run("ConnectionCutsBackoffShort", func(t *testing.T) {
		// A knows B only by an address it can't dial, so its reconnect loop
		// fails and backs off: 1s, 2s, 4s, 8s...
		var (
			ctx   = context.Background()
			ports = utils.GetFreePorts(t, 2)
			hostA = makeTestHost(t, ports[0], withLogging())
			hostB = makeTestHost(t, ports[1], withLogging())
			logs  = &syncBuffer{}
		)
		switchA := startTestSwitch(t, hostA, log.NewTMLogger(logs))
		switchA.EnsurePersistentPeer(hostB.ID(), undialable(t))

		// Wait for four failures: the loop is now in an 8s wait.
		require.Eventually(t, func() bool {
			return strings.Count(logs.String(), "Failed to reconnect to peer") >= 4
		}, 15*time.Second, 50*time.Millisecond)

		// When B connects to A, B is added well before that wait ends.
		connected := time.Now()
		require.NoError(t, hostB.Connect(ctx, hostA.AddrInfo()))
		require.Eventually(t, func() bool {
			return switchA.Peers().Get(peerIDToKey(hostB.ID())) != nil
		}, 2*time.Second, 20*time.Millisecond, "a connection should wake the reconnect loop")
		t.Logf("B added %v after it connected", time.Since(connected).Round(time.Millisecond))
	})

	t.Run("OneReconnectLoopPerPeer", func(t *testing.T) {
		var (
			ports = utils.GetFreePorts(t, 2)
			hostA = makeTestHost(t, ports[0], withLogging())
			hostB = makeTestHost(t, ports[1], withLogging())
		)
		switchA := startTestSwitch(t, hostA, log.NewNopLogger())
		for range 5 {
			switchA.EnsurePersistentPeer(hostB.ID(), undialable(t))
			switchA.redial(hostB.AddrInfo(), switchA.persistentOpts(hostB.ID()))
		}
		switchA.mu.Lock()
		loops := len(switchA.redialing)
		switchA.mu.Unlock()
		require.Equal(t, 1, loops)
	})

	t.Run("RegisteredBeforeStart", func(t *testing.T) {
		var (
			ports = utils.GetFreePorts(t, 2)
			hostA = makeTestHost(t, ports[0], withLogging())
			hostB = makeTestHost(t, ports[1], withLogging())
		)
		switchA, err := NewSwitch(nil, hostA, []SwitchReactor{}, p2p.NopMetrics(), log.NewNopLogger())
		require.NoError(t, err)
		switchA.EnsurePersistentPeer(hostB.ID(), hostB.AddrInfo().Addrs...)
		require.Zero(t, switchA.Peers().Size(), "nothing is dialed before Start")

		require.NoError(t, switchA.Start())
		t.Cleanup(func() { _ = switchA.Stop() })
		require.Eventually(t, func() bool {
			return switchA.Peers().Get(peerIDToKey(hostB.ID())) != nil
		}, 5*time.Second, 50*time.Millisecond, "a peer registered before Start should be dialed by Start")
	})

	t.Run("IgnoresSelf", func(t *testing.T) {
		ports := utils.GetFreePorts(t, 1)
		hostA := makeTestHost(t, ports[0], withLogging())
		switchA := startTestSwitch(t, hostA, log.NewNopLogger())
		switchA.EnsurePersistentPeer(hostA.ID())
		switchA.EnsurePersistentPeer("")
		require.False(t, switchA.isPersistentPeer(hostA.ID()))
		require.Zero(t, switchA.Peers().Size())
	})
}
