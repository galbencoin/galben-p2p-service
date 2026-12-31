# galben-p2p-service

Coordinates Galben networking with the blockchain ledger and transaction pool.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/p2p/service`).

## Features

- P2P service lifecycle and synchronization progress
- Block retrieval and request handling
- Block and transaction broadcasting
- Mempool synchronization with other peers
- Mining readiness and diagnostic snapshots

## Lifecycle

`OpenWithDiscovery` validates the configuration, locks the network data directory (`node.lock`), opens the ledger and then starts the P2P host, discovery, gossip and listeners. Only one process can use a data directory at a time. The diagnostic logger, the explicit testnet seeds and the testnet mDNS discovery are optional.

`OpenWithProgress` also accepts a function that receives the progress of the opening, which the ledger and the storage report. This service adds the last stage, `starting_network`. The context interrupts any of them.

`Close` stops network work first, saves the peer book and then closes the ledger and the directory lock. Repeated calls return the same result. Cancelling the parent context stops the work of the service, but the owner must still call `Close`.

By default the service listens with QUIC v1 and TCP on IPv4 and, when available, IPv6. A peer must complete the status exchange with the same chain ID and genesis within 10 seconds. Until then its other requests are rejected.

## States

| State | Meaning |
| --- | --- |
| `Offline` | No accepted peer |
| `Discovering` | Initial state, looking for peers |
| `SyncingHeaders` | A peer announced a chain that has not been compared yet |
| `SyncingBlocks` | Downloading blocks or waiting for a better branch or an activation |
| `PartialCoverage` | The active chain is usable, but an announced alternative could not be checked |
| `Synced` | No pending work with the accepted peers |
| `Stopping` | The service is closing |

The `Progress` field of `Snapshot` describes the current target. Heights and work announced by peers are claims. Only blocks validated by the local ledger affect chain selection.

The `Estimate` field summarizes the synchronization for a person. Its values are nil while unknown:

| Field | Meaning |
| --- | --- |
| `Percent` | Local height compared with the announced one. It is 100 only while `Synchronized` is true, and nil if there is no download to measure. |
| `BlocksPerSecond` | Average of the last 60 seconds. It needs samples of at least 5 seconds. |
| `RemainingSeconds` | Nil if the speed is zero or unknown |

The announced height is not verified.

`Synchronized` reports whether the node has the current chain, as far as its peers know. The state cannot tell it alone: with short block intervals it alternates between `Synced` and `SyncingBlocks`, because a new block can arrive before its activation time. It is true with an accepted peer connected, if one of these conditions holds:

- The state is `Synced`.
- The state is `SyncingHeaders` or `SyncingBlocks`, and no peer announces a height more than 2 blocks above the local one.
- Only unproven tips remain, and they no longer pause mining. [Mining readiness](#mining-readiness) describes when.

`Snapshot` returns the diagnostics used by the public node API, and `MaintenanceError` joins the current background errors.

## Header synchronization

- Received headers that already belong to the active chain are skipped. Their blocks are neither read nor validated again.
- Every other header of a page needs a valid preliminary proof of work before the service requests any body. A page that fails adds 30 penalty points to its sender.
- A block that breaks the consensus rules adds 50 points to the peer that supplied its header. If the body or the producer signature does not match the header, the points go to the peer that supplied the body instead.
- A block that is not yet eligible, missing history, a storage failure or a cancellation adds none.
- When the ledger cannot read a record, a header request receives a temporary refusal instead of a "not found" error.

Testnet nodes with different consensus rules can connect, but they add these points when they exchange a block that one of them rejects. They end up disconnected.

## Outbound request limits

- The initial status exchange, periodic refreshes and tip changes share a budget per peer. The service keeps a token for reconnects and combines pending changes into a single update with the latest tip. Brief disconnects preserve the budget. Excess status requests receive a temporary refusal without fault points.
- Header requests allow a burst of 29 pages per peer and refill at one page every two seconds.
- Full block downloads share two slots per peer across synchronization, history and retries. The global download limit still applies. When a source is busy, the service tries another eligible source in the current round. Sources that fail the full block progress check are tried after other available sources for ten minutes.
- Compact blocks and block transaction pages each have eight independent slots per peer across concurrent reconstructions. Transaction pages also share a global limit of one slot per configured MiB/s of download capacity, capped at eight. Unlimited downloads use eight slots. The five-second request deadline starts after admission.

## Propagation

- `BroadcastTransaction` admits a transaction to the local pool and publishes it. `ErrRelayDeferred` means that the transaction was admitted but not published. Call the function again to retry. `MaintenanceError` keeps the last failure of a local submission, but not the failures to relay a transaction received from a peer.
- `BroadcastBlock` announces a block that the ledger has already validated.
- Compact announcements are reconstructed from the mempool and from other peers. Each page of missing transactions tries up to three sources, always including the first one. If more than half of the transactions are missing or reconstruction fails, the service downloads the complete block.
- An announcement that differs from the encoding of the downloaded block is not relayed. The service announces the correct encoding instead and does not penalize the source, which may be another honest relay.
- Gossip adds 30 penalty points to the peer that sent it if it cannot be decoded, carries a transaction type that is not relayed, or has a block header with an invalid proof of work or producer signature. An announcement that extends an unknown branch follows the rules of header synchronization for its missing ancestors. Failures that depend on the local state add none.
- An announced block that breaks the consensus rules adds 50 points to the peer that sent it, or to the peer that supplied a body that does not match the header. Its hash is remembered, so another encoding of the same block is not validated again.
- A block whose timestamp is too far ahead of the local clock is kept but not relayed. The service announces it once, when the clock accepts it and the block is valid.
- The mempool is synchronized with up to three peers every 15 minutes by default.

## Mining readiness

`MiningReady` requires the `Synced` state with an accepted peer, no maintenance error and no pending block that can replace the active tip. A pending block with less work than the tip, or with the same work and height, does not stop mining. An unverified block that only waits for missing history does not stop mining, and neither does a damaged historical body that waits for a valid copy or a transaction that was admitted but not published. The offline exception applies only to a local-only testnet at height zero with no connections.

An announced tip without local evidence can pause mining for up to two minutes per hour. The limit covers the whole node, so another tip or a new peer identity does not extend it, and a claim that persists does not start another period. After that, mining continues without the `Synced` state while these conditions hold:

- Another accepted peer announces the active tip or a validated chain that is not better.
- There is no better validated branch and no local storage failure.
- The announced tip did not extend the active chain in the last two minutes.

Valid blocks of a side branch are not evidence until the branch has more work than the active chain, because blocks at low heights cost very little. `Snapshot` and `MaintenanceError` still report the tip.

## Flow

The service runs one main loop that wakes once per second and after each relevant event:

```text
connection -> status exchange -> accepted peer -> wake

wake -> synchronize
  for each distinct announced tip:
    known and better      -> activate it
    unknown               -> follow: headers -> preliminary work -> bodies -> Branch.AdoptFrame
    not better or failed  -> remember the result and schedule a retry
  then: new state and, if due, mempool synchronization

gossip -> validate
  transaction    -> Ledger.Add -> relay decision
  compact block  -> precheck -> missing parents -> reconstruct -> Ledger.Submit -> relay decision
```

| Interval | Work |
| --- | --- |
| 1 s | `Ledger.Process` when it is not already running, due retries and tip changes |
| 5 s | Outbound dialing |
| 30 s | Ping of each peer |
| 60 s | Status refresh, cleanup of limits and peer book save |

### Files

| File | Responsibility |
| --- | --- |
| `service.go` | Opening, closing, peers and main loop |
| `sync.go` | Comparison of announced tips and download of branches |
| `blocks.go` | Sources, full downloads, compact reconstruction and block gossip |
| `mempool.go` | Transaction admission, relay and mempool synchronization |
| `serve.go` | Answers to the requests of other peers |
| `outbound.go` | Limits of our own requests |
| `mining.go` | Mining readiness |
| `diagnostics.go`, `logging.go` | Snapshot, state changes, synchronization progress and the summary of each minute |

## Ports and adapters

The service connects the network adapters with the ledger:

| Port | Direction | Connected to |
| --- | --- | --- |
| `Ledger.SetHistoryFetcher` | Implemented | `fetch` downloads a missing body, and `clearHistory` forgets its rotation |
| `gossip.Validate`, `allowed`, `report` | Implemented | `validate`, `allowed` and `reportSubscription` |
| libp2p stream handlers | Implemented | `handle`, one for each entry of `p2p.Exchanges` |
| `transport.Transport` | Outbound | Requests, memory budget and penalties |
| `discovery.Book` | Outbound | Identity, known peers and dialing |
| `ledger.Ledger` | Outbound | Validation, storage and pool. The service opens and closes it. |
| `*slog.Logger` | Outbound, optional | `[p2p-service]` messages, and those of every module that the service opens |

`galben-node` is the only consumer. It uses `BroadcastTransaction`, `BroadcastBlock`, `MiningReady`, `Snapshot` and the exported `Ledger` field.

### Network ports

| Port | Protocol | Use |
| --- | --- | --- |
| `GALBEN_P2P_PORT`, 28444 by default | UDP | QUIC v1 |
| `GALBEN_P2P_PORT`, 28444 by default | TCP | Noise and Yamux |
| 5353 | UDP multicast | mDNS, optional and testnet only |

Open the first two in the firewall to accept inbound peers. The node also works with outbound connections only.

## Example

```go
package service_test

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"galben.org/node/internal/config"
	"galben.org/node/internal/p2p/service"
	"galben.org/node/internal/protocol"
)

// run keeps a node connected until ctx ends and logs its state.
func run(ctx context.Context, c config.Config, net protocol.NetworkConfig, genesis []byte) (err error) {
	s, err := service.OpenWithDiscovery(ctx, c, net, genesis, nil, slog.Default(), nil, false)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			d := s.Snapshot()
			slog.Info("node", "state", d.State, "height", d.Chain.Height, "peers", len(d.Peers))
		}
	}
}
```

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The Galben module versions pinned in `go.mod`, from the module cache or a configured proxy. To work on several modules together, add their sibling checkouts to a local Go workspace.
- The libp2p, multiaddr, Pebble and `golang.org/x/time` modules pinned in `go.mod`.

## Build

This is a library, so `go build` only checks that it compiles. Build it once for each profile:

```sh
go build ./...
go build -tags=testnet ./...
```

## Testing

Run both build profiles from this repository directory:

```sh
go test ./...
go test -tags=testnet ./...
```

The testnet profile adds the tests for local-only listeners, explicit bootstrap, mDNS and experimental rules. Tests that need IPv6 or multicast interfaces are skipped when the system does not provide them.

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
