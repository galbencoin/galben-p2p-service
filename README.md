# galben-p2p-service

Coordinates Galben networking with the blockchain ledger and transaction pool.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/p2p/service`).

## Features

- P2P service lifecycle and synchronization progress
- Block retrieval and request handling
- Block and transaction broadcasting

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The related Galben modules in sibling directories, using the shared Go workspace.

## Testing

Run from this repository directory:

```sh
go test ./...
```

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
