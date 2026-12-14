# nitrite.tin

Go ticket robot of the SnatcherSeal platform (technical code `nitrite`). One binary, `nitrite-tin`,
runs as the different workers (poller, reserver, buyer, loginer, ...) that drive the KTMB ticket flow
and report to [nitrite.zinc](https://github.com/AtomiCloud/nitrite.zinc).

## Start here

- Contributor docs: [`docs/contributor/00-overview.mdx`](docs/contributor/00-overview.mdx)
- Commit rules: [`docs/developer/CommitConventions.md`](docs/developer/CommitConventions.md) (generated from `atomi_release.yaml`)
- Agent guidance: [`CLAUDE.md`](CLAUDE.md)

## Safety

Never run the buyer, reserver or loginer locally against the live KTMB account. The local chart
landscapes keep them disabled.

## Build and test

```bash
go build ./...
pls test        # unit then integration tiers, coverage under reports/<tier>/
```
