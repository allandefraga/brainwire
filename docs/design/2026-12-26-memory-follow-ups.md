# Memory: what is left to decide

What the memory audit of December 2026 left open on purpose. Everything else is in
[memory defaults](../memory-defaults.md) and [query memory](../query-allocation-guards.md).

## Whole-graph hops push out what is hot (proposal, not built)

A query that starts from a scan and follows every relationship reads each neighbour once. Those
reads go through the block cache and the kept records, so they push out what the point reads of
other clients need. In the measured case, 1,013 of 1,169 reads of the hot set missed after one such
hop, and 122 in the round after.

```mermaid
flowchart LR
  A["MATCH (a)-->(b)<br/>anchor by id"] -->|fills| C[(cache)]
  B["MATCH (a)-->(b)<br/>anchor by a scan of over 4,096 keys"] -.->|"hits only, no insert"| C
```

**Proposal.** The rule that writes of 1,000 rows and long scans follow already: once the scan that
feeds a hop has passed 4,096 keys, its neighbour reads use what is cached and insert nothing.

- **For:** one flag from the scan to the reader; no new setting; answers cannot change.
- **Against:** a whole-graph hop that visits the same hubs again and again gains from the cache
  today. Hubs would have to be read again from the page cache of the kernel and unpacked.
- **Decide by:** the time of the hop with and without, on a store of 4 times the cache, and the
  p99 of point reads beside it.

## What a quiet machine must measure

Memory and counts were measured; times were not, because other work ran on the same machine. Scans of
100,000 nodes with 2 kB each, all at once, in a container of 512 MiB with 2 CPUs:

| Scans at once | Peak memory, a buffer for each | Peak memory, the bounded share | Reads for each scan, before and after |
| --- | --- | --- | --- |
| 8 | 224 MB | 201 MB | 163, 5,616 |
| 32 | 360 MB | 245 MB | 167, 9,571 |
| 64 | 484 MB | 254 MB | 346, 10,407 |
| 200 | killed | 402 MB | |

The reads became small because a scan without a buffer of its own reads block by block from the page
cache of the kernel, which reads ahead for it. That is what the first two rows below must time.

| Question | How | Decides |
| --- | --- | --- |
| Is 2 MiB the right readahead of a long scan? | One scan over a store of 4 times the memory, cold, with 256 KiB, 512 KiB and 2 MiB, on network disk and local disk | The constant, and whether a small server should start lower |
| What does a scan without a place in the readahead share lose? | 32 scans at once in 2 GiB, against an unbounded share | The share, an eighth of the cache |
| Does counting tokens cost anything? | 100,000 short statements a second, before and after | Nothing expected: a short text asks for nothing |
| Does the default budget of a bulk load slow small servers? | The same load in 1 GiB with the default and with 1 GiB explicit | The third of `memory.limit` |
