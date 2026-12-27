# Fiumara

Eventually it'll turn into a beatiful torrent client, maybe even webclient?
Give it some time, let it grow.

## Roadmap

### Now: becoming a seeder

- [x] **Piece state.** Answer "do I have piece i?" and "do I have everything?".
- [x] **Shutdown and an explicit lifecycle.** One way to stop ticker, peers, storage and loop, used when the host
  asks (`StopAsync`/`DisposeAsync`) and when the engine fails. `Completion` means "the engine stopped", and `State`
  says how.
- [x] **Upload on the connections we already have.** Our bitfield, a choker written as a pure function, and
  requests served from disk, with `Cancel` honoured and the queue of a peer we choke dropped.
- [x] **Incoming connections.** A listener outside the event loop reads the caller's handshake up to the info hash
  and hands the socket to the torrent it names; inbound and outbound peers count against their own limits.
- [x] **Resume after a restart.** Hash-check the pieces already on disk at startup.

### Then: a well-behaved peer

- [x] **Interest.** Be interested in a peer when it has a piece we lack, not when the picker has a free block for it.
- [x] **Choking once we have everything.** The interested peers take turns, and newcomers are favoured for the
  optimistic slot.
- [x] **Choking, the finer points.** Unchoke at once a peer that becomes interested while a slot is free.
- [x] **Missing timeouts.** TCP connect, sending keep-alives, dropping silent peers, peers that choke us forever.
- [x] **Tracker.** Re-announce at the interval the tracker gives, report real `uploaded`/`downloaded`/`left`,
  send the `started`/`completed`/`stopped` events.
- [x] **Several trackers.** Ask the next one in the list when one fails (BEP 12). We used to ask only the first, so a
  torrent with a UDP tracker in front found no peers.
- [ ] **Tracker tiers.** BEP 12 puts the trackers in groups, shuffles each one and keeps in front the tracker that
  answered. We read them as one list.
- [x] **A peer list.** Remember the peers we dropped and why: every tracker answer lists them again, and we used to
  call back ourselves and the peers that misbehaved.
- [x] **Peers that send wrong data.** One of them kept a download from ending: nobody was dropped when a piece failed,
  and the piece went back to the same peers.
- [ ] **Options.** Reject a `TickPeriod` above what `PeriodicTimer` accepts.

### Later: a session above the torrents

- [x] **A session** owning the listener, the peer id and the list of the torrents. Every torrent keeps a loop of its
  own, so an error or a slow write in one does not hold up the others, and the session needs only a lock around its
  list.
- [ ] **Many torrents from the CLI**, which still takes one torrent file and always writes to `download.txt`, or to the
  folder `download` when there is more than one file.
- [ ] **Logs that name the torrent.** With two of them running, most lines do not say which one they are about.
- [ ] **Shared limits and bans.** Each torrent counts its own connections, and a peer that one of them banned is still
  welcome in the others.
- [x] **A global choker** sharing the upload slots among the torrents, and disk I/O as an actor of its own.
- [ ] **Progress for UIs**: an immutable snapshot with verified bytes and transfer rates.
- [x] **Multi-file torrents.** The peers, the picker and the hashes did not change: to them, the files are one stream of
  bytes.
- [x] **Asking nobody for the padding.** We know it is all zeros. With many small files it was most of the traffic.
- [ ] **Disk cache** to avoid reading the same piece from disk for multiple peers.
- [x] **Optimization** to reduce allocations: a download now allocates about a hundredth of what it used to.
- [ ] **Web UI.**

### Maybe: protocol extensions

- [x] Version 2 (BEP 52): SHA-256, a hash tree for each file, and hybrid torrents.
- [x] Endgame mode.
- [ ] Fast extension (BEP 6).
- [x] Extension protocol (BEP 10), which the next two need.
- [ ] Magnet links and metadata exchange (BEP 9). In version 2 the hashes of the pieces must be asked too: a magnet link
  does not lead to them.
- [ ] Peer exchange (BEP 11).
- [ ] DHT (BEP 5).
- [x] UDP trackers (BEP 15), over IPv4.
- [ ] NAT traversal (UPnP, NAT-PMP), so that peers outside the local network can reach the listener.
