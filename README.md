# Fiumara

Eventually it'll turn into a beatiful torrent client, maybe even webclient?
Give it some time, let it grow.

## Where it stands

- Downloads torrents with one or many files from the peers an HTTP or UDP tracker returns, and from the peers that
  connect to it.
- Treats the files of a torrent as one stream of bytes cut into pieces, and only the storage knows which files a piece
  covers. It refuses the torrents with file names that lead outside their folder, keeps at most 40 files of each torrent
  open, and neither asks for the padding between them nor writes it (BEP 47).
- Reads torrents of version 1, of version 2 (BEP 52) and hybrids, which have both. A hybrid has two info hashes: both
  are announced, and each connection speaks the best version that the two sides know. When its two versions do not
  describe the same files, version 1 goes on alone.
- One event loop per torrent owns all the state with actors talking to it through events. The disk is one of them: a
  worker for each torrent does its reads and writes, so after the startup check the loop never waits for the disk.
- Runs many torrents in one session, which owns what a client has only one of: the port, the peer id, the upload slots
  and the list of the torrents. An error in one torrent leaves the others running, and a torrent can be added or
  removed at any time.
- Picks partial pieces first, then one of the ten rarest. It keeps as many requests on the way to each peer as the peer
  answers in about a second, so a fast one is never left waiting and a slow one holds few blocks.
- The very first piece is any the peer has instead: more peers can help with it, and we need something to trade.
- Endgame: once every block still missing has been requested, the peers with few requests left are asked for those
  blocks too, the ones asked from the fewest peers first. The first answer cancels the other requests, so one slow peer
  does not hold up the end of a download. In version 2 a wrong block cancels nothing, since we know at once that it is
  wrong.
- Hands expired requests to other peers and stops asking peers that snub us, disconnecting them after a while.
- Accepts a block only from a peer it asked for it, a late answer included: any other block is discarded before it
  touches a piece or lifts a snub.
- Speaks the extension protocol (BEP 10): tells the peers that know it our name, our port and how many requests we keep
  in line, and never has more requests waiting at a peer than the peer says it keeps. We really keep twice as many,
  because some clients send more than we tell them. It offers no extension yet. What a peer sends is checked before it
  is parsed, because a few KB of nested lists could end the whole process.
- Verifies every piece and knows which pieces it has (verified and written to disk): with its SHA-1 in version 1, with
  the hash tree of its file in version 2, and with both in a hybrid.
- Checks each block on its own in version 2. It asks a peer for the hashes of the blocks, and the tree tells whether
  they are right, so a wrong block is refused as soon as it arrives. Without them it checks the whole piece at the end.
  It gives the same hashes to the peers that ask.
- Finds the peers that send wrong data. The hash of a piece that fails does not say whose block was wrong, so the
  piece is then asked from one peer at a time: a peer that sent all of a failed piece is a liar, and so is one whose
  block differs from the piece once it passes. A liar is banned, even if it has left in the meantime.
- Resumes after a restart: at startup it hash-checks the pieces an earlier run left on disk, four at a time, and keeps
  those that match, so a complete download makes it a seeder from the start.
- Announces to the tracker from the event loop: `started`, then again at the interval the tracker gives, `completed` as
  soon as the download ends and `stopped` at shutdown (waiting at most 5 seconds for it). Each announce reports what it
  uploaded and verified during this run, and what is left. When a tracker fails or refuses it, the next one in the
  torrent's list is asked, and once all of them have failed they are asked again after 5 minutes. Every announce starts
  from the first tracker, and `stopped` goes to all those that know us.
- Remembers why each peer it called has left, and calls it again accordingly: after a minute when the connection
  dropped or went silent, after ten when it snubbed us or no block went either way, after one and then two minutes
  when it could not be reached (giving up after three failures in a row, until the tracker lists it again), and never
  when it was ourselves or had a peer id we were already connected to. A peer that broke the protocol is called again
  after ten minutes too: it may be a bug, or a habit we do not know. Only wrong data gets a peer banned: we never call
  it again, and refuse the calls from its address, since a caller comes from a new port each time.
- Puts a limit on every wait: 15 seconds for a peer to answer our call and 5 for its handshake, 2 minutes for a peer
  to send anything at all (we send a keep-alive after one minute without writing), and 10 minutes for a block to go
  either way. The last one ends the connections of no use to either side, such as a peer that chokes us for good.
  A peer we want nothing from is not idle while it waits for an upload slot: its 10 minutes start when it gets one.
- Keeps in memory only the pieces in progress. Once a piece is on disk its blocks are forgotten, together with the peers
  that sent them, and its buffer goes to the next piece. The blocks on their way to or from a peer come from a pool.
  When 16 MiB of pieces wait to be written, no other piece is started until the disk catches up.
- Listens for the peers of every torrent on `ListenPort` (0 lets the system choose) and announces the port it actually
  got. It answers a caller's handshake as soon as the info hash says which torrent it wants, or hangs up when that
  torrent is not running. Each torrent keeps separate limits for the connections it opens and the ones it accepts.
- Uploads too: sends its bitfield, and serves the requests of the peers it unchokes by reading the blocks back from
  disk. All the torrents share 8 upload slots. They go to the interested peers that give us the most, on any torrent,
  plus an optimistic one (never giving a regular slot to a peer that snubs us, and making a peer we never unchoked three
  times as likely to get the optimistic one).
- Nobody gives us anything on a torrent we seed, so one slot is kept for those torrents. The interested peers take turns
  of 30 seconds in it, and in the slots that are left over, in the order they started waiting. The optimistic slot is
  for the downloads, as long as there are any.
- When a peer becomes interested, a free slot goes out at once, without waiting for the next rechoke: to the peer that
  has waited longest, on any torrent.
- Keeps seeding once the download is complete, until the host stops it (Ctrl+C in the CLI) or an error does, such as
  a file that can no longer be read: either way peers, ticker and file are closed in order, and `Completion` ends
  with the reason.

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
