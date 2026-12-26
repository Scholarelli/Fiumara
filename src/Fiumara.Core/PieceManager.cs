using System.Diagnostics;
using System.Security.Cryptography;

namespace Fiumara.Core;

public enum State {Missing, Completed}

public class Block
{
    public uint Offset { get; set; }
    public uint Size { get; set; }
    public State State { get; set; } = State.Missing;
    // Who sent the data we hold: if the piece fails its hash check, one of the senders lied
    public PeerConnection? Sender { get; set; }

}

public enum PieceState
{
    Missing,
    Have
}

public readonly record struct BlockRequest(int PieceIndex, int Offset, int Length);

public enum BlockOutcome
{
    Rejected,       // invalid piece index, offset or length: the peer is misbehaving
    Unrequested,    // we did not ask this peer for the block, or no longer wait for it: discarded
    Stored,         // saved, but the piece is not complete yet
    BlockCorrupted, // the block does not match its own hash, so its sender lied: it is still missing
    PieceVerified,  // the piece is complete and its hash matches
    PieceCorrupted  // the piece is complete but its hash is wrong: its blocks are missing again
}

public class Piece
{
    internal const int BlockSize = 16 * 1024;

    private static readonly byte[] Zeros = new byte[BlockSize];

    public int Index { get; }
    // Without the padding at the end: we know it is all zeros, so nobody has to send it to us
    public long Size { get; }
    public long Padding { get; }

    // Its own hash in version 1, its place in the tree of its file in version 2, and both in a hybrid
    private readonly byte[]? _sha1;
    internal HashTree? Tree { get; }
    internal bool StartsTree => Tree is not null && _indexInFile == 0;
    private readonly int _indexInFile;

    // Only while the piece is in progress: from its first request until it is on disk
    public Block[] Blocks { get; private set; } = [];
    public byte[]? Buffer {get; private set;}
    public bool InProgress => Buffer is not null;
    internal BlockHashes? BlockHashes { get; private set; }
    public ReadOnlyMemory<byte> Data => Buffer.AsMemory(0, (int)Size);

    internal Piece(int index, long size, long padding, byte[]? sha1, HashTree? tree, int indexInFile)
    {
        Index = index;
        Size = size;
        Padding = padding;
        (_sha1, Tree, _indexInFile) = (sha1, tree, indexInFile);
    }

    // The buffer can be longer than the piece
    public void Start(byte[] buffer)
    {
        Buffer = buffer;
        BlockHashes = Tree is null ? null : new BlockHashes(Tree, _indexInFile, Size);
        int blockCount = (int)Math.Ceiling((double) Size / BlockSize);

        Blocks = new Block[blockCount];
        for(int i = 0 ; i < blockCount; i++)
        {
            uint offset = (uint)(i * BlockSize);
            uint size = (uint)Math.Min(BlockSize, Size - offset);
            Blocks[i] = new Block { Offset = offset, Size = size };
        }
    }

    // Gives back the buffer, for another piece to use
    public byte[] Finish()
    {
        var buffer = Buffer!;
        (Blocks, Buffer, BlockHashes) = ([], null, null);
        return buffer;
    }

    // Works from the size alone: there are no blocks unless the piece is in progress
    public bool HasBlockAt(int offset, int length) =>
        offset >= 0 && offset < Size && offset % BlockSize == 0 && length == Math.Min(BlockSize, Size - offset);

    public Block BlockAt(int offset) => Blocks[offset / BlockSize];

    // Every block has arrived. Once the piece is on disk, ask PieceManager.Has instead.
    public bool IsComplete() => InProgress && Blocks.All(b => b.State == State.Completed);

    public void SaveBlock(Block block, ReadOnlySpan<byte> data, PeerConnection sender)
    {
        data.CopyTo(Buffer.AsSpan((int)block.Offset));
        block.State = State.Completed;
        block.Sender = sender;
    }

    public bool VerifyHash() => InProgress && Matches(Data.Span);

    // Uses only what never changes, so any thread can ask
    public bool Matches(ReadOnlySpan<byte> data)
    {
        if (Tree is null)
            return MatchesSha1(data);

        var matches = Tree.Matches(_indexInFile, data);
        // No data can ever match them both, and the peers are not to blame
        if (_sha1 is not null && MatchesSha1(data) != matches)
            throw new InvalidDataException("The two versions in this torrent do not describe the same data.");
        return matches;
    }

    private bool MatchesSha1(ReadOnlySpan<byte> data)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA1);
        hash.AppendData(data);
        for (var left = Padding; left > 0; left -= Zeros.Length)
            hash.AppendData(Zeros, 0, (int)Math.Min(left, Zeros.Length));
        return hash.GetHashAndReset().AsSpan().SequenceEqual(_sha1);
    }

    public void Reset()
    {
        foreach (var block in Blocks)
        {
            block.State = State.Missing;
        }
    }
}

public class PieceManager
{
    private readonly Piece[] _pieces;
    private readonly int _bufferSize;
    private readonly RequestsRegister _requests;
    private readonly int[] _availability;
    private readonly PieceState[] _states;
    private int _haveCount;
    private readonly Dictionary<Piece, SuspectPiece> _suspects = [];
    private readonly HashSet<PeerConnection> _liars = [];
    private readonly List<(PeerConnection Peer, BlockRequest Request)> _cancels = [];
    private readonly ILookup<string, (HashTree Tree, int FirstPiece)> _trees;

    // A few pieces, however big the torrent is
    private readonly List<Piece> _inProgress = [];
    private readonly Stack<byte[]> _spareBuffers = [];

    // Verified, but still on their way to the disk
    private readonly long _maxBytesBeingWritten;
    private long _bytesBeingWritten;

    // Created once: written where it is used, this lambda would be a new object on every call
    private readonly Func<Block, bool> _isFree;

    public PieceManager(TorrentInfo torrent, RequestsRegister? requests = null,
        long maxBytesBeingWritten = long.MaxValue)
    {
        _maxBytesBeingWritten = maxBytesBeingWritten;
        _requests = requests ?? new RequestsRegister();
        _isFree = b => b.State == State.Missing && !_requests.IsPending(b);

        _pieces = CreatePieces(torrent);
        _trees = _pieces.Where(p => p.StartsTree)
            .ToLookup(p => Convert.ToHexString(p.Tree!.Root), p => (p.Tree!, p.Index));
        _bufferSize = (int)Math.Min(torrent.PieceLength, torrent.TotalSize);
        _availability = new int[_pieces.Length];
        _states = new PieceState[_pieces.Length];
    }

    private static Piece[] CreatePieces(TorrentInfo torrent)
    {
        var length = torrent.PieceLength;
        // Where the real data of each piece ends, since what follows is padding, and its place in its file
        var places = new (long Size, HashTree? Tree, int InFile)[torrent.PieceCount];
        long start = 0;
        foreach (var file in torrent.Files)
        {
            var end = start + file.Length;
            var first = (int)(start / length);
            if (file is { IsPadding: false, Length: > 0 })
                for (var i = first; i * length < end; i++)
                    places[i] = (Math.Min(length, end - i * length), file.Hashes, i - first);
            start = end;
        }

        var hashes = torrent.Pieces.ToArray();
        return
        [
            .. places.Select((place, i) =>
            {
                var full = Math.Min(length, torrent.TotalSize - i * length);
                // A piece of padding only is downloaded like the others
                var size = place.Size > 0 ? place.Size : full;
                return new Piece(i, size, full - size, hashes.Length > 0 ? hashes[(i * 20)..((i + 1) * 20)] : null,
                    place.Tree, place.InFile);
            })
        ];
    }

    public void AddAvailability(bool[] peerHas)
    {
        for (int i = 0; i < _availability.Length; i++)
            if (peerHas[i]) _availability[i]++;
    }

    public void AddAvailability(int pieceIndex) => _availability[pieceIndex]++;

    public void RemoveAvailability(bool[] peerHas)
    {
        for (int i = 0; i < _availability.Length; i++)
            if (peerHas[i]) _availability[i]--;
    }

    public int AvailabilityOf(int pieceIndex) => _availability[pieceIndex];

    public int PieceCount => _pieces.Length;

    public Piece GetPiece(int index)
    {
        return _pieces[index];
    }

    public bool[] GetBitfield() =>
        Array.ConvertAll(_states, state => state == PieceState.Have);

    public bool Has(int pieceIndex) => _states[pieceIndex] == PieceState.Have;

    public bool HasAllPieces => _haveCount == _pieces.Length;

    // Starting other pieces would only fill the memory
    public bool DiskIsBehind => _bytesBeingWritten >= _maxBytesBeingWritten;

    // The bytes of the pieces we do not have yet: what the tracker calls left
    public long BytesLeft => _pieces.Where(p => !Has(p.Index)).Sum(p => p.Size);

    public bool IsMissingAnyOf(bool[] pieces)
    {
        for (var i = 0; i < _states.Length; i++)
            if (pieces[i] && _states[i] != PieceState.Have)
                return true;
        return false;
    }

    public void OnPieceWritten(int pieceIndex)
    {
        if (Has(pieceIndex))
            throw new InvalidOperationException($"Piece {pieceIndex} was written twice.");
        if (!_pieces[pieceIndex].IsComplete())
            throw new InvalidOperationException($"Piece {pieceIndex} was written before all of its blocks arrived.");

        _states[pieceIndex] = PieceState.Have;
        _haveCount++;
        _bytesBeingWritten -= _pieces[pieceIndex].Size;
        Finish(_pieces[pieceIndex]);
    }

    private void Start(Piece piece)
    {
        piece.Start(_spareBuffers.TryPop(out var spare) ? spare : new byte[_bufferSize]);
        _inProgress.Add(piece);
    }

    private void Finish(Piece piece)
    {
        _inProgress.Remove(piece);
        _spareBuffers.Push(piece.Finish());
        if (HasAllPieces) _spareBuffers.Clear();
    }

    // A piece an earlier run left on disk, and whose bytes match. Only at startup, before any block is requested.
    public void Restore(int pieceIndex)
    {
        if (Has(pieceIndex))
            throw new InvalidOperationException($"Piece {pieceIndex} was restored twice.");

        _states[pieceIndex] = PieceState.Have;
        _haveCount++;
    }

    [Conditional("DEBUG")]
    internal void AssertPieceStates()
    {
        Debug.Assert(_haveCount == _states.Count(s => s == PieceState.Have),
            "The count of the pieces we have does not match their states.");
        Debug.Assert(_bytesBeingWritten == _inProgress.Where(p => p.IsComplete()).Sum(p => p.Size),
            "The count of the bytes being written does not match the complete pieces.");
        for (var i = 0; i < _pieces.Length; i++)
        {
            Debug.Assert(!Has(i) || !_pieces[i].InProgress, $"Piece {i} is written but still holds its buffer.");
            Debug.Assert(_pieces[i].InProgress == _inProgress.Contains(_pieces[i]),
                $"Piece {i} is in progress but not in the list, or in the list but not in progress.");
        }
    }

    // A suspect piece comes from one peer at a time
    private bool CanAsk(Piece piece, PeerConnection? peer) =>
        !_suspects.TryGetValue(piece, out var suspect) || suspect.Source is null || suspect.Source == peer;

    public Piece? GetNextPieceToDownload(bool[] peerHas, PeerConnection? peer = null)
    {

        // Gotta finish what we started man. From the newest: the older ones have usually been asked for in full.
        for (var i = _inProgress.Count - 1; i >= 0; i--)
        {
            var piece = _inProgress[i];
            if (peerHas[piece.Index] && CanAsk(piece, peer) && NextFreeBlock(piece) is not null)
                return piece;
        }

        if (DiskIsBehind)
            return null;

        // The first piece gives us something to trade, and few peers could help us with the rarest
        return _haveCount == 0 ? PickAny(peerHas) : PickRarest(peerHas);
    }

    // On its own because of the lambda: next to the rest, it would be a new object for every block
    private Piece? PickAny(bool[] peerHas) =>
        _pieces.Where(p => !p.InProgress && peerHas[p.Index]).Shuffle().FirstOrDefault();

    // Among how many of the rarest pieces we choose, so that not every client goes for the same one
    private const int RarestCandidates = 10;

    // One pass that keeps the ten rarest so far, in order: sorting every piece to use ten of them would be a waste
    private Piece? PickRarest(bool[] peerHas)
    {
        Span<int> rarest = stackalloc int[RarestCandidates];
        var count = 0;
        foreach (var piece in _pieces)
        {
            if (Has(piece.Index) || piece.InProgress || !peerHas[piece.Index]) continue;

            // Its place is before the first one that more peers have
            var place = count;
            while (place > 0 && _availability[piece.Index] < _availability[rarest[place - 1]])
                place--;
            if (place == RarestCandidates) continue;

            // Those after it move back by one, and an eleventh falls out
            if (count < RarestCandidates) count++;
            rarest[place..(count - 1)].CopyTo(rarest[(place + 1)..]);
            rarest[place] = piece.Index;
        }

        return count == 0 ? null : _pieces[rarest[Random.Shared.Next(count)]];
    }

    public int CountPendingRequests(PeerConnection peerConnection) =>
        _requests.CountPeerPending(peerConnection);

    // Choosing the block and registering the request is a single atomic unit
    public BlockRequest? ReserveNextBlock(PeerConnection peerConnection, bool[] peerHas)
    {
        var piece = GetNextPieceToDownload(peerHas, peerConnection);
        if (piece == null) return InEndgame ? ReserveDuplicate(peerConnection, peerHas) : null;
        if (!piece.InProgress) Start(piece);

        var block = NextFreeBlock(piece);
        if (block == null) return null;

        if (!_requests.TryAdd(block, peerConnection))
            throw new InvalidOperationException(
                $"Block at offset {block.Offset} of piece {piece.Index} was chosen while already requested.");

        return Reserved(piece, block, peerConnection);
    }

    // Every block we lack is already requested: asking other peers too avoids waiting on the slowest one
    public bool InEndgame =>
        _inProgress.Count > 0 && _haveCount + _inProgress.Count == _pieces.Length
                              && _inProgress.TrueForAll(p => NextFreeBlock(p) is null);

    private BlockRequest? ReserveDuplicate(PeerConnection peer, bool[] peerHas)
    {
        var leastAsked = _inProgress
            .Where(p => peerHas[p.Index] && CanAsk(p, peer))
            .SelectMany(p => p.Blocks, (piece, block) => new { Piece = piece, Block = block })
            .Where(c => c.Block.State == State.Missing && !_requests.IsPendingFrom(c.Block, peer))
            .MinBy(c => _requests.CountPending(c.Block));

        if (leastAsked is null) return null;

        _requests.TryAddDuplicate(leastAsked.Block, peer);
        return Reserved(leastAsked.Piece, leastAsked.Block, peer);
    }

    private BlockRequest Reserved(Piece piece, Block block, PeerConnection peer)
    {
        if (_suspects.TryGetValue(piece, out var suspect))
            suspect.Source = peer;

        return new BlockRequest(piece.Index, (int)block.Offset, (int)block.Size);
    }

    public BlockOutcome OnBlockReceived(PeerConnection sender, int pieceIndex, int offset, ReadOnlySpan<byte> data)
    {
        if (pieceIndex < 0 || pieceIndex >= _pieces.Length) return BlockOutcome.Rejected;

        var piece = _pieces[pieceIndex];
        if (!piece.HasBlockAt(offset, data.Length)) return BlockOutcome.Rejected;
        if (!piece.InProgress) return BlockOutcome.Unrequested;

        // Only a peer we asked closes the block's requests, even with a late answer: nothing else touches the piece
        var block = piece.BlockAt(offset);
        if (!_requests.WasAskedFrom(block, sender)) return BlockOutcome.Unrequested;

        // Requests exist only for missing blocks
        if (block.State == State.Completed)
            throw new InvalidOperationException(
                $"Block at offset {offset} of piece {pieceIndex} was requested while completed.");

        // The block is still missing: the other peers asked for it go on
        if (piece.BlockHashes?.Refute(offset, data) == true)
        {
            ReleasePeerRequests(sender);
            _liars.Add(sender);
            return BlockOutcome.BlockCorrupted;
        }

        _requests.TryRemove(block, sender, out var others);
        foreach (var other in others)
            _cancels.Add((other, new BlockRequest(pieceIndex, offset, data.Length)));

        piece.SaveBlock(block, data, sender);
        if (!piece.IsComplete()) return BlockOutcome.Stored;
        if (piece.VerifyHash())
        {
            if (_suspects.Remove(piece, out var cleared))
                _liars.UnionWith(cleared.LiarsAgainst(piece.Buffer!));
            _bytesBeingWritten += piece.Size;
            return BlockOutcome.PieceVerified;
        }

        Suspect(piece);
        piece.Reset();
        return BlockOutcome.PieceCorrupted;
    }

    // The trees of the files with this root
    internal IEnumerable<(HashTree Tree, int FirstPiece)> TreesOf(byte[] root) => _trees[Convert.ToHexString(root)];

    // What to ask the peer for, so that every block of the piece can be checked on its own. We ask one peer at a time.
    public IReadOnlyList<HashRequest> ReserveHashes(PeerConnection peer, int pieceIndex)
    {
        if (_pieces[pieceIndex].BlockHashes is not { Source: null } hashes)
            return [];

        hashes.Source = peer;
        return hashes.Missing;
    }

    // The piece they belong to, or null when we are not waiting for them. The tree tells whether they are right, so it
    // does not matter who sent them.
    public Piece? OnHashesReceived(PeerConnection sender, HashRequest request, byte[] hashes)
    {
        foreach (var piece in _inProgress)
        {
            if (piece.BlockHashes?.TryAdd(request, hashes) is not { } right)
                continue;
            if (right)
                RecheckBlocks(piece);
            else
                _liars.Add(sender);
            return piece;
        }

        return null;
    }

    // The blocks that came before their hashes
    private void RecheckBlocks(Piece piece)
    {
        foreach (var block in piece.Blocks.Where(b => b.State == State.Completed))
        {
            var data = piece.Data.Span.Slice((int)block.Offset, (int)block.Size);
            if (!piece.BlockHashes!.Refute((int)block.Offset, data))
                continue;
            block.State = State.Missing;
            _liars.Add(block.Sender!);
        }
    }

    private void Suspect(Piece failed)
    {
        // Nobody else to blame
        if (failed.Blocks.Select(b => b.Sender!).Distinct().ToList() is [var only])
            _liars.Add(only);

        if (!_suspects.TryGetValue(failed, out var suspect))
            _suspects[failed] = suspect = new SuspectPiece();
        suspect.Remember(failed);
        suspect.Source = null;
    }

    // The peers caught sending wrong data since the last call
    public IReadOnlyList<PeerConnection> TakeLiars()
    {
        PeerConnection[] liars = [.. _liars];
        _liars.Clear();
        return liars;
    }

    // The requests that another peer has answered since the last call
    public IReadOnlyList<(PeerConnection Peer, BlockRequest Request)> TakeCancels()
    {
        if (_cancels.Count == 0) return [];
        var cancels = _cancels.ToArray();
        _cancels.Clear();
        return cancels;
    }

    public IReadOnlyList<(Block Block, PeerConnection Peer)> RemoveExpiredRequests()
    {
        var expired = _requests.ExpireOverdueRequests();
        foreach (var (_, peer) in expired)
            ReleaseSuspects(peer);
        return expired;
    }

    public void ReleasePeerRequests(PeerConnection peerConnection)
    {
        _requests.RemovePeerPending(peerConnection);
        ReleaseSuspects(peerConnection);
    }

    public void ReleaseHashes(PeerConnection peer)
    {
        foreach (var piece in _inProgress)
            if (piece.BlockHashes is { } hashes && hashes.Source == peer)
                hashes.Source = null;
    }

    // The peer left, choked us or let a request expire: another peer may go on with its suspect pieces, and give us the
    // hashes that it did not
    private void ReleaseSuspects(PeerConnection peer)
    {
        ReleaseHashes(peer);
        foreach (var suspect in _suspects.Values.Where(s => s.Source == peer))
            suspect.Source = null;
    }

    private Block? NextFreeBlock(Piece piece) => piece.Blocks.FirstOrDefault(_isFree);
}
