TARGET
======

Generate exactly one Go source file:

    raft/raft.go

The generated file replaces the existing `raft/raft.go` in the current
`go.etcd.io/raft/v3` module. All other files in the module are fixed reusable
engineering infrastructure. Do not generate a self-contained Raft package. Do
not modify `rawnode.go`, `node.go`, `log.go`, `read_only.go`, `storage.go`,
`types.go`, `util.go`, `state_trace*.go`, `tracker`, `quorum`, `confchange`,
or `raftpb`.

The target is a `raft.go` that can stand in the existing etcd raft package,
using the package-local infrastructure described in RELY and implementing the
algorithm described by `spec/etcdraft.tla`.


RELY
====

The generated `raft.go` may rely on the following already-existing packages,
types, functions, and fields. Use them directly. Do not reimplement them inside
`raft.go`.

Allowed imports.

The generated file may import only these standard-library packages when used:

    "bytes"        // compare message context, especially campaignTransfer.
    "crypto/rand"  // randomized election timeout source.
    "errors"       // exported or sentinel errors.
    "fmt"          // log and panic formatting.
    "math"         // MaxUint64 constants.
    "math/big"     // crypto/rand integer bounds.
    "slices"       // stable sorted peer iteration.
    "strings"      // diagnostic strings.
    "sync"         // locked random helper.

The generated file may import this protobuf package when used:

    "google.golang.org/protobuf/proto"
        - `proto.Clone(m)` returns a deep protobuf clone.
        - `proto.Unmarshal(data, msg)` decodes proposed configuration changes.
        - Use it when copying entries before appending and when reading
          `EntryConfChange` / `EntryConfChangeV2`.

The generated file may import only these etcd raft packages:

    pb "go.etcd.io/raft/v3/raftpb"
    "go.etcd.io/raft/v3/confchange"
    "go.etcd.io/raft/v3/quorum"
    "go.etcd.io/raft/v3/tracker"

Never import `go.etcd.io/raft/v3/pb`.

Reusable protobuf API from `raftpb`.

Use `pb.Message` as the only wire and local-control message type:

    type pb.Message struct {
        Type       *pb.MessageType
        To         *uint64
        From       *uint64
        Term       *uint64
        LogTerm    *uint64
        Index      *uint64
        Commit     *uint64
        Reject     *bool
        RejectHint *uint64
        Entries    []*pb.Entry
        Snapshot   *pb.Snapshot
        Context    []byte
        Responses  []*pb.Message
    }

Read fields with getters such as `m.GetType()`, `m.GetTerm()`,
`m.GetFrom()`, `m.GetIndex()`, and `m.GetEntries()`. Set enum pointer fields
with `.Enum()`, for example `Type: pb.MsgApp.Enum()`. Set scalar pointer fields
with Go's generic `new(value)` helper. Do not introduce private helper
functions (such as `p64` or `pBool`) as alternatives; use `new(value)`
consistently throughout.

The message types available to `raft.go` include:

    pb.MsgHup, pb.MsgBeat, pb.MsgProp,
    pb.MsgApp, pb.MsgAppResp,
    pb.MsgVote, pb.MsgVoteResp,
    pb.MsgPreVote, pb.MsgPreVoteResp,
    pb.MsgSnap, pb.MsgHeartbeat, pb.MsgHeartbeatResp,
    pb.MsgUnreachable, pb.MsgSnapStatus,
    pb.MsgCheckQuorum, pb.MsgTransferLeader, pb.MsgTimeoutNow,
    pb.MsgReadIndex, pb.MsgReadIndexResp, pb.MsgForgetLeader,
    pb.MsgStorageAppendResp, pb.MsgStorageApplyResp

Use `pb.Entry` for log entries:

    type pb.Entry struct {
        Term  *uint64
        Index *uint64
        Type  *pb.EntryType
        Data  []byte
    }

Entry types are `pb.EntryNormal`, `pb.EntryConfChange`, and
`pb.EntryConfChangeV2`. `pb.EntryNormal` carries application data or the empty
entry created by a new leader. Configuration entries carry marshaled
`pb.ConfChange` or `pb.ConfChangeV2` data.

Use `pb.HardState` for persisted term, vote, and commit:

    Term   -> current term
    Vote   -> candidate voted for in the current term
    Commit -> committed log index

Use `pb.Snapshot` and `pb.ConfState` for snapshot restore and membership state.
`pb.EnsureSnapshot` and `pb.EnsureConfState` are available to normalize nil
snapshot/configuration pointers before reading metadata.

Use configuration-change protobufs:

    type pb.ConfChangeI interface {
        AsV2() *pb.ConfChangeV2
        AsV1() (*pb.ConfChange, bool)
    }

    type pb.ConfChangeV2 struct {
        Transition *pb.ConfChangeTransition
        Changes    []*pb.ConfChangeSingle
        Context    []byte
    }

`cc.AsV2().EnterJoint()`, `cc.AsV2().LeaveJoint()`, and `cc.AsV2().Changes`
are used to choose the correct `confchange.Changer` path.

Reusable package-local state and helpers.

The following names are already defined outside `raft.go`; use them and do not
redeclare them:

    type Logger interface
    getLogger() Logger
        Logger exposes `Debugf`, `Infof`, `Warningf`, `Errorf`, `Panicf`, and
        related methods. Use it for diagnostics and invariant failures.

    type Storage interface
        InitialState() (*pb.HardState, *pb.ConfState, error)
        Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error)
        Term(i uint64) (uint64, error)
        LastIndex() (uint64, error)
        FirstIndex() (uint64, error)
        Snapshot() (*pb.Snapshot, error)
        Storage is read through `raftLog` during normal operation. `raft.go`
        calls `InitialState` only during `newRaft`.

    var ErrCompacted error
    var ErrUnavailable error
    var ErrSnapshotTemporarilyUnavailable error
        These errors describe compacted entries, unavailable entries, and
        delayed snapshot generation. Snapshot sending must treat
        `ErrSnapshotTemporarilyUnavailable` as retryable.

    type SoftState struct { Lead uint64; RaftState StateType }
        Returned by `softState()` so `RawNode` can observe volatile leader and
        role state.

    type ReadState struct { Index uint64; RequestCtx []byte }
        Appended to `r.readStates` when a local ReadIndex request is confirmed.

    type readOnly struct
    newReadOnly(option ReadOnlyOption) *readOnly
        Creates the read-only request tracker. Its methods are:
        `addRequest(commitIndex, req)`, `recvAck(from, ctx)`,
        `maybeAdvance(voters)`, and `heartbeatCtx()`.

    type entryID struct { term uint64; index uint64 }
        Identifies a log entry by term and index.

    type logSlice struct
        Represents a contiguous AppendEntries slice. Use `logSliceFromMsgApp`
        in `raft.go` to convert a `MsgApp` into this type.

    type entryEncodingSize uint64
    type entryPayloadSize uint64
    entsSize(ents []*pb.Entry) entryEncodingSize
    payloadSize(e *pb.Entry) entryPayloadSize
    payloadsSize(ents []*pb.Entry) entryPayloadSize
    limitSize(ents []*pb.Entry, max entryEncodingSize) []*pb.Entry
        Use encoding size for message and Ready limits. Use payload size for
        uncommitted proposal backpressure.

    IsLocalMsg(msgt pb.MessageType) bool
    IsLocalMsgTarget(id uint64) bool
    IsResponseMsg(msgt pb.MessageType) bool
    voteRespMsgType(msgt pb.MessageType) pb.MessageType
    IsEmptyHardState(st *pb.HardState) bool
    IsEmptySnap(sp *pb.Snapshot) bool
    DescribeConfChange(cc pb.ConfChangeI) string
    assertConfStatesEquivalent(l Logger, cs1, cs2 *pb.ConfState)
        Use these helpers instead of duplicating message classification, state
        emptiness checks, vote-response mapping, or ConfState equivalence.

    confChangeToMsg(c pb.ConfChangeI) (*pb.Message, error)
        Wraps a configuration change (or nil for an empty ConfChangeV2 that
        triggers auto-leave of a joint configuration) into a MsgProp-style
        pb.Message for proposing through `r.Step`. Defined in `node.go`. Use
        it in `appliedTo` when `r.trk.Config.AutoLeave` is true and the
        applied index has reached `r.pendingConfIndex`.

    traceInitState(r *raft)
    traceCommit(r *raft)
    traceReplicate(r *raft, ents ...*pb.Entry)
    traceBecomeFollower(r *raft)
    traceBecomeCandidate(r *raft)
    traceBecomeLeader(r *raft)
    traceConfChangeEvent(cfg tracker.Config, r *raft)
    traceChangeConfEvent(cc pb.ConfChangeI, r *raft)
    traceSendMessage(r *raft, m *pb.Message)
    traceReceiveMessage(r *raft, m *pb.Message)
        Call trace hooks at the corresponding state-machine events. They are
        no-ops in normal builds but may emit traces in tracing builds.
        Call each with exactly the arguments and order shown above; do not
        pass extra parameters such as a Logger.

Reusable `raftLog`.

Use the existing `raftLog` type:

    newLogWithSize(storage Storage, logger Logger, maxApplyingEntsSize entryEncodingSize) *raftLog
        Creates a log backed by Storage. Use this in `newRaft`.

    l.lastIndex() uint64
    l.firstIndex() uint64
    l.term(i uint64) (uint64, error)
    l.lastEntryID() entryID
    l.matchTerm(id entryID) bool
    l.isUpToDate(id entryID) bool
        Use these for vote freshness, append matching, and progress setup.

    l.entries(lo uint64, maxSize entryEncodingSize) ([]*pb.Entry, error)
    l.slice(lo, hi, maxSize uint64) ([]*pb.Entry, error)
        Use to read log entries for replication and unapplied scans.

    l.maybeAppend(a logSlice, committed uint64) (lastnewi uint64, ok bool)
        Validates previous index/term, appends non-conflicting entries, and
        advances commit up to the leader's commit. Use in
        `handleAppendEntries`.

    l.append(ents ...*pb.Entry) uint64
        Appends local unstable entries and returns the last index. Use in
        `appendEntry`.

    l.maybeCommit(id entryID) bool
        Advances commit if `id` is present and in the current term. Use in
        `maybeCommit`.

    l.commitTo(index uint64)
    l.appliedTo(index uint64, size entryEncodingSize)
    l.acceptApplying(index uint64, size entryEncodingSize, allowUnstable bool)
        Use to maintain commit/apply pointers in Ready/Advance and storage
        response handling.

    l.stableTo(id entryID)
    l.stableSnapTo(index uint64)
        Mark unstable entries or snapshots as persisted after storage append
        completion.

    l.snapshot() (*pb.Snapshot, error)
    l.restore(snapshot *pb.Snapshot)
        Use for snapshot sending and accepted snapshot restore.

    l.findConflictByTerm(index, term uint64) (uint64, uint64)
        Use in append rejection handling to avoid linear probing.

    l.scan(lo, hi uint64, pageSize entryEncodingSize, v func([]*pb.Entry) error) error
        Iterates committed-but-unapplied entries in [lo, hi) in pageSize-bounded
        batches, calling v for each page. Used by `hasUnappliedConfChanges` to
        scan for configuration entries without unbounded memory allocation.

    l.hasNextOrInProgressSnapshot() bool
        Returns true when an unstable snapshot is pending or being written to
        storage. Used by `promotable` to prevent election while a snapshot is
        in-flight.

    l.zeroTermOnOutOfBounds(t uint64, err error) uint64
        Helper that returns t when err is nil and 0 otherwise. Collapses the
        two-return value from `l.term()` into a single uint64 safe for term
        comparisons in logging and `committedEntryInCurrentTerm`.

    l.maxApplyingEntsSize entryEncodingSize
        The committed-entries-outstanding size limit passed to `newLogWithSize`
        as `maxApplyingEntsSize`. Read by `hasUnappliedConfChanges` to bound
        the scan page size.

Reusable `tracker` and `quorum`.

Use `tracker.ProgressTracker` to maintain voters, learners, peer progress,
votes, and quorum commit:

    tracker.MakeProgressTracker(maxInflight int, maxBytes uint64) tracker.ProgressTracker
        Initializes tracker with inflight limits.

    r.trk.Config  (embedded — fields are promoted to r.trk directly)
        `tracker.ProgressTracker` embeds `tracker.Config`, so its fields are
        accessible directly on the tracker without going through `.Config`:
            r.trk.Voters       quorum.JointConfig   // active + outgoing voter sets
            r.trk.Learners     map[uint64]struct{}
            r.trk.LearnersNext map[uint64]struct{}
            r.trk.AutoLeave    bool
        The `r.trk.Config` form is also valid and used when passing config to
        `switchToConfig` or trace hooks.

    r.trk.Progress map[uint64]*tracker.Progress
        Progress per voter or learner. Each progress stores `Match`, `Next`,
        `State`, `PendingSnapshot`, `RecentActive`, `Inflights`, and
        `IsLearner`.

    r.trk.ResetVotes()
    r.trk.RecordVote(id uint64, granted bool)
    r.trk.TallyVotes() (granted int, rejected int, result quorum.VoteResult)
        Use these for all election and pre-election vote counting.

    r.trk.Committed() uint64
        Returns the quorum committed index from voter progress.

    r.trk.QuorumActive() bool
        Used by CheckQuorum to decide whether the leader must step down.

    r.trk.IsSingleton() bool
        Used for singleton ReadIndex fast path.

    r.trk.Visit(func(id uint64, pr *tracker.Progress))
        Iterates progress in stable order.

    r.trk.ConfState() *pb.ConfState
        Converts the active tracker configuration to protobuf ConfState.

Use `tracker.Progress` methods to drive replication:

    pr.IsPaused() bool
        Returns true when the leader should not send a normal append to this
        peer now, because it is probing, snapshotting, or flow-control paused.

    pr.BecomeProbe()
        Moves the peer to probe mode. Use after rejection, snapshot completion,
        or unreachable reports when the leader must rediscover the next index.

    pr.BecomeReplicate()
        Moves the peer to optimistic replication mode after a successful probe
        or successful append response.

    pr.BecomeSnapshot(snapshotIndex uint64)
        Moves the peer to snapshot mode. `snapshotIndex` is the index carried
        by the outgoing snapshot.

    pr.SentEntries(entries int, bytes uint64)
        Records that a MsgApp with `entries` entries and `bytes` payload has
        been sent. This updates `Next`, inflights, and pause state.

    pr.SentCommit(commit uint64)
        Records the highest commit index sent to the peer so empty append or
        heartbeat traffic is not sent unnecessarily.

    pr.MaybeUpdate(index uint64) bool
        Called on accepted MsgAppResp. Returns true when `Match` advanced and
        updates `Next`.

    pr.MaybeDecrTo(rejected, matchHint uint64) bool
        Called on rejected MsgAppResp. Lowers `Next` when the rejection is not
        stale, using the follower's hint.

    pr.CanBumpCommit(index uint64) bool
        Returns true when sending `index` may help this peer learn a newer
        commit index.

Use `quorum.VoteResult` values `quorum.VotePending`, `quorum.VoteLost`, and
`quorum.VoteWon`. Do not implement custom majority arithmetic in `raft.go`.

Reusable `confchange`.

Use `confchange.Changer` to derive membership changes:

    confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}

Its methods return `(tracker.Config, tracker.ProgressMap, error)`:

    changer.Simple(changes...)
        Applies a non-joint config change.

    changer.EnterJoint(autoLeave, changes...)
        Enters joint consensus.

    changer.LeaveJoint()
        Leaves joint consensus.

Use `confchange.Restore(changer, confState)` in `newRaft` and snapshot restore
to reconstruct tracker state from persisted ConfState.

Existing RawNode/Ready behavior.

`rawnode.go` owns Ready construction and Advance processing. `raft.go` must
cooperate by maintaining these fields:

    r.msgs
        Messages that may be emitted immediately.

    r.msgsAfterAppend
        Messages that must be emitted only after unstable local state is
        persisted.

    r.raftLog.unstable
        New local entries and snapshots made visible as Ready work.

    r.raftLog.committed / applying / applied
        Commit and apply positions used by Ready and Advance.

When async storage writes are enabled, `rawnode.go` will create and consume
`MsgStorageAppend`, `MsgStorageApply`, `MsgStorageAppendResp`, and
`MsgStorageApplyResp`. `raft.go` handles the response messages.


GUARANTEE
=========

The generated `raft.go` must define the constants, types, fields, functions,
and behavior below.

Required package-level definitions.

    const None uint64 = 0
        Sentinel node ID meaning "no node" or "no known leader".

    const LocalAppendThread uint64 = math.MaxUint64
        Pseudo target for local durable log/snapshot append work in async
        storage mode. It is not a raft peer.

    const LocalApplyThread uint64 = math.MaxUint64 - 1
        Pseudo target for local state-machine apply work in async storage mode.
        It is not a raft peer.

    const noLimit = math.MaxUint64
        Internal unlimited-size sentinel for message, inflight, and proposal
        limits. Declared as an untyped constant (no explicit `uint64` type
        annotation) so it is assignable to any integer type without explicit
        conversion. Write the initializer as exactly `math.MaxUint64` using
        the `math` package constant; do not use a numeric literal such as
        `1<<64 - 1`.

    var ErrProposalDropped = errors.New("raft proposal dropped")
        Returned from proposal paths when a proposal is refused, ignored, or
        cannot be accepted by the current leader/follower state. The error
        string must be exactly "raft proposal dropped".

    type lockedRand struct { mu sync.Mutex }
        Small synchronized random helper used to compute randomized election
        timeouts across raft groups. Declare `mu` as an explicit named field,
        not as an embedded type.

    func (r *lockedRand) Intn(n int) int
        Returns a random integer in [0, n). Used by
        `resetRandomizedElectionTimeout`. Lock and unlock `r.mu` manually
        (not with `defer`). Call `rand.Int(rand.Reader, big.NewInt(int64(n)))`
        directly; do not add extra guards for `n <= 0` or handle the error
        return value of `rand.Int`.

    var globalRand *lockedRand
        Shared random helper used by raft instances.

    type CampaignType string
        Describes why a node is campaigning. The reason affects whether
        PreVote is used and whether transfer context is attached.

    const (
        campaignPreElection CampaignType = "CampaignPreElection"
            PreVote round before a real election.

        campaignElection    CampaignType = "CampaignElection"
            Normal timeout-triggered election.

        campaignTransfer    CampaignType = "CampaignTransfer"
            Election triggered by leader transfer; bypasses PreVote.
    )

    type StateType uint64
        Local raft role.

    const (
        StateFollower StateType = iota
            Passive node following a known or unknown leader.

        StateCandidate
            Node in a real election after incrementing term and voting for
            itself.

        StateLeader
            Node that owns the term and replicates log entries.

        StatePreCandidate
            Node in PreVote phase; has not incremented local term or recorded a
            real vote.

        numStates
            Internal count of state values.
    )

    func (st StateType) String() string
        Returns stable state names for logs, status, and JSON formatting.
        Use a static string array indexed by StateType and return exactly:
        StateFollower -> "StateFollower", StateCandidate -> "StateCandidate",
        StateLeader -> "StateLeader", StatePreCandidate -> "StatePreCandidate".
        Preserve the "State" prefix in every returned string.

    type ReadOnlyOption int
        Selects the read-only query linearizability mechanism.

    const (
        ReadOnlySafe ReadOnlyOption = iota
            Confirms ReadIndex through heartbeat quorum acks.

        ReadOnlyLeaseBased
            Uses leader lease; valid only when CheckQuorum is enabled.
    )

`Config` must include exactly the public configuration fields required by the
existing package:

    ID uint64
        Local raft node ID. Must be non-zero and must not be a local pseudo
        target such as LocalAppendThread or LocalApplyThread.

    ElectionTick int
        Number of ticks without valid leader contact before a follower or
        candidate may start an election. Must be greater than HeartbeatTick.

    HeartbeatTick int
        Number of leader ticks between heartbeat rounds. Must be positive.

    Storage Storage
        Persistent log/state storage. `newRaft` reads InitialState from it;
        normal log reads go through `raftLog`.

    Applied uint64
        Last applied index on restart. When non-zero, `newRaft` must advance
        the log's applied pointer so old entries are not returned again.

    AsyncStorageWrites bool
        When true, Ready uses local storage messages and raft receives
        MsgStorageAppendResp / MsgStorageApplyResp. `raft.go` must handle those
        responses.

    MaxSizePerMsg uint64
        Maximum encoded entry bytes to include in one MsgApp. Zero means the
        package default behavior; validate fills related defaults.

    MaxCommittedSizePerReady uint64
        Maximum encoded committed entries outstanding for Ready/application.
        Defaults to MaxSizePerMsg.

    MaxUncommittedEntriesSize uint64
        Maximum proposal payload bytes allowed in the leader's uncommitted log
        tail. Zero defaults to noLimit.

    MaxInflightMsgs int
        Maximum number of in-flight append messages per follower. Must be
        positive and is passed to tracker.MakeProgressTracker.

    MaxInflightBytes uint64
        Maximum in-flight append bytes per follower. Zero defaults to noLimit;
        non-zero must be at least MaxSizePerMsg.

    CheckQuorum bool
        Enables leader quorum activity checks and leader-lease vote suppression.

    PreVote bool
        Enables pre-election probing before incrementing term.

    ReadOnlyOption ReadOnlyOption
        Selects ReadIndex mode. ReadOnlyLeaseBased requires CheckQuorum.

    Logger Logger
        Logger for diagnostics and invariant failures. Defaults to getLogger().

    DisableProposalForwarding bool
        If true, followers drop proposals instead of forwarding them to the
        known leader.

    DisableConfChangeValidation bool
        If true, leader proposal-time config-change validation is relaxed. The
        applied config change path still uses confchange.Changer.

    StepDownOnRemoval bool
        If true, a leader steps down when removed from the voter set or demoted
        to learner.

    TraceLogger TraceLogger
        Optional state-machine trace sink used by trace hooks.

`Config.validate()` must have the signature `func (c *Config) validate() error`.
It must reject invalid node IDs, local pseudo-node IDs, non-positive heartbeat
ticks, election ticks not greater than heartbeat ticks, nil storage,
non-positive max inflight messages, `MaxInflightBytes` smaller than
`MaxSizePerMsg` when non-zero, and lease-based reads without CheckQuorum,
returning a descriptive non-nil `error` for each violation. `newRaft` must
panic on the returned error. It must fill defaults for logger,
uncommitted-entry limit, committed Ready limit, and inflight-byte limit.

`raft` must contain exactly the following fields and no others (existing code
and tests rely on their presence and types). Do not add extra fields beyond
those listed below:

    id uint64
        Local node ID.

    Term uint64
        Current local term; persisted through HardState.

    Vote uint64
        Node ID voted for in current term; None means no vote. Persisted
        through HardState.

    readStates []ReadState
        Confirmed local ReadIndex results waiting to be exposed by Ready.

    raftLog *raftLog
        Existing log abstraction holding stable/unstable entries, snapshots,
        and commit/apply pointers.

    maxMsgSize entryEncodingSize
        Per-append encoded entry size limit.

    maxUncommittedSize entryPayloadSize
        Proposal payload backpressure limit for leader's uncommitted tail.

    trk tracker.ProgressTracker
        Membership, votes, follower progress, quorum activity, and committed
        index calculator.

    state StateType
        Current role: follower, candidate, pre-candidate, or leader.

    isLearner bool
        Whether the local node is currently a learner in the active config.

    msgs []*pb.Message
        Outbound messages that may be emitted immediately.

    msgsAfterAppend []*pb.Message
        Outbound responses that must wait until local unstable state is
        persisted.

    lead uint64
        Known leader ID for this term, or None.

    leadTransferee uint64
        Current leader transfer target, or None.

    pendingConfIndex uint64
        Highest index of a proposed but unapplied configuration change. Zero
        means no pending config change is known.

    disableConfChangeValidation bool
        Cached Config.DisableConfChangeValidation.

    uncommittedSize entryPayloadSize
        Estimated payload bytes in leader's uncommitted proposal tail.

    readOnly *readOnly
        ReadIndex quorum/lease helper.

    electionElapsed int
        Ticks since election timer reset or last valid leader contact.

    heartbeatElapsed int
        Leader ticks since last heartbeat round.

    checkQuorum bool
        Cached Config.CheckQuorum.

    preVote bool
        Cached Config.PreVote.

    heartbeatTimeout int
        Configured heartbeat tick interval.

    electionTimeout int
        Configured base election timeout.

    randomizedElectionTimeout int
        Election timeout with jitter in [electionTimeout, 2*electionTimeout-1].

    disableProposalForwarding bool
        Cached Config.DisableProposalForwarding.

    stepDownOnRemoval bool
        Cached Config.StepDownOnRemoval.

    tick func()
        Role-specific timer function. Followers/candidates use tickElection;
        leaders use tickHeartbeat.

    step stepFunc
        Role-specific message handler: stepFollower, stepCandidate, or
        stepLeader.

    logger Logger
        Logger used by raft state machine.

    pendingReadIndexMessages []*pb.Message
        ReadIndex requests delayed until the new leader commits an entry in its
        own term.

    traceLogger TraceLogger
        Optional trace sink used by trace hooks.

`tick` is a field, not a method. Do not generate `func (r *raft) tick()`.

Required function signatures.

    type stepFunc func(r *raft, m *pb.Message) error
        Role-specific message handler. `r.step` points to one of
        stepFollower, stepCandidate, or stepLeader.

    func newRaft(c *Config) *raft
        Constructs a raft state machine from Config and Storage InitialState.
        Panics on invalid config or unrecoverable storage/config restore errors.

    func (r *raft) hasLeader() bool
        Returns whether `r.lead != None`.

    func (r *raft) softState() SoftState
        Returns volatile leader and role state for RawNode comparison.

    func (r *raft) hardState() *pb.HardState
        Returns persisted term, vote, and committed index.

    func (r *raft) send(m *pb.Message)
        Queues outbound messages into `msgs` or `msgsAfterAppend`, setting From
        and term fields according to message type and persistence rules.

    func (r *raft) sendAppend(to uint64)
        Attempts to send an append or snapshot to peer `to`.

    func (r *raft) maybeSendAppend(to uint64, sendIfEmpty bool) bool
        Sends MsgApp when progress and log state permit. `sendIfEmpty`
        controls whether an empty append may be sent only to carry commit or
        probe state. Returns true if a message was queued.

    func (r *raft) maybeSendSnapshot(to uint64, pr *tracker.Progress) bool
        Sends MsgSnap to `to` when log entries are unavailable due to
        compaction. Returns true if a snapshot message was queued.

    func (r *raft) sendHeartbeat(to uint64, ctx []byte)
        Sends MsgHeartbeat to a peer with a commit index safe for that peer.
        `ctx` carries ReadIndex heartbeat context.

    func (r *raft) bcastAppend()
        Sends append traffic to every tracked peer except self.

    func (r *raft) bcastHeartbeat()
        Sends heartbeat traffic to every tracked peer except self using the
        current readOnly heartbeat context.

    func (r *raft) bcastHeartbeatWithCtx(ctx []byte)
        Sends heartbeat traffic with explicit ReadIndex context.

    func (r *raft) appliedTo(index uint64, size entryEncodingSize)
        Marks committed entries through `index` as applied and updates
        applying-size accounting.

    func (r *raft) appliedSnap(snap *pb.Snapshot)
        Marks an applied snapshot as stable/applied in raftLog.

    func (r *raft) maybeCommit() bool
        Computes quorum commit from tracker progress and advances raftLog
        commit only for current-term entries. Returns true on commit change.

    func (r *raft) reset(term uint64)
        Resets volatile election, vote, progress, transfer, uncommitted, and
        read-only state for a new term or role transition.

    func (r *raft) appendEntry(es ...*pb.Entry) (accepted bool)
        Clones, terms, indexes, size-checks, appends, and self-acks new leader
        entries. Returns false when proposal quota rejects the append.

    func (r *raft) tickElection()
        Follower/candidate timer. Starts campaign when randomized election
        timeout elapses and node is promotable.

    func (r *raft) tickHeartbeat()
        Leader timer. Drives heartbeats, CheckQuorum, and leader-transfer
        timeout.

    func (r *raft) becomeFollower(term uint64, lead uint64)
        Transitions to follower at `term` and records known leader `lead`.

    func (r *raft) becomeCandidate()
        Starts a real election: increments term, votes for self, resets votes,
        and installs candidate handlers.

    func (r *raft) becomePreCandidate()
        Starts PreVote state without changing term or recording a real vote.

    func (r *raft) becomeLeader()
        Transitions from candidate to leader, resets leader state, initializes
        local progress, appends the empty current-term entry, and traces.

    func (r *raft) hup(t CampaignType)
        Validates that campaigning is allowed and calls `campaign(t)`.

    func (r *raft) hasUnappliedConfChanges() bool
        Returns true when committed-but-unapplied configuration entries exist,
        preventing unsafe campaigning.

    func (r *raft) campaign(t CampaignType)
        Sends PreVote or Vote requests for the requested campaign type.

    func (r *raft) poll(id uint64, t pb.MessageType, v bool) (granted int, rejected int, result quorum.VoteResult)
        Records a vote response from `id`, returns granted/rejected counts and
        quorum result.

    func (r *raft) Step(m *pb.Message) error
        Main state-machine input. Handles term transitions, local messages,
        storage responses, vote requests, and role dispatch.

    func stepLeader(r *raft, m *pb.Message) error
        Handles messages while leader: proposals, append/heartbeat responses,
        ReadIndex, CheckQuorum, snapshots, unreachable, and transfer.
        MUST be a package-level function matching `type stepFunc`, NOT a
        method on `*raft`.

    func stepCandidate(r *raft, m *pb.Message) error
        Handles messages while candidate or pre-candidate: vote responses,
        leader messages, proposal drops, and timeout-now.
        MUST be a package-level function matching `type stepFunc`, NOT a
        method on `*raft`.

    func stepFollower(r *raft, m *pb.Message) error
        Handles messages while follower: proposal forwarding, leader messages,
        ReadIndex forwarding, leader transfer forwarding, forget leader, and
        timeout-now.
        MUST be a package-level function matching `type stepFunc`, NOT a
        method on `*raft`.

    func logSliceFromMsgApp(m *pb.Message) logSlice
        Converts MsgApp previous index/term plus entries into a logSlice for
        raftLog.maybeAppend.

    func (r *raft) handleAppendEntries(m *pb.Message)
        Follower/candidate handler for MsgApp. Accepts or rejects append
        entries and sends MsgAppResp.

    func (r *raft) handleHeartbeat(m *pb.Message)
        Follower/candidate handler for MsgHeartbeat. Updates commit and sends
        MsgHeartbeatResp.

    func (r *raft) handleSnapshot(m *pb.Message)
        Follower/candidate handler for MsgSnap. Restores accepted snapshots and
        sends MsgAppResp. Returns nothing; do not return an error.

    func (r *raft) restore(s *pb.Snapshot) bool
        Restores snapshot state if it is newer and valid for this node. Returns
        true when restoration happened.

    func (r *raft) promotable() bool
        Returns true when this node has progress and is not a learner.

    func (r *raft) applyConfChange(cc *pb.ConfChangeV2) *pb.ConfState
        Applies a committed configuration change via confchange.Changer and
        returns the new ConfState.

    func (r *raft) switchToConfig(cfg tracker.Config, trk tracker.ProgressMap) *pb.ConfState
        Installs a tracker config/progress map and performs follow-up leader
        actions such as stepdown, probing, commit bump, and transfer abort.

    func (r *raft) loadState(state *pb.HardState)
        Loads persisted term, vote, and commit into raft state.

    func (r *raft) pastElectionTimeout() bool
        Returns whether electionElapsed reached randomizedElectionTimeout.

    func (r *raft) resetRandomizedElectionTimeout()
        Chooses the next randomized election timeout.

    func (r *raft) sendTimeoutNow(to uint64)
        Sends MsgTimeoutNow to a caught-up leader-transfer target.

    func (r *raft) abortLeaderTransfer()
        Clears `leadTransferee`.

    func (r *raft) committedEntryInCurrentTerm() bool
        Returns true when the committed index contains an entry from r.Term.
        Used to gate leader ReadIndex responses.

    func (r *raft) responseToReadIndexReq(req *pb.Message, readIndex uint64) *pb.Message
        Builds a local or remote ReadIndex response for `req` at `readIndex`.

    func (r *raft) increaseUncommittedSize(ents []*pb.Entry) bool
        Tries to add proposal payload bytes to uncommitted accounting. Returns
        false when the proposal would exceed the configured limit.

    func (r *raft) reduceUncommittedSize(s entryPayloadSize)
        Reduces uncommitted payload accounting after entries are applied.

    func releasePendingReadIndexMessages(r *raft)
        Releases delayed ReadIndex requests after the leader commits an entry
        in its current term. MUST be a package-level function, not a method
        on `*raft`.

    func sendMsgReadIndexResponse(r *raft, m *pb.Message)
        Starts or returns a ReadIndex response according to ReadOnlyOption and
        request locality. MUST be a package-level function, not a method
        on `*raft`.

Initialization behavior.

`newRaft` must validate the config, create the log with `newLogWithSize`, load
`HardState` and `ConfState` from Storage, initialize `tracker.ProgressTracker`,
restore membership through `confchange.Restore`, install it through
`switchToConfig`, verify ConfState equivalence, load non-empty HardState,
respect `Config.Applied`, initialize `readOnly`, copy all config options into
the raft struct, call `traceInitState`, and start as follower.

Message sending and persistence behavior.

`send` must set missing `From` to `r.id`. Vote and pre-vote messages must carry
non-zero terms. Ordinary raft messages must get `r.Term` unless they are
`MsgProp` or `MsgReadIndex` forwarded as local-style messages. Responses that
depend on durable local state (`MsgAppResp`, `MsgVoteResp`,
`MsgPreVoteResp`) must go to `msgsAfterAppend`; other outbound messages go to
`msgs`. This is the concrete durability ordering for term, vote, log-entry,
and snapshot acknowledgements.

State-transition behavior.

`reset` must perform the following steps in order:
(1) if the incoming `term` differs from `r.Term`, update `r.Term = term` and
    reset `r.Vote = None`; otherwise leave both unchanged;
(2) set `r.lead = None`;
(3) reset `r.electionElapsed = 0` and `r.heartbeatElapsed = 0`;
(4) call `r.resetRandomizedElectionTimeout()`;
(5) call `r.abortLeaderTransfer()` unconditionally (regardless of current state);
(6) call `r.trk.ResetVotes()`;
(7) rebuild every entry in `r.trk.Progress` via `r.trk.Visit`: replace each
    `*pr` with a fresh `tracker.Progress{Match: 0, Next: r.raftLog.lastIndex()+1,
    Inflights: tracker.NewInflights(...), IsLearner: pr.IsLearner}`; for the
    self-entry also set `pr.Match = r.raftLog.lastIndex()`;
(8) reset `r.pendingConfIndex = 0` and `r.uncommittedSize = 0`;
(9) recreate `r.readOnly = newReadOnly(r.readOnly.option)`.
Do NOT set `r.state` inside `reset`; state transitions are the caller's
responsibility.

`becomeFollower`, `becomeCandidate`, `becomePreCandidate`, and `becomeLeader`
must install the correct `step` and `tick` handlers, update `state`, `lead`,
`Term`, `Vote`, elapsed counters, votes, and trace hooks. A leader must append
the empty current-term entry through `appendEntry`.

Step behavior.

`Step` must handle local, higher-term, equal-term, and lower-term messages
before dispatching to role handlers. It must preserve PreVote semantics, honor
CheckQuorum lease behavior for vote requests, reject or ignore stale messages
safely, handle storage response messages, and then dispatch to `stepLeader`,
`stepCandidate`, or `stepFollower`.

Election behavior.

Election timeout starts `hup`. `hup` refuses to campaign when already leader,
not promotable, or when committed configuration changes remain unapplied.
PreVote uses `StatePreCandidate` and `MsgPreVote` at `Term+1` without changing
local `Term` or `Vote`. A real campaign increments term, records the self vote,
and sends `MsgVote`. Vote counting uses `tracker.ProgressTracker` and
`quorum.VoteResult`.

Leader and proposal behavior.

The leader handles proposals only when it remains in the active progress map
and no leader transfer is in progress. It must decode and validate configuration
entries before appending. Accepted proposals are cloned, assigned the current
term and new indexes, appended through `raftLog.append`, self-acked through
`MsgAppResp`, then replicated with append messages.

Replication and commit behavior.

Replication uses `tracker.Progress` and `raftLog` for `Next`, `Match`,
inflights, probe/replicate/snapshot states, append rejection hints, and commit
index propagation. Commit advancement must use `r.trk.Committed()` and
`raftLog.maybeCommit(entryID{term: r.Term, index: ...})`; leaders must not
commit older-term entries solely by quorum count.

ReadIndex behavior.

Lease-based reads require CheckQuorum. Singleton leaders can respond at the
current committed index. Safe reads must be queued in `readOnly`, confirmed by
heartbeat quorum acks, and released only after confirmation. A new leader must
not answer ReadIndex until it has committed an entry in its current term.
Followers forward ReadIndex to the known leader or drop safely if no leader is
known.

Snapshot behavior.

Snapshot sending uses `raftLog.snapshot` and `maybeSendSnapshot`; temporarily
unavailable snapshots are retried later, not fatal. Accepted snapshots are
restored through `restore`, which must ignore stale snapshots, verify local
membership in ConfState, fast-forward commit when possible, restore log state,
and rebuild tracker configuration through `confchange.Restore`.

Configuration-change behavior.

Configuration changes are log entries until committed and applied. `stepLeader`
validates proposed changes and sets `pendingConfIndex`; it does not directly
change active membership. `applyConfChange` must use `confchange.Changer`
(`Simple`, `EnterJoint`, or `LeaveJoint`) and then call `switchToConfig`.
`switchToConfig` installs the tracker config and progress map, updates
`isLearner`, handles local leader removal or demotion, probes peers, may advance
commit, and aborts leader transfer when the transferee is no longer a voter.

Leader-transfer behavior.

Followers forward `MsgTransferLeader` to the known leader. Leaders ignore
learner transferees and self-transfer, abort an old transfer when a different
new one starts, set `leadTransferee`, reset `electionElapsed`, catch the target
up with append messages, and send `MsgTimeoutNow` when the target is caught up.
`MsgTimeoutNow` triggers `campaignTransfer` without PreVote.


SPECIFICATION
=============

The algorithmic specification is:

    spec/etcdraft.tla

For Raft algorithm details not fixed by TARGET, RELY, or GUARANTEE, use
`spec/etcdraft.tla` as the sole authority. In particular, use it for terms,
votes, leader election, log matching, AppendEntries, commitment, and membership
safety.

The TLA specification is abstract. Use the following concrete mapping when
implementing it in Go.

Variable mapping.

    TLA `currentTerm[i]`
        -> `r.Term`
        -> persisted through `hardState().Term`

    TLA `votedFor[i]`
        -> `r.Vote`
        -> persisted through `hardState().Vote`

    TLA `state[i]`
        -> `r.state`
        -> one of `StateFollower`, `StateCandidate`, `StatePreCandidate`,
           `StateLeader`
        -> Note: TLA has only Follower/Candidate/Leader; `StatePreCandidate`
           is a Go-specific PreVote extension with no TLA counterpart.

    TLA `log[i]`
        -> `r.raftLog` stable storage plus unstable entries
        -> entries are `pb.Entry{Term, Index, Type, Data}`

    TLA `commitIndex[i]`
        -> `r.raftLog.committed`
        -> persisted through `hardState().Commit`

    Go-only applied prefix (no TLA counterpart)
        -> `r.raftLog.applied`, `r.raftLog.applying`
        -> advanced by Ready/Advance or storage apply responses
        -> Note: the standard Raft paper has `lastApplied`, but `etcdraft.tla`
           omits it; application progress is a Go-level optimization split from
           `commitIndex` for the Ready/Advance pipeline.

    TLA `messages`  (network-visible messages — a multiset/bag in transit)
        -> messages already delivered to the transport layer (what has been
           handed out via Ready.Messages or Ready.MsgAfterAppend after Advance)

    TLA `pendingMessages`  (queued by the node, pending persistence)
        -> `r.msgsAfterAppend`
        -> These are moved to the "network" only after `Ready(i)` fires, i.e.
           after the app persists HardState/entries and calls Advance.

    Go-only `r.msgs`  (no direct TLA variable)
        -> Messages placed in `r.msgs` can be delivered immediately without
           waiting for persistence. They model the subset of TLA messages that
           carry no durability obligation before being sent.

    TLA `matchIndex[i][j]`
        -> `r.trk.Progress[j].Match`

    TLA next append position for a peer
        -> `r.trk.Progress[j].Next`

    TLA `votesGranted[i]`  (set of peers that voted yes)
        -> keys in `r.trk.Votes` whose value is `true`

    TLA `votesResponded[i]`  (set of peers that replied to vote request)
        -> all keys present in `r.trk.Votes` (true or false)
        -> maintained by `RecordVote`; queried by `TallyVotes`

    TLA `pendingConfChangeIndex[i]`
        -> `r.pendingConfIndex`
        -> set by `stepLeader` when a config-change entry is appended; cleared
           by `applyConfChange` / `switchToConfig` after application

    TLA `config[i]`
        -> `r.trk.Config`
        -> `config[i].jointConfig[1]` (active voters)  -> `r.trk.Config.Voters[0]`
        -> `config[i].jointConfig[2]` (outgoing voters) -> `r.trk.Config.Voters[1]`
        -> `config[i].learners`                          -> `r.trk.Config.Learners`
        -> `LearnersNext` and `AutoLeave` are Go extensions with no TLA
           counterpart; they support joint-consensus auto-leave and promotion.
        -> serialized as `pb.ConfState`

    TLA `reconfigCount`
        -> No Go counterpart. This is a model-checker verification counter
           used to bound configuration changes during TLC model checking.
           It does not need to be implemented.

    TLA `durableState[i]`
        -> `pb.HardState` {Term, Vote, Commit} — persisted atomically before
           sending any response that depends on it
        -> unstable log entries in `r.raftLog.unstable` — become durable after
           the app writes them to storage (signaled by `MsgStorageAppendResp`
           or `Advance`)
        -> unstable snapshot in `r.raftLog.unstable.snapshot` — same path
        -> `durableState[i].config` -> `pb.ConfState` embedded in snapshot
           metadata; recovered at restart via `c.Storage.InitialState()`

Action mapping.

TLA `Restart(i)`:

- Go implementation: `newRaft(c *Config)`.
- Volatile state (in-flight votes, match/next indexes, pending messages) is
  discarded and starts fresh.
- Durable state is recovered by calling `c.Storage.InitialState()` to get back
  `HardState` (Term, Vote, Commit) and `ConfState`; the log tail is recovered
  from Storage entries.
- `confchange.Restore` rebuilds tracker configuration from the recovered
  `ConfState`. `loadState` restores `r.Term`, `r.Vote`, and committed index.

TLA `Timeout(i)` + `RequestVote(i, j)`:

Note: TLA models Timeout (becoming a candidate) and RequestVote (sending vote
requests) as two separate actions. In Go they are fused:

- `tickElection` fires when `electionElapsed >= randomizedElectionTimeout`.
- `tickElection` calls `hup(campaignPreElection)` (PreVote on) or
  `hup(campaignElection)` (PreVote off).
- `hup` checks promotability and unapplied config changes, then calls
  `campaign(t)`.
- `campaign` calls `becomeCandidate` (real) or `becomePreCandidate` (PreVote),
  increments Term (real only), records `Vote = r.id` (real only), and sends
  `MsgVote` / `MsgPreVote` to all peers.
- The self-vote is sent as a local `MsgVoteResp` / `MsgPreVoteResp` through
  `send` into `msgsAfterAppend`, so it is counted only after the vote is
  durably persisted.
- PreVote path: `campaign(campaignPreElection)` enters `StatePreCandidate` and
  sends `MsgPreVote` at `Term+1` without changing `Term` or `Vote`.
- Transfer path: `campaign(campaignTransfer)` skips PreVote regardless of
  config.

TLA `HandleRequestVoteRequest(i, j, m)`:

- Go implementation: `Step` handles `MsgVote` and `MsgPreVote`.
- The handler first applies Go term rules: higher term may step down, PreVote
  does not change local term, CheckQuorum lease may ignore non-forced vote
  requests, and lower-term PreVote receives a rejection.
- Grant when the local node has no incompatible real vote in the term and the
  candidate log is up to date by `raftLog.isUpToDate`.
- Reply with `MsgVoteResp` or `MsgPreVoteResp` via `send`.
- Record `Vote` only for a granted `MsgVote`, not for `MsgPreVote`.

TLA `HandleRequestVoteResponse(i, j, m)`:

- Go implementation: `stepCandidate` handles `MsgVoteResp` and
  `MsgPreVoteResp`.
- Count responses using `poll`, `RecordVote`, and `TallyVotes`.
- PreVote win starts `campaign(campaignElection)`.
- Real vote win calls `becomeLeader`.
- Vote loss calls `becomeFollower(r.Term, None)`.

TLA `BecomeLeader(i)`:

- Go implementation: `becomeLeader`.
- The leader installs leader handlers, resets progress, marks itself active,
  appends the empty current-term entry through `appendEntry`, and then
  replicates.
- The empty current-term entry is required for safe current-term commit and
  ReadIndex behavior.

TLA client request / value append:

- Go input: `MsgProp`.
- Go implementation: `stepLeader`.
- The leader validates proposal state, decodes config-change entries when
  present, appends entries through `appendEntry`, and calls `bcastAppend`.
- Followers forward proposals to the known leader unless proposal forwarding is
  disabled.

TLA `AppendEntries(i, j, range)`:

- Go implementation: `sendAppend` and `maybeSendAppend`.
- `MsgApp` carries log entries and previous index/term.
- `MsgHeartbeat` is the empty heartbeat form used for liveness, commit index
  propagation, and ReadIndex confirmation.
- `MsgSnap` is the snapshot catch-up form when entries are compacted.
- Progress flow control is updated through `tracker.Progress` methods.

TLA `AppendEntriesToSelf(i)`:

- Go implementation: `appendEntry` emits a self `MsgAppResp` through `send`.
- The leader does not directly count its new entries as committed at append
  time; commitment still flows through response handling and `maybeCommit`.

TLA `HandleAppendEntriesRequest(i, j, m)`:

- Go implementation: `handleAppendEntries`, `handleHeartbeat`, and
  `handleSnapshot`, dispatched from follower/candidate step handlers.
- `handleAppendEntries` converts `MsgApp` to `logSlice`, calls
  `raftLog.maybeAppend`, and replies with `MsgAppResp`.
- Rejections include conflict hints from `raftLog.findConflictByTerm`.
- Valid leader messages reset election timeout and record `lead = m.From`.

TLA `HandleAppendEntriesResponse(i, j, m)`:

- Go implementation: `stepLeader`.
- `MsgAppResp` updates progress, handles rejection probing, frees inflights,
  calls `maybeCommit`, and sends further appends when possible.
- `MsgHeartbeatResp` marks the peer active, unpauses append flow, possibly
  sends append, and contributes to ReadIndex quorum confirmation.
- `MsgSnapStatus` moves snapshot progress back to probe and pauses flow
  according to success or failure.
- `MsgUnreachable` moves optimistic replicate progress back to probe.

TLA `AdvanceCommitIndex(i)`:

- Go implementation: `maybeCommit`.
- The committed candidate index is `r.trk.Committed()`.
- The commit is accepted only through
  `raftLog.maybeCommit(entryID{term: r.Term, index: candidate})`.
- After commit advances, the leader broadcasts append messages so followers
  learn the new commit index.

TLA `Ready(i)`:

- Go implementation: `rawnode.go` Ready/Advance cycle (RELY infrastructure).
  `raft.go` does not implement this action directly.
- TLA `PersistState(i)` (writing durableState) maps to the app atomically
  writing `pb.HardState` and unstable log entries to stable storage, signaled
  back to raft via `MsgStorageAppendResp` or `Advance`.
- TLA `SendPendingMessages(i)` (moving pendingMessages into messages) maps to
  `rawnode.go` draining `r.msgsAfterAppend` into Ready.Messages after the app
  has persisted local state and called `Advance`.
- `raft.go` participates by maintaining `r.msgs`, `r.msgsAfterAppend`, and
  `r.raftLog.unstable` so that `rawnode.go` can construct and consume Ready
  correctly.

TLA configuration actions:

- TLA add/remove/learner/joint configuration state maps to `tracker.Config` and
  `pb.ConfState`.
- Proposed configuration changes are `EntryConfChange` or `EntryConfChangeV2`
  log entries.
- Go implementation validates in `stepLeader`, appends through the log, and
  activates only when `applyConfChange` is called after commitment/application.
- `applyConfChange` uses `confchange.Changer`; `switchToConfig` installs the
  result into tracker state.

Safety mapping.

- TLA Election Safety maps to term/vote handling in `Step`, PreVote rules, and
  vote counting through `tracker`.
- TLA Log Matching maps to `raftLog.matchTerm`, `maybeAppend`,
  and `findConflictByTerm`.
- TLA Leader Completeness maps to `raftLog.isUpToDate` in vote granting and
  current-term-only leader commit.
- TLA State Machine Safety maps to `raftLog.committed`, `applying`, `applied`,
  Ready/Advance ordering, and configuration changes taking effect only after
  log application.
