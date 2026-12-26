package raft

import (
	"math/rand"
	"sync"
	"time"
)

const (
	Follower  = "Follower"
	Candidate = "Candidate"
	Leader    = "Leader"

	heartbeatInterval  = 120 * time.Millisecond
	minElectionTimeout = 450 * time.Millisecond
	electionJitter     = 300 * time.Millisecond
)

type LogEntry struct {
	Term    int
	Command []byte
}

// ApplyMsg 是 Raft 提交日志后发给上层状态机的消息。
type ApplyMsg struct {
	CommandValid bool
	Command      []byte
	CommandIndex int
}

type RequestVoteArgs struct {
	Term        int
	CandidateID int
	// phrase 2 paper4
	LastLogIndex int
	LastLogTerm  int
}
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term     int
	LeaderID int
	// phrase 2 paper4
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}
type AppendEntriesReply struct {
	Term    int
	Success bool
}

type Raft struct {
	mu sync.Mutex
	me int
	n  int       // 节点总数
	tr Transport // 用来发 RPC

	currentTerm int
	votedFor    int    // -1 表示没投
	state       string // Follower / Candidate / Leader

	lastHeartbeat     time.Time // 最近一次收到合法心跳 / 投票的时间
	electionTimeout   time.Duration
	lastHeartbeatSent time.Time

	applyCh chan ApplyMsg

	stopCh   chan struct{}
	stopOnce sync.Once
	//  raft phrase 2
	// 日志约定：log[0] 是哨兵 {Term: 0}，逻辑下标 == slice 下标。
	log         []LogEntry
	commitIndex int // 已知被提交的最高日志下标
	lastApplied int // 已发送给状态机的最高日志下标

	nextIndex  []int // 仅 Leader：每个 peer 下一条要发的日志下标
	matchIndex []int // 仅 Leader：每个 peer 已确认同步到的最高日志下标

}

func MakeRaft(me, n int, tr Transport, applyCh chan ApplyMsg) *Raft {
	if applyCh == nil {
		applyCh = make(chan ApplyMsg, 128)
	}
	rf := &Raft{
		me:          me,
		n:           n,
		tr:          tr,
		currentTerm: 0,
		votedFor:    -1,
		state:       Follower,

		lastHeartbeat:   time.Now(),
		electionTimeout: randomElectionTimeout(),

		stopCh: make(chan struct{}),
		// phrase 2
		log:        []LogEntry{{Term: 0}},
		nextIndex:  make([]int, n),
		matchIndex: make([]int, n),
		applyCh:    applyCh,
	}
	go rf.ticker()
	go rf.applier()
	return rf
}

func randomElectionTimeout() time.Duration {
	return minElectionTimeout + time.Duration(rand.Int63n(int64(electionJitter)))
}

func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

func (rf *Raft) lastLogIndexLocked() int {
	return len(rf.log) - 1
}

func (rf *Raft) lastLogTermLocked() int {
	return rf.log[rf.lastLogIndexLocked()].Term
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}
	reply.Term = rf.currentTerm

	// 日志不比自己旧的候选人才能拿到票。
	lastIndex := rf.lastLogIndexLocked()
	lastTerm := rf.lastLogTermLocked()
	//候选人最后一条日志任期更大 → 候选人更新，可投票；
	//候选人日志长度 ≥ 本节点 → 候选人日志不比我旧，可投票。
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIndex)

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID) && upToDate {
		rf.votedFor = args.CandidateID
		rf.resetElectionTimerLocked()
		reply.VoteGranted = true
	}
	return nil
}

// Leader 去同步日志的
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false

	if args.Term < rf.currentTerm {
		return nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else {
		rf.state = Follower
	}
	rf.resetElectionTimerLocked()
	reply.Term = rf.currentTerm
	// Follower 在 `PrevLogIndex` 位置的日志，任期必须等于 `PrevLogTerm`
	// 日志匹配检查。
	if args.PrevLogIndex < 0 || args.PrevLogIndex >= len(rf.log) {
		return nil
	}
	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		return nil
	}

	// 追加新日志；遇到冲突则截断 follower 的尾部再追加。
	/*
		- 从 `PrevLogIndex+1` 开始逐条比对；
		- 如果 Follower 该位置已经有日志、但是任期不一样：截断 Follower 日志到这个位置，然后把 Leader 剩下这一批条目全部覆盖上去；
		- 如果索引已经超出 Follower 日志末尾：直接追加剩下所有条目；
		- 如果任期一致：跳过，保留 Follower 原有日志
	*/
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx < len(rf.log) {
			if rf.log[idx].Term != entry.Term {
				rf.log = rf.log[:idx]
				rf.log = append(rf.log, args.Entries[i:]...)
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}
	}

	//**我已经提交到这个索引了**。Follower 可以把自己的 `commitIndex` 往前进，但不能超过自己实际拥有的日志末尾。
	// 推进本节点的 commitIndex（不能超过自己已有的最后一条日志）。
	if args.LeaderCommit > rf.commitIndex {
		last := rf.lastLogIndexLocked()
		// 推到最新的，但是不能超过当前follower的日志末尾
		if args.LeaderCommit < last {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = last
		}
	}

	reply.Success = true
	return nil
}

func (rf *Raft) becomeFollowerLocked(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
	}
	rf.state = Follower
}

func (rf *Raft) resetElectionTimerLocked() {
	rf.lastHeartbeat = time.Now()
	rf.electionTimeout = randomElectionTimeout()
}

// 调用者必须持有 rf.mu。
func (rf *Raft) startElectionLocked() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.resetElectionTimerLocked()

	term := rf.currentTerm
	// phrase 2
	lastIndex := rf.lastLogIndexLocked()
	lastTerm := rf.lastLogTermLocked()

	votes := 1 // 自己的一票
	majority := rf.n/2 + 1
	if votes >= majority {
		rf.becomeLeaderLocked()
		return
	}

	for peer := 0; peer < rf.n; peer++ {
		if peer == rf.me {
			continue
		}
		go func(peer int) {
			args := RequestVoteArgs{
				Term:        term,
				CandidateID: rf.me,
				// phrase2
				LastLogIndex: lastIndex,
				LastLogTerm:  lastTerm,
			}
			// candidate去拉票
			reply, err := rf.tr.RequestVote(peer, &args)
			if err != nil {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				rf.resetElectionTimerLocked()
				return
			}
			if rf.state != Candidate || rf.currentTerm != term || !reply.VoteGranted {
				return
			}
			votes++
			if votes >= majority {
				rf.becomeLeaderLocked()
			}
		}(peer)
	}
}

// 调用者必须持有 rf.mu。
func (rf *Raft) becomeLeaderLocked() {
	rf.state = Leader
	last := rf.lastLogIndexLocked()
	/*
		拿到自己当前日志最后一条的索引。
		刚当选 Leader，默认假设所有 follower 日志都和自己一样新，所以下一条要发 `last+1`。
		Leader 认为该 peer 已经稳定复制成功的最大日志索引；刚当选先初始化为 0。
	*/
	for peer := 0; peer < rf.n; peer++ {
		rf.nextIndex[peer] = last + 1
		rf.matchIndex[peer] = 0
	}
	// 自己肯定拥有全部日志，所以自己的 matchIndex 直接设为日志末尾 `last`。
	rf.matchIndex[rf.me] = last
	rf.broadcastAppendEntriesLocked()
}

// Start 由上层调用：leader 把命令追加到日志，等待复制/提交后由 applyCh 通知。
func (rf *Raft) Start(command []byte) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != Leader {
		return -1, rf.currentTerm, false
	}
	// 拷贝一份命令数据，避免上层外部切片后续修改，污染 raft 日志。
	cmd := make([]byte, len(command))
	copy(cmd, command)
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: cmd})
	index := rf.lastLogIndexLocked()
	rf.matchIndex[rf.me] = index
	rf.broadcastAppendEntriesLocked()
	return index, rf.currentTerm, true
}

// 调用者必须持有 rf.mu；实际 RPC 在 goroutine 里发，不能持锁等网络。
func (rf *Raft) broadcastAppendEntriesLocked() {
	if rf.state != Leader {
		return
	}
	rf.lastHeartbeatSent = time.Now()
	for peer := 0; peer < rf.n; peer++ {
		if peer == rf.me {
			continue
		}
		rf.sendAppendEntriesLocked(peer)
	}
}

// 调用者必须持有 rf.mu；为单个 peer 构造 AppendEntries 并异步发送。
func (rf *Raft) sendAppendEntriesLocked(peer int) {
	if rf.state != Leader {
		return
	}
	term := rf.currentTerm
	next := rf.nextIndex[peer]
	if next < 1 {
		next = 1
	}
	if next > len(rf.log) {
		next = len(rf.log)
	}
	rf.nextIndex[peer] = next

	prevIndex := next - 1
	args := AppendEntriesArgs{
		Term:         term,
		LeaderID:     rf.me,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  rf.log[prevIndex].Term,
		LeaderCommit: rf.commitIndex,
	}
	//如果 `next` 已经到日志末尾：`Entries` 为空，就是心跳包；
	// 如果后面还有日志：把 `rf.log[next:]` 复制进去，作为本次要同步的日志。
	if next < len(rf.log) {
		args.Entries = make([]LogEntry, len(rf.log)-next)
		// 做个副本，防止后面被修改
		copy(args.Entries, rf.log[next:])
	}

	go func(peer int, args AppendEntriesArgs, sentTerm int) {
		reply, err := rf.tr.AppendEntries(peer, &args)
		if err != nil {
			return
		}
		rf.mu.Lock()
		defer rf.mu.Unlock()

		if reply.Term > rf.currentTerm {
			rf.becomeFollowerLocked(reply.Term)
			rf.resetElectionTimerLocked()
			return
		}
		if rf.state != Leader || rf.currentTerm != sentTerm {
			return
		}
		if reply.Success {
			// `matchIndex[peer]`：Leader 确认该 peer 已经复制成功的最大日志索引；更新它；
			newMatch := args.PrevLogIndex + len(args.Entries)
			if newMatch > rf.matchIndex[peer] {
				rf.matchIndex[peer] = newMatch
			}
			if rf.matchIndex[peer]+1 > rf.nextIndex[peer] {
				rf.nextIndex[peer] = rf.matchIndex[peer] + 1
			}
			// 现在各个 peer 的 matchIndex 更新了，尝试看有没有日志被多数派复制成功
			// 推进 Leader 的 `commitIndex`
			rf.advanceCommitIndexLocked()
		} else {
			// 日志不匹配：回退 nextIndex 后立即重试（先逐条回退，冲突加速以后再加）。
			if rf.nextIndex[peer] == args.PrevLogIndex+1 && rf.nextIndex[peer] > 1 {
				rf.nextIndex[peer]--
			}
			rf.sendAppendEntriesLocked(peer)
		}
	}(peer, args, term)
}

// 调用者必须持有 rf.mu。只能直接提交当前任期的日志。
func (rf *Raft) advanceCommitIndexLocked() {
	if rf.state != Leader {
		return
	}
	majority := rf.n/2 + 1
	/*
		从最新日志往前找，找到最高的一条：属于当前任期、并且已经复制到多数节点，就把 `commitIndex` 更新到这条索引
	*/
	for n := rf.lastLogIndexLocked(); n > rf.commitIndex; n-- {
		if rf.log[n].Term != rf.currentTerm {
			continue
		}
		count := 0
		for peer := 0; peer < rf.n; peer++ {
			if peer == rf.me || rf.matchIndex[peer] >= n {
				count++
			}
		}
		if count >= majority {
			rf.commitIndex = n
			return
		}
	}
}

// **周期性把已经提交（`commitIndex`）、还没应用（`lastApplied`）的日志，推给上层业务（KV 服务）去执行状态机**。
func (rf *Raft) applier() {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-rf.stopCh:
			return
		case <-t.C:
			rf.mu.Lock()
			// 如果没有新提交日志，直接跳过
			if rf.lastApplied >= rf.commitIndex {
				rf.mu.Unlock()
				continue
			}
			from := rf.lastApplied + 1
			to := rf.commitIndex
			if last := rf.lastLogIndexLocked(); to > last {
				to = last
			}
			if to < from {
				rf.mu.Unlock()
				continue
			}
			// 拷贝这一段日志，**然后更新 `lastApplied`**
			entries := make([]LogEntry, to-from+1)
			copy(entries, rf.log[from:to+1])
			rf.lastApplied = to
			rf.mu.Unlock()

			for i, entry := range entries {
				msg := ApplyMsg{
					CommandValid: true,
					Command:      entry.Command,
					CommandIndex: from + i,
				}
				select {
				//`applyCh` 是 Raft 给上层的通道
				// kb阻塞读这个channal, 拿到ApplyMsg执行命令
				case rf.applyCh <- msg:
				case <-rf.stopCh:
					return
				}
			}
		}
	}
}

func (rf *Raft) ticker() {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-rf.stopCh:
			return
		case <-t.C:
			rf.mu.Lock()
			switch rf.state {
			case Leader:
				if time.Since(rf.lastHeartbeatSent) >= heartbeatInterval {
					rf.broadcastAppendEntriesLocked()
				}
			default:
				if time.Since(rf.lastHeartbeat) >= rf.electionTimeout {
					rf.startElectionLocked()
				}
			}
			rf.mu.Unlock()
		}
	}
}

func (rf *Raft) Stop() {
	rf.stopOnce.Do(func() {
		close(rf.stopCh)
	})
}
