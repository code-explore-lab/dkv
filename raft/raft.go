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

type RequestVoteArgs struct {
	Term        int
	CandidateID int
}
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// 阶段 1 里 AppendEntries 就是空心跳。
type AppendEntriesArgs struct {
	Term     int
	LeaderID int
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

	stopCh   chan struct{}
	stopOnce sync.Once
}

func MakeRaft(me, n int, tr Transport) *Raft {
	rf := &Raft{
		me:              me,
		n:               n,
		tr:              tr,
		currentTerm:     0,
		votedFor:        -1,
		state:           Follower,
		lastHeartbeat:   time.Now(),
		electionTimeout: randomElectionTimeout(),
		stopCh:          make(chan struct{}),
	}
	go rf.ticker()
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

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return nil
	}
	// `args.Term` = 候选人正在竞选的任期
	// `rf.currentTerm`：**我本地节点**记录的最新任期
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}
	if rf.votedFor == -1 || rf.votedFor == args.CandidateID {
		rf.votedFor = args.CandidateID
		//重置自己的选举超时时钟。
		rf.resetElectionTimerLocked()
		reply.Term = rf.currentTerm
		// 同意投票
		reply.VoteGranted = true
	}
	return nil
}

// 阶段 1 只处理心跳；日志匹配/追加放到阶段 2。
// Leader主动发的
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false

	if args.Term < rf.currentTerm {
		// 对方 Leader 的任期比我还旧：无效，拒绝
		return nil
	}
	if args.Term > rf.currentTerm {
		// 看到更大任期 → 我更新任期，变成 Follower
		rf.becomeFollowerLocked(args.Term)
	} else {
		// args.Term == rf.currentTerm：同一个任期
		// 说明这个才是合法 Leader，我哪怕之前是 Candidate 也要切回 Follower
		rf.state = Follower
	}
	rf.resetElectionTimerLocked()
	reply.Term = rf.currentTerm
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
// candidate启动的
func (rf *Raft) startElectionLocked() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.resetElectionTimerLocked()

	term := rf.currentTerm
	votes := 1 // 自己的一票
	majority := rf.n/2 + 1
	if votes >= majority {
		rf.becomeLeaderLocked()
		return
	}
	//**每一个 peer 开一个独立 goroutine 并发拉票**
	// RPC 是网络调用，慢，所以并发。
	for peer := 0; peer < rf.n; peer++ {
		if peer == rf.me {
			continue
		}
		go func(peer int) {
			args := RequestVoteArgs{Term: term, CandidateID: rf.me}
			reply, err := rf.tr.RequestVote(peer, &args)
			if err != nil {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				// 对方返回的任期比我现在的任期更大！
				// 说明存在更新的任期，我竞选无效，立刻降级 Follower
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
	rf.broadcastAppendEntriesLocked()
}

// 调用者必须持有 rf.mu；实际 RPC 在 goroutine 里发，不能持锁等网络。
func (rf *Raft) broadcastAppendEntriesLocked() {
	if rf.state != Leader {
		return
	}
	term := rf.currentTerm
	rf.lastHeartbeatSent = time.Now()

	for peer := 0; peer < rf.n; peer++ {
		if peer == rf.me {
			continue
		}
		go func(peer int, term int) {
			args := AppendEntriesArgs{Term: term, LeaderID: rf.me}
			reply, err := rf.tr.AppendEntries(peer, &args)
			if err != nil {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				rf.resetElectionTimerLocked()
			}
		}(peer, term)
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
				// 该发心跳了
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
