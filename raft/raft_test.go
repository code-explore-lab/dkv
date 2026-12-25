package raft

import (
	"sync"
	"testing"
	"time"
)

// fakeNetwork 把 RPC 直接投递给目标节点的 handler（阶段 1 不涉及真实网络）。
type fakeNetwork struct {
	mu    sync.Mutex
	nodes []*Raft
}

func (f *fakeNetwork) RequestVote(to int, args *RequestVoteArgs) (*RequestVoteReply, error) {
	f.mu.Lock()
	target := f.nodes[to]
	f.mu.Unlock()
	reply := &RequestVoteReply{}
	if err := target.RequestVote(args, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

func (f *fakeNetwork) AppendEntries(to int, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	f.mu.Lock()
	target := f.nodes[to]
	f.mu.Unlock()
	reply := &AppendEntriesReply{}
	if err := target.AppendEntries(args, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

func newCluster(t *testing.T, n int) []*Raft {
	t.Helper()
	net := &fakeNetwork{nodes: make([]*Raft, n)}
	for i := 0; i < n; i++ {
		rf := MakeRaft(i, n, net)
		net.mu.Lock()
		net.nodes[i] = rf
		net.mu.Unlock()
	}
	for _, rf := range net.nodes {
		t.Cleanup(rf.Stop)
	}
	return net.nodes
}

// waitForLeader 等待出现唯一 leader，且所有 follower 的 term 都追平。
func waitForLeader(t *testing.T, nodes []*Raft) (leaderIdx int, term int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		leaderIdx = -1
		leaders := 0
		term = 0
		for i, rf := range nodes {
			rf.mu.Lock()
			st, cur := rf.state, rf.currentTerm
			rf.mu.Unlock()
			if st == Leader {
				leaders++
				leaderIdx = i
				term = cur
			}
		}
		if leaders == 1 {
			ok := true
			for i, rf := range nodes {
				if i == leaderIdx {
					continue
				}
				rf.mu.Lock()
				st, cur := rf.state, rf.currentTerm
				rf.mu.Unlock()
				if st != Follower || cur != term {
					ok = false
					break
				}
			}
			if ok {
				return leaderIdx, term
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for a single leader")
	return -1, 0
}

func TestSingleNodeBecomesLeader(t *testing.T) {
	nodes := newCluster(t, 1)
	_, term := waitForLeader(t, nodes)
	if term == 0 {
		t.Fatal("leader term should be > 0")
	}
}

func TestThreeNodesElectSingleLeader(t *testing.T) {
	nodes := newCluster(t, 3)
	waitForLeader(t, nodes)
}

func TestRequestVoteNoDoubleVoteSameTerm(t *testing.T) {
	nodes := newCluster(t, 1)
	rf := nodes[0]
	rf.Stop() // 只测 handler，不需要后台选举

	var reply RequestVoteReply
	if err := rf.RequestVote(&RequestVoteArgs{Term: 5, CandidateID: 1}, &reply); err != nil {
		t.Fatal(err)
	}
	if !reply.VoteGranted || reply.Term != 5 {
		t.Fatalf("first vote: granted=%v term=%d, want true/5", reply.VoteGranted, reply.Term)
	}

	reply = RequestVoteReply{}
	if err := rf.RequestVote(&RequestVoteArgs{Term: 5, CandidateID: 2}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.VoteGranted || reply.Term != 5 {
		t.Fatalf("second candidate same term: granted=%v term=%d, want false/5", reply.VoteGranted, reply.Term)
	}

	// 同一个 candidate 重发应幂等返回 true。
	reply = RequestVoteReply{}
	if err := rf.RequestVote(&RequestVoteArgs{Term: 5, CandidateID: 1}, &reply); err != nil {
		t.Fatal(err)
	}
	if !reply.VoteGranted {
		t.Fatalf("retry from same candidate should still be granted")
	}

	// 低 term 直接拒绝。
	reply = RequestVoteReply{}
	if err := rf.RequestVote(&RequestVoteArgs{Term: 4, CandidateID: 3}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.VoteGranted || reply.Term != 5 {
		t.Fatalf("lower term: granted=%v term=%d, want false/5", reply.VoteGranted, reply.Term)
	}
}

func TestLeaderStepsDownOnHigherTerm(t *testing.T) {
	t.Run("RequestVote", func(t *testing.T) {
		nodes := newCluster(t, 3)
		leaderIdx, term := waitForLeader(t, nodes)
		leader := nodes[leaderIdx]

		var reply RequestVoteReply
		err := leader.RequestVote(&RequestVoteArgs{Term: term + 1, CandidateID: (leaderIdx + 1) % 3}, &reply)
		if err != nil {
			t.Fatal(err)
		}
		if reply.Term != term+1 || !reply.VoteGranted {
			t.Fatalf("reply term=%d granted=%v, want %d/true", reply.Term, reply.VoteGranted, term+1)
		}
		if gotTerm, isLeader := leader.GetState(); gotTerm != term+1 || isLeader {
			t.Fatalf("leader state=(%d,%v), want (%d,false)", gotTerm, isLeader, term+1)
		}
	})

	t.Run("AppendEntries", func(t *testing.T) {
		nodes := newCluster(t, 3)
		leaderIdx, term := waitForLeader(t, nodes)
		leader := nodes[leaderIdx]

		var reply AppendEntriesReply
		err := leader.AppendEntries(&AppendEntriesArgs{Term: term + 1, LeaderID: (leaderIdx + 1) % 3}, &reply)
		if err != nil {
			t.Fatal(err)
		}
		if reply.Term != term+1 || !reply.Success {
			t.Fatalf("reply term=%d success=%v, want %d/true", reply.Term, reply.Success, term+1)
		}
		if gotTerm, isLeader := leader.GetState(); gotTerm != term+1 || isLeader {
			t.Fatalf("leader state=(%d,%v), want (%d,false)", gotTerm, isLeader, term+1)
		}
	})
}

func TestHeartbeatPreventsElection(t *testing.T) {
	nodes := newCluster(t, 3)
	leaderIdx, term := waitForLeader(t, nodes)

	// 超过最大选举超时（450+300ms），期间 leader 持续发心跳。
	time.Sleep(1000 * time.Millisecond)

	gotLeader, gotTerm := waitForLeader(t, nodes)
	if gotLeader != leaderIdx || gotTerm != term {
		t.Fatalf("after heartbeats leader=(%d,%d), want (%d,%d)", gotLeader, gotTerm, leaderIdx, term)
	}
}
