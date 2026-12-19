package kv

import (
	"fmt"
	"sync"
	"testing"
)

func mustGet(t *testing.T, srv *KvServer, key string) GetResp {
	t.Helper()
	var resp GetResp
	srv.Get(&GetReq{Key: key}, &resp)
	return resp
}

func TestGetNoKey(t *testing.T) {
	srv := MakeKvServer()
	if resp := mustGet(t, srv, "a"); resp.Err != ErrNoKey {
		t.Fatalf("want ErrNoKey, got %v", resp.Err)
	}
}

func TestPutCreate(t *testing.T) {
	srv := MakeKvServer()
	var putResp PutResp
	srv.Put(&PutReq{Key: "k1", Value: "v1", Version: 0}, &putResp)
	if putResp.Err != OK {
		t.Fatalf("create put failed, err=%v", putResp.Err)
	}

	resp := mustGet(t, srv, "k1")
	if resp.Err != OK || resp.Value != "v1" || resp.Version != 1 {
		t.Fatalf("want v=v1 ver=1 err=OK, got val=%q ver=%d err=%v",
			resp.Value, resp.Version, resp.Err)
	}
}

func TestPutUpdateVersionMatchMismatch(t *testing.T) {
	srv := MakeKvServer()
	var createResp PutResp
	srv.Put(&PutReq{Key: "k2", Value: "v0", Version: 0}, &createResp)
	if createResp.Err != OK {
		t.Fatalf("create failed, err=%v", createResp.Err)
	}

	// 版本匹配，更新成功，版本+1
	var r1 PutResp
	srv.Put(&PutReq{Key: "k2", Value: "v1", Version: 1}, &r1)
	if r1.Err != OK {
		t.Fatalf("update should succeed, got err=%v", r1.Err)
	}
	g1 := mustGet(t, srv, "k2")
	if g1.Err != OK || g1.Version != 2 || g1.Value != "v1" {
		t.Fatalf("after update want ver=2 val=v1 err=OK, got ver=%d val=%q err=%v",
			g1.Version, g1.Value, g1.Err)
	}

	// 版本不匹配：返回 ErrVersion，且不能改动数据
	var r2 PutResp
	srv.Put(&PutReq{Key: "k2", Value: "bad", Version: 1}, &r2)
	if r2.Err != ErrVersion {
		t.Fatalf("mismatch version want ErrVersion, got %v", r2.Err)
	}
	g2 := mustGet(t, srv, "k2")
	if g2.Err != OK || g2.Version != 2 || g2.Value != "v1" {
		t.Fatalf("failed CAS must not modify state, got ver=%d val=%q err=%v",
			g2.Version, g2.Value, g2.Err)
	}

	// 已存在的 key 传 version=0 也只是版本不匹配，不能覆盖
	var r3 PutResp
	srv.Put(&PutReq{Key: "k2", Value: "zero", Version: 0}, &r3)
	if r3.Err != ErrVersion {
		t.Fatalf("version=0 on existing key want ErrVersion, got %v", r3.Err)
	}
	if g3 := mustGet(t, srv, "k2"); g3.Value != "v1" || g3.Version != 2 {
		t.Fatalf("version=0 Put must not modify existing key, got ver=%d val=%q",
			g3.Version, g3.Value)
	}
}

func TestPutNonZeroVersionOnMissingKey(t *testing.T) {
	srv := MakeKvServer()
	var resp PutResp
	srv.Put(&PutReq{Key: "ghost", Value: "x", Version: 5}, &resp)
	if resp.Err != ErrNoKey {
		t.Fatalf("put non-zero version on missing key want ErrNoKey, got %v", resp.Err)
	}
	if g := mustGet(t, srv, "ghost"); g.Err != ErrNoKey {
		t.Fatalf("failed Put must not create key, got err=%v value=%q", g.Err, g.Value)
	}
}

func TestConcurrentCASOneSuccess(t *testing.T) {
	srv := MakeKvServer()
	// 先初始化 key，version = 1
	var initResp PutResp
	srv.Put(&PutReq{Key: "caskey", Value: "base", Version: 0}, &initResp)
	if initResp.Err != OK {
		t.Fatalf("init put failed, err=%v", initResp.Err)
	}

	const N = 30
	type outcome struct {
		i   int
		err Err
	}
	results := make(chan outcome, N)
	var wg sync.WaitGroup

	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var resp PutResp
			// 全部尝试用 version == 1 CAS 更新，每个 goroutine 写不同的值
			srv.Put(&PutReq{Key: "caskey", Value: fmt.Sprintf("winner-%d", i), Version: 1}, &resp)
			results <- outcome{i: i, err: resp.Err}
		}(i)
	}
	wg.Wait()
	close(results)

	okCount, errVersionCount, winner := 0, 0, -1
	for r := range results {
		switch r.err {
		case OK:
			okCount++
			winner = r.i
		case ErrVersion:
			errVersionCount++
		default:
			t.Fatalf("unexpected Put err: %v", r.err)
		}
	}
	if okCount != 1 || errVersionCount != N-1 {
		t.Fatalf("concurrent CAS race: want 1 OK and %d ErrVersion, got OK=%d ErrVersion=%d",
			N-1, okCount, errVersionCount)
	}

	// 最终版本是 2，且值必须来自唯一成功的那次 CAS
	g := mustGet(t, srv, "caskey")
	if g.Err != OK || g.Version != 2 || g.Value != fmt.Sprintf("winner-%d", winner) {
		t.Fatalf("want ver=2 val=winner-%d err=OK, got ver=%d val=%q err=%v",
			winner, g.Version, g.Value, g.Err)
	}
}
