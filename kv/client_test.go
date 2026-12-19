package kv

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestClerkHTTPRoundTrip(t *testing.T) {
	ts := httptest.NewServer(MakeKvServer().Handler())
	defer ts.Close()
	ck := MakeClerk(ts.URL)

	if _, _, e := ck.Get("k"); e != ErrNoKey {
		t.Fatalf("get missing: want ErrNoKey, got %v", e)
	}
	if e := ck.Put("k", "v1", 0); e != OK {
		t.Fatalf("create put: want OK, got %v", e)
	}
	val, ver, e := ck.Get("k")
	if e != OK || val != "v1" || ver != 1 {
		t.Fatalf("get after create: got val=%q ver=%d err=%v", val, ver, e)
	}
	if e := ck.Put("k", "v2", 1); e != OK {
		t.Fatalf("update put: want OK, got %v", e)
	}
	val, ver, e = ck.Get("k")
	if e != OK || val != "v2" || ver != 2 {
		t.Fatalf("get after update: got val=%q ver=%d err=%v", val, ver, e)
	}
	if e := ck.Put("k", "bad", 1); e != ErrVersion {
		t.Fatalf("stale version: want ErrVersion, got %v", e)
	}
	if val, ver, _ := ck.Get("k"); val != "v2" || ver != 2 {
		t.Fatalf("failed CAS changed state: got val=%q ver=%d", val, ver)
	}
}

func TestClerkGetRetriesTransientHTTPError(t *testing.T) {
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		var req GetReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(GetResp{Value: "v", Version: 7, Err: OK})
	}))
	defer ts.Close()
	ck := MakeClerk(ts.URL)

	val, ver, e := ck.Get("k")
	if e != OK || val != "v" || ver != 7 {
		t.Fatalf("got val=%q ver=%d err=%v", val, ver, e)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("want 2 calls (1 failure + 1 success), got %d", got)
	}
}

func TestClerkPutErrMaybeAfterTransportFailure(t *testing.T) {
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			http.Error(w, "response lost", http.StatusInternalServerError)
			return
		}
		// 重试时返回 ErrVersion：第一次请求可能已经生效了。
		_ = json.NewEncoder(w).Encode(PutResp{Err: ErrVersion})
	}))
	defer ts.Close()
	ck := MakeClerk(ts.URL)

	if got := ck.Put("k", "v", 1); got != ErrMaybe {
		t.Fatalf("want ErrMaybe, got %v", got)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("want 2 calls, got %d", got)
	}
}
