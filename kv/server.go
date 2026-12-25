package kv

import (
	"encoding/json"
	"net/http"
	"sync"
)

type entry struct {
	value   string
	version Tversion
}
type KvServer struct {
	mu sync.Mutex
	kv map[string]entry
}

func MakeKvServer() *KvServer {
	kv := &KvServer{
		kv: make(map[string]entry, 0),
	}
	return kv
}
func (kv *KvServer) Get(req *GetReq, reply *GetResp) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	e, ok := kv.kv[req.Key]
	if !ok {
		reply.Err = ErrNoKey
		return
	}
	reply.Value = e.value
	reply.Version = e.version
	reply.Err = OK
}
func (kv *KvServer) Put(req *PutReq, reply *PutResp) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	e, ok := kv.kv[req.Key]
	if !ok {
		if req.Version == 0 { // initialize
			kv.kv[req.Key] = entry{
				value:   req.Value,
				version: 1,
			}
			reply.Err = OK
		} else {
			reply.Err = ErrNoKey
		}
		return
	}
	if e.version == req.Version {
		kv.kv[req.Key] = entry{
			value:   req.Value,
			version: e.version + 1,
		}
		reply.Err = OK
	} else {
		reply.Err = ErrVersion
	}
}

//	type Handler interface {
//		ServeHTTP(ResponseWriter, *Request)
//	}
func (kv *KvServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /get", func(w http.ResponseWriter, r *http.Request) {
		var req GetReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
			return
		}
		var resp GetResp
		kv.Get(&req, &resp)
		writeJSON(w, resp)
	})
	mux.HandleFunc("POST /put", func(w http.ResponseWriter, r *http.Request) {
		var req PutReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
			return
		}
		var resp PutResp
		kv.Put(&req, &resp)
		writeJSON(w, resp)
	})
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(v)
}
