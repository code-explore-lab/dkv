package main

import (
	"dkv/kv"
	"log"
	"net/http"
)

func main() {
	srv := kv.MakeKvServer()
	log.Fatal(http.ListenAndServe("127.0.0.1:9090", srv.Handler()))
}
