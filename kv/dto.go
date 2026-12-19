package kv

const (
	OK         = "OK"
	ErrNoKey   = "ErrNoKey"
	ErrVersion = "ErrVersion"

	ErrMaybe = "ErrMaybe"
)

type Err string
type Tversion uint64

type GetReq struct {
	Key string `json:"key"`
}
type GetResp struct {
	Value   string   `json:"value"`
	Version Tversion `json:"version"`
	Err     Err      `json:"err"`
}
type PutReq struct {
	Key     string   `json:"key"`
	Value   string   `json:"value"`
	Version Tversion `json:"version"`
}
type PutResp struct {
	Err Err `json:"err"`
}
