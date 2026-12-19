package kv

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type Clerk struct {
	server string
	hc     *http.Client
}

func MakeClerk(server string) *Clerk {
	return &Clerk{
		server: strings.TrimRight(server, "/"),
		// 每次尝试都要有超时，否则对端卡死时重试循环永远进不去。
		hc: &http.Client{Timeout: time.Second},
	}
}

// call 把 req 以 JSON POST 到 server+path，并把响应 JSON 解到 reply。
// 返回非 nil 只代表本次请求结果未知（网络错误/超时/非 200/响应无法解析），
// 调用方可以安全重试；业务结果（OK / ErrNoKey / ErrVersion）在 reply 里，
// 不算 error，不要重试。
func (ck *Clerk) call(path string, req, reply any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	httpReq, err := http.NewRequest(http.MethodPost, ck.server+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := ck.hc.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("http %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	if err := json.NewDecoder(resp.Body).Decode(reply); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

// Get 在遇到网络错误时无限重试（指数退避，上限 500ms）。
func (ck *Clerk) Get(key string) (string, Tversion, Err) {
	args := GetReq{Key: key}
	delay := 10 * time.Millisecond
	for {
		var reply GetResp
		if err := ck.call("/get", &args, &reply); err == nil {
			return reply.Value, reply.Version, reply.Err
		}
		time.Sleep(delay)
		delay *= 2
		if delay >= 500*time.Millisecond {
			delay = 500 * time.Millisecond
		}
	}
}

// Put 在遇到网络错误时用同样的参数重试。
// 如果第一次 RPC 就收到 ErrVersion，说明这次 Put 肯定没生效，返回 ErrVersion；
// 如果之前发生过传输失败（第一次 RPC 可能已经被服务端执行），重试又收到
// ErrVersion，则无法判断第一次是否成功，返回 ErrMaybe。
func (ck *Clerk) Put(key, value string, version Tversion) Err {
	args := PutReq{Key: key, Value: value, Version: version}
	first := true
	delay := 10 * time.Millisecond
	for {
		var reply PutResp
		if err := ck.call("/put", &args, &reply); err != nil {
			first = false
			time.Sleep(delay)
			delay *= 2
			if delay > 500*time.Millisecond {
				delay = 500 * time.Millisecond
			}
			continue
		}
		switch reply.Err {
		case ErrVersion:
			if first {
				return ErrVersion
			}
			return ErrMaybe
		default:
			return reply.Err
		}
	}
}
