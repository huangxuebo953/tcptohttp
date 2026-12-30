package app

import (
	"HttpToTcp/proto"
	"context"
	"encoding/json"
	"strings"
	"sync"
)

const (
	ModeTCP  = "tcp"
	ModeHTTP = "http"
)

type HTTPMessage struct {
	Method string            `json:"method,omitempty"`
	Path   string            `json:"path,omitempty"`
	Query  map[string]string `json:"query,omitempty"`
	Body   string            `json:"body,omitempty"`
}

type HandlerFunc func(ctx context.Context, msg proto.BasisMessage) (content string, ok bool, desc string, err error)

type Route struct {
	Key     string // 显式明文键，如 "tcp:/dealing/inquire"、"http:/access/device/add"
	Mode    string // ModeTCP 或 ModeHTTP
	Handler HandlerFunc
}

type Deps struct {
	Inquire    HandlerFunc
	Recharge   HandlerFunc
	ListDevice HandlerFunc
	AddDevice  HandlerFunc
	DelDevice  HandlerFunc
	ListUser   HandlerFunc
	SaveUser   HandlerFunc
	SaveFace   HandlerFunc
	DelUser    HandlerFunc
}

func DefaultRoutes(deps Deps) []Route {
	return []Route{
		{Key: "http:/dealing/user/inquire", Mode: ModeHTTP, Handler: deps.Inquire},
		{Key: "tcp:/dealing/user/recharge", Mode: ModeTCP, Handler: deps.Recharge},
		{Key: "http:/access/device/list", Mode: ModeHTTP, Handler: deps.ListDevice},
		{Key: "http:/access/device/add", Mode: ModeHTTP, Handler: deps.AddDevice},
		{Key: "http:/access/device/del", Mode: ModeHTTP, Handler: deps.DelDevice},
		{Key: "http:/access/user/list", Mode: ModeHTTP, Handler: deps.ListUser},
		{Key: "http:/access/user/save", Mode: ModeHTTP, Handler: deps.SaveUser},
		{Key: "http:/access/user/del", Mode: ModeHTTP, Handler: deps.DelUser},
		{Key: "http:/access/face/save", Mode: ModeHTTP, Handler: deps.SaveFace},
	}
}

type Router struct {
	mu    sync.RWMutex
	byKey map[string]Route
}

func NewRouter(routes ...Route) *Router {
	r := &Router{byKey: make(map[string]Route)}
	r.Register(routes...)
	return r
}

func (r *Router) Register(routes ...Route) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, rt := range routes {
		if rt.Key == "" || rt.Mode == "" || rt.Handler == nil {
			continue
		}
		r.byKey[rt.Key] = rt
	}
}

type httpForwardArgs struct {
	Method string `json:"method"`
	Path   string `json:"path"`
}

func resolveKey(msg proto.BasisMessage) string { // 路由匹配
	desc := strings.TrimSpace(msg.Describe)
	if msg.Type == 201 || desc == "充值" {
		return "tcp:/dealing/user/recharge"
	}
	if msg.Type == 202 {
		return "tcp:/dealing/user/deduct"
	}

	if desc == "http" || msg.Type == 300 {
		var args httpForwardArgs
		if err := json.Unmarshal([]byte(msg.Content), &args); err == nil && args.Path != "" {
			return "http:" + args.Path
		}
	}

	if strings.HasPrefix(desc, "tcp:") || strings.HasPrefix(desc, "http:") {
		return desc
	}
	return ""
}

func (r *Router) Dispatch(ctx context.Context, msg proto.BasisMessage) (reply proto.BasisMessage, matched bool) {
	reply = proto.BasisMessage{
		ReqID: msg.ReqID,
		Type:  msg.Type,
	}

	key := resolveKey(msg)
	if key == "" {
		return reply, false
	}

	r.mu.RLock()
	rt, exists := r.byKey[key]
	r.mu.RUnlock()
	if !exists {
		return reply, false
	}

	content, ok, desc, err := rt.Handler(ctx, msg)
	if err != nil {
		reply.Success = false
		reply.Describe = err.Error()
		reply.Content = content
		return reply, true
	}

	reply.Success = ok
	reply.Content = content
	if ok {
		reply.Describe = rt.Mode
	} else {
		reply.Describe = desc
	}
	return reply, true
}
