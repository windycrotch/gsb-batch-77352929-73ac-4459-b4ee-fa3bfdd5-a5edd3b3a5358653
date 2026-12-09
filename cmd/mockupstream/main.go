// Command mockupstream 是一个假的 OpenAI 兼容服务，用于本地联调与冒烟测试。
//
// 用法：mockupstream -addr :8799 -mode ok|stream|cut|cutreset|500
// 它不调用任何真实模型，只按 OpenAI 协议返回固定内容，适合验证路由与用量统计。
//
// 断流脚本（用于流式中断验收）：
//   - -mode cut：每个流式请求在发出 5 个内容帧 + 最后一帧 usage 后优雅关流
//     （不发 [DONE]，客户端读到 EOF），模拟「上游发出若干帧后断流」；
//   - -mode cutreset：同上，但通过 Hijack 直接关闭 TCP 连接（连接重置）；
//   - -mode stream（或 ok）下，客户端仍可逐请求用请求头 X-Mock-Cut 控制：
//     "1" = 该请求优雅断流，"reset" = 重置断流；不带该头则完整返回 [DONE]。
//     这样可用一个 mock 实例复现「50 并发中 20 个断流」的混合批次。
package main

import (
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"time"
)

func main() {
	addr := flag.String("addr", ":8799", "listen address")
	mode := flag.String("mode", "ok", "ok | stream | cut | cutreset | 500")
	flag.Parse()

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, r *http.Request) {
		if *mode == "500" {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"boom"}`))
			return
		}
		writeJSON(w, map[string]any{
			"object": "list",
			"data": []any{
				map[string]any{"id": "mock-model", "object": "model", "owned_by": "mock", "context_length": 131072},
				map[string]any{"id": "mock-extra", "object": "model", "owned_by": "mock", "context_length": 262144, "is_free": true},
			},
		})
	})
	mux.HandleFunc("/v1/users/me/balance", func(w http.ResponseWriter, r *http.Request) {
		// Moonshot 风格余额：模拟"全赠送额度"（券余额>0、现金=0 → 免费额度）
		writeJSON(w, map[string]any{
			"code": 0,
			"data": map[string]any{
				"available_balance": 14.99736,
				"voucher_balance":   14.99736,
				"cash_balance":      0,
			},
			"scode":  "0x0",
			"status": true,
		})
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		model, _ := req["model"].(string)
		stream, _ := req["stream"].(bool)

		if *mode == "500" {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"message":"mock upstream failure"}}`))
			return
		}
		if stream {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fl := w.(http.Flusher)
			writeChunk := func(v map[string]any) {
				b, _ := json.Marshal(v)
				_, _ = w.Write([]byte("data: " + string(b) + "\n\n"))
				fl.Flush()
			}
			// 若干内容帧。
			for _, word := range []string{"你", "好", "，", "世", "界"} {
				writeChunk(map[string]any{
					"choices": []any{map[string]any{
						"delta": map[string]any{"content": word},
					}},
				})
				time.Sleep(30 * time.Millisecond)
			}
			// 最后一帧携带 usage：断流前已收到，网关应按此结算而非记零。
			writeChunk(map[string]any{
				"choices": []any{},
				"usage":   map[string]any{"prompt_tokens": 9, "completion_tokens": 5, "total_tokens": 14},
			})

			// 断流判定：模式级 cut/cutreset，或逐请求 X-Mock-Cut 头。
			cutByHeader := r.Header.Get("X-Mock-Cut")
			cut := *mode == "cut" || *mode == "cutreset" || cutByHeader != ""
			reset := *mode == "cutreset" || cutByHeader == "reset"
			if cut {
				if reset {
					// 模拟连接被重置：Hijack 后直接关闭底层 TCP。
					if hj, ok := w.(http.Hijacker); ok {
						if conn, _, err := hj.Hijack(); err == nil {
							_ = conn.Close()
						}
					}
					return
				}
				// 优雅断流：handler 返回，客户端读到 EOF 且无 [DONE]。
				return
			}
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			fl.Flush()
			return
		}
		writeJSON(w, map[string]any{
			"id":      "chatcmpl-mock",
			"object":  "chat.completion",
			"model":   model,
			"created": time.Now().Unix(),
			"choices": []any{map[string]any{
				"index":         0,
				"finish_reason": "stop",
				"message":       map[string]any{"role": "assistant", "content": "你好，世界"},
			}},
			"usage": map[string]any{"prompt_tokens": 9, "completion_tokens": 5, "total_tokens": 14},
		})
	})

	log.Printf("mock upstream listening on %s (mode=%s)", *addr, *mode)
	log.Fatal(http.ListenAndServe(*addr, mux))
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
