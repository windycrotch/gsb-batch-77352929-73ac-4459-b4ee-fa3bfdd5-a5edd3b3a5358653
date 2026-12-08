package lotou_test

import (
	"fmt"
	"os"

	"github.com/sydnash/lotou"
	"github.com/sydnash/lotou/conf"
	"github.com/sydnash/lotou/core"
	"github.com/sydnash/lotou/log"
	"testing"
)

func (g *Game) OnMainLoop(dt int) {
	log.Info("OnMainLoop %d", dt)
	if g.remoteId != 0 {
		go func() {
			log.Info("send remoteId: %v", g.remoteId)
			g.RawSend(g.remoteId, core.MSG_TYPE_NORMAL, "testNormal", 1, 2, 3, 4, "are you ok?")

			t := func(timeout bool, data string) {
				fmt.Println("request respond ", timeout, data)
			}
			g.Request(g.remoteId, core.MSG_ENC_TYPE_GO, 10, t, "testRequest", "hello")

			fmt.Println(g.Call(g.remoteId, core.MSG_ENC_TYPE_GO, "testCall", "hello"))
		}()
	}
}

func (g *Game) OnCloseNotify() {
	log.Info("recieve close notify")
	g.SendClose(g.Id, true)
}

// TestSlaveManual is the original end-to-end slave process demo; lotou.Start
// blocks until a signal. Skipped by default; set LOTOU_RUN_MANUAL=1 to run it
// together with a manual master on 127.0.0.1:4000.
func TestSlaveManual(t *testing.T) {
	if os.Getenv("LOTOU_RUN_MANUAL") == "" {
		t.Skip("manual long-running lotou slave demo; set LOTOU_RUN_MANUAL=1 to run")
	}
	conf.CoreIsStandalone = false
	conf.CoreIsMaster = false

	game := &Game{core.NewSkeleton(1000), 0}
	lotou.Start(nil, &core.ModuleParam{
		N: "game2",
		M: game,
		L: 0,
	})
}
