// Command verifyrunner is a Windows-local end-to-end verification entrypoint.
//
// The shipped cmd/api.go starts the service through github.com/fvbock/endless,
// which only compiles on Unix (it references SIGUSR1/SIGTSTP/SysKill). On a
// Windows verification host this small runner wires the exact same production
// pieces -- config, dal.Init (MySQL + Redis token store), connector providers,
// middleware and route.Routes -- using net/http instead of endless, so the
// real HTTP stack can be exercised against a self-provisioned local MySQL and
// Redis. It is not part of the shipped server entrypoint (the Docker/Linux
// build uses main.go -> cmd.Api unchanged).
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"forgeturl-server/conf"
	"forgeturl-server/dal"
	connector_provider "forgeturl-server/pkg/connector-provider"
	"forgeturl-server/pkg/middleware"
	"forgeturl-server/route"

	"github.com/gin-gonic/gin"
	"github.com/sunmi-OS/gocore/v2/conf/nacos"
	"github.com/sunmi-OS/gocore/v2/conf/viper"
	"github.com/sunmi-OS/gocore/v2/glog/zap"
)

func main() {
	// Run with cwd=app so the relative conf/local.toml path resolves.
	os.Setenv("RUN_TIME", "local")
	if os.Getenv("GIN_MODE") == "" {
		gin.SetMode(gin.ReleaseMode)
	}

	nacos.SetLocalConfigFile("conf/local.toml")
	vt := nacos.GetViper()
	vt.SetBaseConfig(conf.BaseConfig)
	vt.SetDataIds(conf.ProjectName, "config", "mysql", "redis", "rocketmq")
	vt.NacosToViper()
	zap.SetLogLevel(viper.GetEnvConfig("base.logLevel").String())

	if err := dal.Init(); err != nil {
		log.Fatalf("dal.Init failed: %v", err)
	}
	connector_provider.Init()

	g := middleware.NewGin()
	g.Use(middleware.IgnoreNotExistPath())
	g.Use(middleware.MustLocalIp())
	route.Routes(g)

	host := viper.C.GetString("network.ApiServiceHost")
	port := viper.C.GetString("network.ApiServicePort")
	addr := host + ":" + port
	srv := &http.Server{Addr: addr, Handler: g, ReadHeaderTimeout: 10 * time.Second}

	go func() {
		log.Printf("verifyrunner listening on http://%s", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	log.Println("verifyrunner stopped")
}
