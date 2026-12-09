package cmd

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"forgeturl-server/pkg/middleware"
	"forgeturl-server/route"

	"github.com/gin-contrib/cors"
	"github.com/gin-gonic/gin"
	"github.com/sunmi-OS/gocore-contrib/smartgzip"
	"github.com/sunmi-OS/gocore/v2/conf/viper"
	"github.com/sunmi-OS/gocore/v2/glog"
	"github.com/sunmi-OS/gocore/v2/utils"
	"github.com/urfave/cli/v2"
)

var Api = &cli.Command{
	Name:    "api",
	Aliases: []string{"a"},
	Usage:   "api start",
	Subcommands: []*cli.Command{
		{
			Name:   "start",
			Usage:  "开启运行api服务",
			Action: RunApi,
		},
	},
}

func RunApi(c *cli.Context) error {
	// 初始化配置
	initConf()
	initDB()
	initCache()
	initLog()
	initClient()

	newG := middleware.NewGin()
	//gs := api.NewGinServer(
	//	api.WithServerDebug(!utils.IsRelease()),
	//	api.WithServerHost(viper.C.GetString("network.ApiServiceHost")),
	//	api.WithServerPort(viper.C.GetInt("network.ApiServicePort")),
	//	api.WithServerTimeout(time.Minute*5),
	//	api.WithOpenTrace(false),
	//)
	//gin.DefaultWriter = middleware.NewGlogWriterDebug()
	//gin.DefaultErrorWriter = middleware.NewGlogWriterError()

	addMiddlewares(newG)

	// init route
	route.Routes(newG)
	address := viper.C.GetString("network.ApiServiceHost") + ":" + viper.C.GetString("network.ApiServicePort")

	// Plain net/http server with signal-driven graceful shutdown. This keeps
	// the entrypoint compilable on every platform (the previous endless
	// dependency referenced Unix-only syscalls and broke Windows builds/tests)
	// while preserving the container behavior: SIGTERM/SIGINT stops accepting
	// new connections and drains in-flight requests before exit.
	srv := &http.Server{
		Addr:              address,
		Handler:           newG,
		ReadHeaderTimeout: 10 * time.Second,
	}
	serverErr := make(chan error, 1)
	go func() {
		glog.InfoF("api server listening on %s", address)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)
	select {
	case err := <-serverErr:
		return err
	case <-quit:
		glog.InfoF("api server received shutdown signal, draining")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			glog.ErrorF("graceful shutdown failed: %v", err)
			return err
		}
		glog.InfoF("api server stopped")
	}
	return nil
}

func addMiddlewares(g *gin.Engine) {
	g.Use(middleware.IgnoreNotExistPath())
	g.Use(middleware.MustLocalIp())

	// logging
	g.Use(middleware.ServerLogging(
		middleware.WithSlowThreshold(10000),
		middleware.WithHideReqBodyLogsPath(map[string]bool{
			"/dumplinks/exportBookmarks": true,
		}, true),
	))

	// cors - 自定义配置以支持 withCredentials
	var allowOrigins []string
	switch utils.GetRunTime() {
	case utils.LocalEnv:
		allowOrigins = []string{"http://127.0.0.1:3000", "http://localhost:3000", "http://127.0.0.1", "http://localhost"}
	case utils.TestEnv:
		allowOrigins = []string{"https://test-api.brightguo.com"}
	case utils.ReleaseEnv:
		allowOrigins = []string{"https://api.brightguo.com", "https://forgeturl.com", "https://forgeturl.brightguo.com"}
	default:
		allowOrigins = []string{"http://127.0.0.1:3000", "http://localhost:3000", "http://127.0.0.1", "http://localhost"}
	}
	corsConfig := cors.Config{
		AllowOrigins:     allowOrigins,
		AllowMethods:     []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
		AllowHeaders:     []string{"Origin", "Content-Type", "Accept", "Authorization", "X-Token", "X-Forget-Cookie"},
		ExposeHeaders:    []string{"Content-Length", "X-Token", "X-Forget-Cookie"},
		AllowCredentials: true,
		MaxAge:           12 * time.Hour,
	}
	g.Use(cors.New(corsConfig))

	// gzip
	g.Use(smartgzip.GzipOnly(
		"/space/getPage",
		"/space/getMySpace",
	))
}
