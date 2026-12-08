package main

import (
	"github.com/bugsnag/bugsnag-go"
	"github.com/spf13/viper"
	"kassette.ai/kassette-server/backendconfig"
	"kassette.ai/kassette-server/gateway"
	jobsdb "kassette.ai/kassette-server/jobs"
	"kassette.ai/kassette-server/processor"
	"kassette.ai/kassette-server/router"
	"kassette.ai/kassette-server/utils/logger"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

var (
	gwDBRetention     time.Duration
	routerDBRetention time.Duration

	enabledDestinations []backendconfig.DestinationT

	rawDataDestinations []string
)

func loadConfig() {
	gwDBRetention = viper.GetDuration("gwDBRetention") * time.Hour
	routerDBRetention = viper.GetDuration("routerDBRetention")
}

func main() {
	viper.SetConfigFile("config.yaml")
	viper.SetConfigType("yaml")

	// Load configuration from environment variables
	viper.AutomaticEnv()
	err := viper.ReadInConfig()

	if err != nil {
		log.Println(err)
		return
	}

	logger.Info("Starting Kassette Server")
	bugsnag.Configure(bugsnag.Configuration{
		// Your BugSnag project API key, required unless set as environment
		// variable $BUGSNAG_API_KEY
		APIKey: viper.GetString("bugsnag.apiKey"),
		// The development stage of your application build, like "alpha" or
		// "production"
		ReleaseStage: viper.GetString("bugsnag.stage"),
		// The import paths for the Go packages containing your source files
		ProjectPackages: []string{"main", "kassette.ai/kassette-server"},
		// more configuration options
	})

	var gatewayDB jobsdb.HandleT
	var routerDB jobsdb.HandleT
	var batchRouterDB jobsdb.HandleT
	var configDB backendconfig.HandleT
	var gateway gateway.HandleT
	var processor processor.HandleT
	var router router.HandleT

	configDB.Init()

	gatewayDB.Setup(false, "gw", 0, false, true)
	routerDB.Setup(false, "rt", routerDBRetention, false, true)
	batchRouterDB.Setup(false, "batch_rt", routerDBRetention, false, true)

	// Recover any jobs that were left executing when a previous process exited
	// BEFORE any processor/router worker starts claiming. A job left executing
	// is turned back into a retryable state (or aborted if it already used up
	// its attempts), so it cannot hang forever.
	gatewayDB.RecoverExecutingJobs()
	routerDB.RecoverExecutingJobs()
	batchRouterDB.RecoverExecutingJobs()

	processor.Setup(&gatewayDB, &routerDB, &batchRouterDB)
	router.Setup(&routerDB, &configDB)
	gateway.Setup(&gatewayDB, &routerDB, &configDB)

	// Reclaim jobs whose executing lease expires while the process is running
	// (e.g. a worker panicked or blocked). This bounds the time a job can
	// remain executing to ExecutingLeaseTimeout.
	gatewayDB.StartExecutingJobReaper(0)
	routerDB.StartExecutingJobReaper(0)
	batchRouterDB.StartExecutingJobReaper(0)

	// Graceful shutdown: stop claiming new work, flush pending terminal
	// statuses, then stop the lease reapers. Confirmed jobs are never
	// dropped: the gateway only acknowledges a write once it is committed.
	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, os.Interrupt, syscall.SIGTERM)
	sig := <-shutdown
	logger.Info("Shutting down Kassette Server: " + sig.String())

	gateway.Stop()
	processor.Stop()
	router.Stop()

	gatewayDB.StopExecutingJobReaper()
	routerDB.StopExecutingJobReaper()
	batchRouterDB.StopExecutingJobReaper()
}
