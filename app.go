package swift

import (
	"database/sql"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/pengzj/swift/connector/option"
	"github.com/pengzj/swift/db"
	"github.com/pengzj/swift/hub"
	"github.com/pengzj/swift/rpc"
	"github.com/pengzj/swift/server"
)

type EnumState uint8

const (
	STATE_INITED  EnumState = iota // app has inited
	STATE_START                    // app start
	STATE_STARTED                  // app has started
	START_STOPED                   // app has stoped
)

// ShutdownBudget is the hard upper bound on the whole shutdown sequence.
// The contract requires the process to exit within 3 seconds; session
// draining itself is separately bounded by hub.DrainTimeout (2 seconds).
const ShutdownBudget = 3 * time.Second

type Application struct {
	state            EnumState
	configPath       string
	logPath          string
	connectorOptions map[string]*option.ConnectorOption
	server           *server.Server

	stopOnce sync.Once
}

func (app *Application) SetConfigPath(path string) {
	app.configPath = path
}

func (app *Application) SetLogPath(path string) {
	app.logPath = path
}

func (app *Application) IsMaster() bool {
	return app.server.Type == SERVER_MASTER
}

func (app *Application) getServerType() string {
	return app.server.Type
}

// Run initialises and starts the server, then blocks until a stop signal
// arrives. Shutdown is bounded by ShutdownBudget.
func (app *Application) Run() {
	app.init()
	app.startServers()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	app.Shutdown()
}

// Shutdown runs the ordered, bounded shutdown sequence exactly once and
// exits the process within ShutdownBudget, even if a component hangs.
func (app *Application) Shutdown() {
	app.stopOnce.Do(func() {
		done := make(chan struct{})
		go func() {
			defer close(done)
			if app.server != nil {
				app.server.Stop()
			}
		}()

		select {
		case <-done:
		case <-time.After(ShutdownBudget):
		}
	})
	os.Exit(0)
}

func (app *Application) RegisterBeforeHandler(handler func(*hub.Session, string) error) {
	hub.RegisterBeforeHandler(handler)
}

func (app *Application) HandleFunc(name string, handler func(*hub.Session, []byte) []byte) {
	hub.HandleFunc(name, handler)
}

func (app *Application) RegisterHandler(name string) {
	hub.RegisterHandle(name)
}

func (app *Application) Route(serverType string, handler func(session *hub.Session) string) {
	hub.Route(serverType, handler)
}

func (app *Application) RegisterDB(name, dbType, dsn string) {
	db.Register(name, dbType, dsn)
}

func (app *Application) RegisterRPC(handler func()) {
	rpc.RegisterRPC(handler)
}

func (app *Application) GetDB(name string) *sql.DB {
	return db.Get(name)
}

var std *Application

func CreateApp() *Application {
	std = &Application{
		connectorOptions: map[string]*option.ConnectorOption{},
	}
	return std
}

func GetApp() *Application {
	return std
}
