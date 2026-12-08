package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/util/exerrors"
	"go.mau.fi/util/exsync"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	waTypes "go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-meta/pkg/dualchannel"
	"go.mau.fi/mautrix-meta/pkg/messagix"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/mautrix-meta/pkg/metaid"
)

type MetaClient struct {
	Main      *MetaConnector
	Client    *messagix.Client
	LoginMeta *metaid.UserLoginMetadata
	UserLogin *bridgev2.UserLogin
	Ghost     *bridgev2.Ghost

	stopHandlingTables   atomic.Pointer[context.CancelFunc]
	initialTable         atomic.Pointer[table.LSTable]
	initialTableHandled  atomic.Bool
	unhandledTables      atomic.Int32
	parsedTables         []*parsedTable
	parsedTablesLock     sync.Mutex
	parsedTablesWake     chan struct{}
	tableLoopLock        sync.Mutex
	backfillCollectors   map[int64]*BackfillCollector
	historyReadStates    *exsync.Map[int64, historyReadState]
	communitySync        map[int64]communitySyncState
	communitySyncLock    sync.Mutex
	communityStaleLock   exsync.KeyedMutex[int64]
	backfillLock         sync.Mutex
	mediaRefreshLock     exsync.KeyedMutex[int64]
	connectLock          sync.Mutex
	pushRegistrationLock sync.Mutex
	stopConnectAttempt   atomic.Pointer[context.CancelFunc]
	permanentErrored     atomic.Bool
	reconnecting         atomic.Bool

	editChannels *exsync.Map[string, chan *FBEditEvent]

	stickerLock          sync.Mutex
	stickerTray          []messagix.StickerPack
	stickerTrayErr       error
	stickerTrayFetchedAt time.Time
	stickerPacks         *exsync.Map[string, cachedStickerPack]
	stickerPackLock      exsync.KeyedMutex[string]

	connectBackgroundEvt           chan connectBackgroundEvent
	connectBackgroundWAOfflineSync *exsync.Event
	connectBackgroundWAEventCount  atomic.Uint32

	stopPeriodicReconnect atomic.Pointer[context.CancelFunc]
	lastFullReconnect     time.Time
	lastError24Reconnect  time.Time
	connectWaiter         *exsync.Event
	e2eeConnectWaiter     *exsync.Event
	firstE2EEConnectDone  bool

	// stateMu guards metaState/waState. The two channel states are merged by
	// FillBridgeState into one account state for the bridge state queue.
	stateMu sync.RWMutex
	// dualCache owns the progress gate and the one-write-per-minute rate
	// limit for the reconnection-state cache (see pkg/dualchannel).
	dualCache *dualchannel.CacheCoordinator
	// e2eeLifeEpoch is bumped on every teardown (disconnect/full reconnect/
	// logout). An in-flight E2EE connect attempt captures the epoch and drops
	// its result if a newer teardown superseded it, so a cancelled reconnect
	// cannot schedule new background work or write stale state.
	e2eeLifeEpoch atomic.Uint64

	E2EEClient            *whatsmeow.Client
	WADevice              *store.Device
	e2eeConnectLock       sync.Mutex
	stopE2EEReconnect     atomic.Pointer[context.CancelFunc]
	e2eeReconnectAttempts atomic.Int32
	e2eeLogoutRetried     atomic.Bool

	metaState status.BridgeState
	waState   status.BridgeState

	waLastPresence waTypes.Presence

	pollSendLock sync.Mutex
	pendingPoll  atomic.Pointer[pendingPollSend]

	pollQueries sync.Map

	requestedThreads    *exsync.Set[int64]
	requestedHybridKeys *exsync.Set[int64]

	historyUploads historyUploadQueue
}

func (m *MetaConnector) getMessagixConfig() *messagix.Config {
	return &messagix.Config{
		ClientSettings:            m.Bridge.GetHTTPClientSettings(),
		LogRedactedLoginResponses: m.Config.LogRedactedLoginResponses,
	}
}

func (m *MetaConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	loginMetadata := login.Metadata.(*metaid.UserLoginMetadata)
	if err := validateNativeSession(loginMetadata.NativeSession); err != nil {
		return err
	}
	if login.Client != nil {
		login.Client.Disconnect()
	}
	c := &MetaClient{
		Main:      m,
		LoginMeta: loginMetadata,
		UserLogin: login,

		parsedTablesWake:    make(chan struct{}, 1),
		backfillCollectors:  make(map[int64]*BackfillCollector),
		historyReadStates:   exsync.NewMap[int64, historyReadState](),
		communitySync:       make(map[int64]communitySyncState),
		requestedThreads:    exsync.NewSet[int64](),
		requestedHybridKeys: exsync.NewSet[int64](),
		stickerPacks:        exsync.NewMap[string, cachedStickerPack](),

		connectBackgroundWAOfflineSync: exsync.NewEvent(),

		connectWaiter:     exsync.NewEvent(),
		e2eeConnectWaiter: exsync.NewEvent(),
	}
	c.editChannels = exsync.NewMap[string, chan *FBEditEvent]()
	c.dualCache = dualchannel.NewCacheCoordinator(
		dualchannel.CacheConfig{
			Enabled:          m.Config.CacheConnectionState,
			MinWriteInterval: time.Minute,
			AccountID:        string(login.ID),
		},
		dualchannel.RealClock{},
		&metaDualCacheStore{db: m.DB},
	)
	login.Client = c
	return nil
}

var (
	_ bridgev2.NetworkAPI      = (*MetaClient)(nil)
	_ status.BridgeStateFiller = (*MetaClient)(nil)
)

func (m *MetaClient) ensureMessagixClient() {
	if m.LoginMeta.Cookies != nil && m.Client == nil {
		m.LoginMeta.Cookies.Platform = m.LoginMeta.Platform
		m.Client = messagix.NewClient(
			m.LoginMeta.Cookies,
			m.UserLogin.Log.With().Str("component", "messagix").Logger(),
			m.Main.getMessagixConfig(),
		)
		m.Client.SetEventHandler(m.handleMetaEvent)
		m.Client.MessengerLite.SetNativeSession(m.LoginMeta.NativeSession)
		if m.Main.Config.ProxyOther && m.Main.Bridge.Config.Proxy.IsConfigured() {
			m.Client.GetHTTP().GetNewProxy = m.Main.Bridge.GetProxy
		}
	}
}

func (m *MetaClient) Connect(ctx context.Context) {
	if !m.connectLock.TryLock() {
		zerolog.Ctx(ctx).Error().Msg("Connect called multiple times in parallel")
		return
	}
	defer m.connectLock.Unlock()
	m.connect(ctx)
}

func (m *MetaClient) connect(ctx context.Context) {
	if m.getMetaState().StateEvent == "" && m.getWAState().StateEvent == "" {
		// Ensure both states start at CONNECTING now.
		connecting := status.BridgeState{StateEvent: status.StateConnecting}
		m.setMetaState(connecting)
		m.setWAState(connecting)
		m.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnecting})
	}
	retryCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if oldCancel := m.stopConnectAttempt.Swap(&cancel); oldCancel != nil {
		(*oldCancel)()
	}
	m.connectWithRetry(retryCtx, ctx, 0)
}

const MaxConnectRetries = 10

func (m *MetaClient) connectWithRetry(retryCtx, ctx context.Context, attempts int) {
	if m.LoginMeta.Platform == types.Instagram {
		m.permanentErrored.Store(true)
		m.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      IGNotSupported,
		})
		return
	}
	if m.LoginMeta.Cookies != nil && m.LoginMeta.Platform.IsMessengerLite() && m.LoginMeta.NativeSession == nil {
		m.permanentErrored.Store(true)
		m.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      MetaNoNativeSession,
		})
		return
	}
	m.ensureMessagixClient()
	cli := m.Client
	if cli == nil {
		m.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      MetaNotLoggedIn,
		})
		return
	}
	if attempts > 0 {
		retryIn := time.Duration(1<<attempts) * time.Second
		zerolog.Ctx(ctx).Debug().Stringer("retry_in", retryIn).Msg("Sleeping before retrying connection")
		select {
		case <-time.After(retryIn):
		case <-retryCtx.Done():
			zerolog.Ctx(ctx).Err(ctx.Err()).Msg("Connection cancelled during sleep")
			return
		}
	} else if state, lastUsed, err := m.Main.DB.GetReconnectionState(ctx, m.UserLogin.ID); err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to get reconnection state")
	} else if state != nil {
		if !m.Main.Config.CacheConnectionState {
			zerolog.Ctx(ctx).Debug().Msg("Not using saved reconnection state as it's disabled in the config")
		} else if err = cli.LoadState(state); err != nil {
			zerolog.Ctx(ctx).Err(err).
				Time("last_used", lastUsed).
				Msg("Failed to load reconnection state")
		} else {
			zerolog.Ctx(ctx).Debug().
				Time("last_used", lastUsed).
				Msg("Reconnecting with cached state")
			m.connectWithCache(ctx)
			return
		}
	} else {
		zerolog.Ctx(ctx).Debug().Msg("No saved reconnection state")
	}
	if !cli.GetHTTP().UpdateProxy(ctx, "connect") {
		m.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateUnknownError,
			Error:      MetaProxyUpdateFail,
		})
		return
	}
	m.initialTableHandled.Store(false)
	m.permanentErrored.Store(false)
	currentUser, initialTable, err := cli.LoadMessagesPage(ctx)
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to load messages page")
		if stopPeriodicReconnect := m.stopPeriodicReconnect.Swap(nil); stopPeriodicReconnect != nil {
			(*stopPeriodicReconnect)()
		}
		if errors.Is(err, httpclient.ErrTokenInvalidated) || errors.Is(err, httpclient.ErrUserIDIsZero) {
			state := status.BridgeState{
				StateEvent: status.StateBadCredentials,
				Error:      MetaCookieRemoved,
			}
			if errors.Is(err, httpclient.ErrTokenInvalidatedRedirect) {
				state.Error = MetaRedirectedToLoginPage
			} else if errors.Is(err, httpclient.ErrUserIDIsZero) {
				state.Error = MetaUserIDIsZero
			}
			m.UserLogin.BridgeState.Send(state)
			m.Client = nil
			m.LoginMeta.Cookies = nil
			err = m.UserLogin.Save(ctx)
			if err != nil {
				zerolog.Ctx(ctx).Err(err).Msg("Failed to save user login after clearing cookies")
			}
		} else if errors.Is(err, httpclient.ErrChallengeRequired) {
			// Note: this is probably exclusive to instagram
			m.permanentErrored.Store(true)
			m.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateBadCredentials,
				Error:      FBChallengeRequired,
				UserAction: status.UserActionRestart,
				Info:       map[string]any{"open_url": httpclient.GetErrorRedirectURL(err)},
			})
		} else if errors.Is(err, httpclient.ErrAccountSuspended) {
			// Note: this is probably exclusive to instagram
			m.permanentErrored.Store(true)
			m.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateBadCredentials,
				Error:      FBAccountSuspended,
				UserAction: status.UserActionRestart,
				Info:       map[string]any{"open_url": httpclient.GetErrorRedirectURL(err)},
			})
		} else if errors.Is(err, httpclient.ErrCheckpointRequired) {
			m.permanentErrored.Store(true)
			m.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateBadCredentials,
				Error:      FBCheckpointRequired,
				UserAction: status.UserActionRestart,
				Info:       map[string]any{"open_url": httpclient.GetErrorRedirectURL(err)},
			})
		} else if errors.Is(err, httpclient.ErrConsentRequired) {
			m.permanentErrored.Store(true)
			m.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateBadCredentials,
				Error:      FBConsentRequired,
				UserAction: status.UserActionRestart,
				Info:       map[string]any{"open_url": httpclient.GetErrorRedirectURL(err)},
			})
		} else if lsErr := (&types.ErrorResponse{}); errors.As(err, &lsErr) {
			stateEvt := status.StateUnknownError
			if lsErr.ErrorCode == 1357053 {
				stateEvt = status.StateBadCredentials
				m.permanentErrored.Store(true)
			} else if attempts < MaxConnectRetries {
				stateEvt = status.StateTransientDisconnect
			}
			m.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: stateEvt,
				Error:      status.BridgeStateErrorCode(fmt.Sprintf("meta-lserror-%d", lsErr.ErrorCode)),
				Message:    "Facebook returned an error while connecting",
				Info:       map[string]any{"go_error": lsErr.Error()},
			})
			if stateEvt == status.StateTransientDisconnect {
				m.connectWithRetry(retryCtx, ctx, attempts+1)
			}
		} else if gqlErr := (&types.GraphQLError{}); errors.As(err, &gqlErr) {
			// TODO determine if this should retry
			m.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateUnknownError,
				Error:      MetaGraphQLError,
				Message:    gqlErr.Message,
			})
		} else if attempts < MaxConnectRetries && !errors.Is(err, httpclient.ErrVersionIDNotFound) {
			m.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateTransientDisconnect,
				Error:      MetaConnectError,
			})
			m.connectWithRetry(retryCtx, ctx, attempts+1)
		} else if m.LoginMeta.Platform.IsMessengerLite() && errors.Is(err, httpclient.ErrPageInternalServerError) {
			m.permanentErrored.Store(true)
			m.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateBadCredentials,
				Error:      MetaInboxLoadFailed,
				Info: map[string]any{
					"go_error": err.Error(),
				},
			})
		} else {
			m.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateUnknownError,
				Error:      MetaConnectError,
				Info: map[string]any{
					"go_error": err.Error(),
				},
			})
		}
		return
	}
	if retryCtx.Err() != nil {
		zerolog.Ctx(ctx).Err(ctx.Err()).Msg("Connection cancelled")
		return
	}
	m.connectWithTable(ctx, initialTable, currentUser)
}

func (m *MetaClient) connectWithTable(ctx context.Context, initialTable *table.LSTable, currentUser types.UserInfo) {
	zerolog.Ctx(ctx).Debug().Msg("Loaded messages page, connecting to MQTT with initial table")
	go m.handleTableLoop(ctx)
	m.permanentErrored.Store(false)

	var err error
	m.Ghost, err = m.Main.Bridge.GetGhostByID(ctx, networkid.UserID(m.UserLogin.ID))
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to get own ghost")
		m.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateUnknownError,
			Error:      MetaConnectError,
		})
		return
	}
	m.UserLogin.RemoteName = currentUser.GetName()
	m.UserLogin.RemoteProfile.Name = currentUser.GetName()
	m.UserLogin.RemoteProfile.Avatar = m.Ghost.AvatarMXC

	m.initialTable.Store(initialTable)

	cli := m.Client
	if cli == nil {
		zerolog.Ctx(ctx).Warn().Msg("Client was disconnected before connecting with initial table")
		return
	}
	err = cli.Connect(ctx)
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to connect")
		m.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateUnknownError,
			Error:      MetaConnectError,
		})
		return
	}
	if m.Client != cli {
		zerolog.Ctx(ctx).Warn().Msg("Client was disconnected while connecting with initial table")
		cli.Disconnect()
		return
	}

	go m.periodicReconnect()
}

func (m *MetaClient) connectWithCache(ctx context.Context) {
	go m.handleTableLoop(ctx)

	m.initialTableHandled.Store(true)
	err := m.Client.Connect(ctx)
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to connect")
		m.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateUnknownError,
			Error:      MetaConnectError,
		})
		return
	}

	go m.periodicReconnect()
}

func (m *MetaClient) periodicReconnect() {
	if m.Main.Config.ForceRefreshIntervalSeconds <= 0 {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if oldCancel := m.stopPeriodicReconnect.Swap(&cancel); oldCancel != nil {
		(*oldCancel)()
	}
	interval := time.Duration(m.Main.Config.ForceRefreshIntervalSeconds) * time.Second
	interval -= rand.N(interval / 10)
	timer := time.NewTimer(interval)
	defer timer.Stop()
	m.UserLogin.Log.Info().Stringer("interval", interval).Msg("Starting periodic reconnect loop")
	for {
		select {
		case <-timer.C:
			m.UserLogin.Log.Info().Msg("Doing periodic reconnect")
			m.FullReconnect()
		case <-ctx.Done():
			return
		}
	}
}

func (m *MetaClient) tryConnectE2EE(fromConnectFailure bool) {
	// Capture the E2EE lifecycle epoch. A teardown (Disconnect/FullReconnect/
	// Logout) bumps e2eeLifeEpoch; if this attempt's result arrives after that,
	// it belongs to a dead generation and must not write state or schedule a
	// new reconnect background loop.
	lifeEpoch := m.e2eeLifeEpoch.Load()
	superseded := func() bool { return m.e2eeLifeEpoch.Load() != lifeEpoch }
	defer func() {
		if v := recover(); v != nil {
			m.UserLogin.Log.Err(exerrors.RecoverToError(v)).
				Bytes(zerolog.ErrorStackFieldName, debug.Stack()).
				Msg("Panic in e2ee connector")
			if superseded() {
				m.UserLogin.Log.Debug().Msg("Dropping panic from superseded e2ee connect attempt")
				return
			}
			wa := status.BridgeState{
				StateEvent: status.StateUnknownError,
				Error:      WAConnectError,
				Info: map[string]any{
					"go_error": fmt.Sprintf("panic: %v", v),
				},
			}
			m.setWAState(wa)
			m.sendBridgeState(wa)
			m.scheduleE2EEReconnect()
		}
	}()
	err := m.connectE2EE()
	if superseded() {
		m.UserLogin.Log.Debug().Msg("E2EE connect attempt superseded by disconnect/reconnect, dropping result")
		return
	}
	if err != nil {
		if wa := m.getWAState(); wa.StateEvent != status.StateBadCredentials && wa.StateEvent != status.StateUnknownError {
			wa := status.BridgeState{
				StateEvent: status.StateUnknownError,
				Error:      WAConnectError,
				Info: map[string]any{
					"go_error": err.Error(),
				},
			}
			m.setWAState(wa)
			m.sendBridgeState(wa)
		}
		if fromConnectFailure {
			m.UserLogin.Log.Err(err).Msg("Failed to connect to e2ee after 415 error")
		} else {
			m.UserLogin.Log.Err(err).Msg("Failed to connect to e2ee")
		}
		if errors.Is(err, messagix.ErrICDCUnauthorized) {
			if !m.permanentErrored.Load() && m.canReconnect() {
				m.UserLogin.Log.Debug().Msg("Doing full reconnect after e2ee device registration was unauthorized")
				go m.FullReconnect()
			}
			return
		}
		m.scheduleE2EEReconnect()
	}
}

func (m *MetaClient) scheduleE2EEReconnect() {
	attempts := m.e2eeReconnectAttempts.Add(1)
	backoff := min(time.Duration(1<<min(attempts, 10))*time.Second, messagix.MaxConnectBackoff)
	backoff = backoff/2 + rand.N(backoff/2)
	ctx, cancel := context.WithCancel(context.Background())
	if oldCancel := m.stopE2EEReconnect.Swap(&cancel); oldCancel != nil {
		(*oldCancel)()
	}
	m.UserLogin.Log.Debug().Stringer("reconnect_in", backoff).Msg("Scheduling e2ee reconnect")
	go func() {
		defer cancel()
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		if m.stopE2EEReconnect.CompareAndSwap(&cancel, nil) && m.Client != nil && m.getWAState().StateEvent == status.StateUnknownError {
			m.reconnectE2EE()
		}
	}()
}

func (m *MetaClient) reconnectE2EE() {
	m.UserLogin.Log.Debug().Msg("Reconnecting e2ee client after error")
	m.e2eeConnectWaiter.Clear()
	m.e2eeConnectLock.Lock()
	if cli := m.E2EEClient; cli != nil {
		cli.Disconnect()
		m.E2EEClient = nil
	}
	// The store may have deleted the device, so load it again by ID
	m.WADevice = nil
	m.e2eeConnectLock.Unlock()
	m.tryConnectE2EE(false)
}

func (m *MetaClient) connectE2EE() error {
	m.e2eeConnectLock.Lock()
	defer m.e2eeConnectLock.Unlock()
	if m.E2EEClient != nil {
		return fmt.Errorf("already connected to e2ee")
	}
	log := m.UserLogin.Log.With().Str("component", "e2ee").Logger()
	ctx := log.WithContext(m.Main.Bridge.BackgroundCtx)
	var err error
	if m.WADevice == nil && m.LoginMeta.WADeviceID != 0 {
		m.WADevice, err = m.Main.DeviceStore.GetDevice(ctx, waTypes.JID{User: string(m.UserLogin.ID), Device: m.LoginMeta.WADeviceID, Server: waTypes.MessengerServer})
		if err != nil {
			return fmt.Errorf("failed to get whatsmeow device: %w", err)
		} else if m.WADevice == nil {
			log.Warn().Uint16("device_id", m.LoginMeta.WADeviceID).Msg("Existing device not found in store")
		}
	}
	isNew := false
	if m.WADevice == nil {
		isNew = true
		m.WADevice = m.Main.DeviceStore.NewDevice()
		if session := m.LoginMeta.NativeSession; session != nil {
			m.WADevice.FacebookUUID = session.DeviceID
		} else if suggested := m.Client.MessengerLite.GetSuggestedDeviceID(); suggested != uuid.Nil {
			m.WADevice.FacebookUUID = suggested
		}
	}
	m.Client.SetDevice(m.WADevice)

	if isNew {
		fbid := metaid.ParseUserLoginID(m.UserLogin.ID)
		log.Info().Msg("Registering new e2ee device")
		err = m.Client.RegisterE2EE(ctx, fbid)
		if err != nil {
			return fmt.Errorf("failed to register e2ee device: %w", err)
		}
		m.LoginMeta.WADeviceID = m.WADevice.ID.Device
		staleDevice, err := m.Main.DeviceStore.GetDevice(ctx, *m.WADevice.ID)
		if err != nil {
			return fmt.Errorf("failed to check for existing whatsmeow device: %w", err)
		} else if staleDevice != nil {
			log.Warn().
				Stringer("jid", m.WADevice.ID).
				Msg("Meta reissued an existing device ID, deleting old device keys from store")
			err = m.Main.DeviceStore.DeleteDevice(ctx, staleDevice)
			if err != nil {
				return fmt.Errorf("failed to delete old whatsmeow device: %w", err)
			}
		}
		err = m.WADevice.Save(ctx)
		if err != nil {
			return fmt.Errorf("failed to save whatsmeow device store: %w", err)
		}
		err = m.UserLogin.Save(ctx)
		if err != nil {
			return fmt.Errorf("failed to save device ID to user login: %w", err)
		}
	}
	m.E2EEClient, err = m.Client.PrepareE2EEClient()
	if err != nil {
		return fmt.Errorf("failed to prepare e2ee client: %w", err)
	}
	if m.Main.Config.ProxyE2EE && m.Main.Bridge.Config.Proxy.URL != "" {
		m.E2EEClient.SetProxyAddress(m.Main.Bridge.Config.Proxy.URL)
	}
	if m.Main.Bridge.Config.PortalEventBuffer == 0 {
		m.E2EEClient.SynchronousAck = true
		m.E2EEClient.EnableDecryptedEventBuffer = true
	}
	m.E2EEClient.AddEventHandlerWithSuccessStatus(m.e2eeEventHandler)
	err = m.E2EEClient.Connect()
	if err != nil {
		return fmt.Errorf("failed to connect to e2ee socket: %w", err)
	}
	return nil
}

// saveConnectionState persists a reusable connection state. When state is
// nil the live Meta client dumps it (the table-drain path). All writes go
// through the dualchannel cache coordinator so the one-write-per-minute limit
// and the progress consistency rules are enforced on every path, including
// the pre-dumped state from Disconnect.
func (m *MetaClient) saveConnectionState(ctx context.Context, state json.RawMessage) {
	if m.dualCache == nil || !m.Main.Config.CacheConnectionState {
		return
	}
	if state != nil {
		if d := m.dualCache.SaveState(ctx, []byte(state)); d == dualchannel.CacheWriteFailed {
			zerolog.Ctx(ctx).Error().Msg("Failed to save reconnection state")
		} else if d == dualchannel.CacheSave {
			zerolog.Ctx(ctx).Debug().Msg("Saved reconnection state")
		}
		return
	}
	m.dualCache.SaveDumped(ctx, func() ([]byte, error) {
		if m.Client == nil {
			return nil, nil
		}
		return m.Client.DumpState()
	})
}

// setMetaState / setWAState / getMetaState / getWAState serialize access to
// the two channel state snapshots merged by FillBridgeState.
func (m *MetaClient) setMetaState(s status.BridgeState) {
	m.stateMu.Lock()
	m.metaState = s
	m.stateMu.Unlock()
}

func (m *MetaClient) setWAState(s status.BridgeState) {
	m.stateMu.Lock()
	m.waState = s
	m.stateMu.Unlock()
}

func (m *MetaClient) getMetaState() status.BridgeState {
	m.stateMu.RLock()
	defer m.stateMu.RUnlock()
	return m.metaState
}

func (m *MetaClient) getWAState() status.BridgeState {
	m.stateMu.RLock()
	defer m.stateMu.RUnlock()
	return m.waState
}

func (m *MetaClient) resetBridgeStates() {
	m.stateMu.Lock()
	m.metaState = status.BridgeState{}
	m.waState = status.BridgeState{}
	m.stateMu.Unlock()
}

func (m *MetaClient) Disconnect() {
	// Capture the terminal-credential/error flag before disconnect() resets it.
	terminal := m.permanentErrored.Load()
	state := m.disconnect(true)

	progress := dualchannel.Progress{
		InitialTableHandled: m.initialTableHandled.Load(),
		UnhandledTables:     int(m.unhandledTables.Load()),
		TerminalFailure:     terminal,
	}
	if m.dualCache != nil {
		saveCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		decision := m.dualCache.SaveOnDisconnect(saveCtx, progress, []byte(state))
		cancel()
		switch decision {
		case dualchannel.CacheSave:
			m.UserLogin.Log.Debug().Msg("Saved reconnection state after disconnect")
		case dualchannel.CacheRateLimited:
			m.UserLogin.Log.Debug().Msg("Reconnection state save skipped due to write rate limit")
		case dualchannel.CacheSkippedTerminal:
			m.UserLogin.Log.Warn().Msg("Terminal failure state at disconnect, abandoning and invalidating reconnection cache")
		case dualchannel.CacheSkippedProgress:
			if !progress.InitialTableHandled {
				m.UserLogin.Log.Warn().Msg("Initial table wasn't handled before disconnect, abandoning reconnection state cache")
			} else if progress.UnhandledTables > 0 {
				m.UserLogin.Log.Warn().Msg("Some tables weren't handled before disconnect, abandoning reconnection state cache")
			} else if state == nil {
				m.UserLogin.Log.Warn().Msg("No reconnection state dumped at disconnect, nothing to save")
			}
		case dualchannel.CacheWriteFailed, dualchannel.CacheDumpFailed:
			m.UserLogin.Log.Error().Msg("Failed to persist reconnection state cache")
		}
	}
	m.resetBridgeStates()
}

func (m *MetaClient) disconnect(dumpState bool) (state json.RawMessage) {
	m.permanentErrored.Store(false)
	// Invalidate every in-flight E2EE connect attempt: its result belongs to
	// the generation being torn down and must not write state or reschedule.
	m.e2eeLifeEpoch.Add(1)
	if stopConnectAttempt := m.stopConnectAttempt.Swap(nil); stopConnectAttempt != nil {
		(*stopConnectAttempt)()
	}
	if cli := m.Client; cli != nil {
		cli.SetEventHandler(nil)
		cli.Disconnect()
		if dumpState && m.Main.Config.CacheConnectionState {
			var err error
			state, err = cli.DumpState()
			if err != nil {
				m.UserLogin.Log.Err(err).Msg("Failed to dump state")
			}
		}
		m.Client = nil
	}
	if ecli := m.E2EEClient; ecli != nil {
		ecli.Disconnect()
		m.E2EEClient = nil
	}
	if stopTableLoop := m.stopHandlingTables.Swap(nil); stopTableLoop != nil {
		(*stopTableLoop)()
	}
	if stopPeriodicReconnect := m.stopPeriodicReconnect.Swap(nil); stopPeriodicReconnect != nil {
		(*stopPeriodicReconnect)()
	}
	if stopE2EEReconnect := m.stopE2EEReconnect.Swap(nil); stopE2EEReconnect != nil {
		(*stopE2EEReconnect)()
	}
	m.historyUploads.Stop()
	m.e2eeReconnectAttempts.Store(0)
	m.e2eeLogoutRetried.Store(false)
	return
}

func (m *MetaClient) IsLoggedIn() bool {
	return m.LoginMeta.Cookies != nil && !m.permanentErrored.Load()
}

func (m *MetaClient) IsThisUser(ctx context.Context, userID networkid.UserID) bool {
	return networkid.UserLoginID(userID) == m.UserLogin.ID
}

func (m *MetaClient) LogoutRemote(ctx context.Context) {
	cli := m.Client
	if cli == nil && m.LoginMeta.Platform != types.Instagram {
		m.ensureMessagixClient()
		if cli = m.Client; !cli.GetHTTP().UpdateProxy(ctx, "logout") {
			cli = nil
		}
	}
	if ecli := m.E2EEClient; ecli != nil && ecli.IsConnected() {
		ecli.RemoveEventHandlers()
		if err := ecli.Logout(ctx); err != nil {
			zerolog.Ctx(ctx).Err(err).Msg("Failed to remove encrypted chat device")
		}
	}
	m.disconnect(false)
	if cli != nil {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		switch {
		case m.LoginMeta.NativeSession != nil:
			if token := m.LoginMeta.NativePushToken; token != "" {
				if err := cli.Facebook.UnregisterNativePushNotifications(ctx, m.LoginMeta.NativeSession, token); err != nil {
					zerolog.Ctx(ctx).Err(err).Msg("Failed to unregister native push")
				}
			}
			if err := cli.MessengerLite.Logout(ctx); err != nil {
				zerolog.Ctx(ctx).Err(err).Msg("Failed to log out of Messenger app session")
			}
		case m.LoginMeta.Platform == types.Messenger:
			if err := cli.Facebook.Logout(ctx); err != nil {
				zerolog.Ctx(ctx).Err(err).Msg("Failed to log out of Messenger web session")
			}
		}
	}
	if dev := m.WADevice; dev != nil {
		err := dev.Delete(ctx)
		if err != nil {
			zerolog.Ctx(ctx).Err(err).Msg("Failed to delete device from store")
		}
	}
	m.resetWADevice()
	m.resetBridgeStates()
	m.LoginMeta.Cookies = nil
	m.lastFullReconnect = time.Time{}
}

func (m *MetaClient) canReconnect() bool {
	return time.Since(m.lastFullReconnect) > time.Duration(m.Main.Config.MinFullReconnectIntervalSeconds)*time.Second && m.LoginMeta.Cookies != nil
}

//lint:ignore U1000 pending re-reversing of disconnect codes
func (m *MetaClient) canReconnectError24() bool {
	if !m.canReconnect() && time.Since(m.lastError24Reconnect) < 10*time.Minute {
		return false
	}
	m.lastError24Reconnect = time.Now()
	return true
}

func (m *MetaClient) reconnectAfterNetworkReset() {
	if !m.reconnecting.CompareAndSwap(false, true) {
		return
	}
	defer m.reconnecting.Store(false)
	m.UserLogin.BridgeState.StopUnknownErrorReconnect()
	m.Disconnect()
	m.Connect(m.UserLogin.Log.WithContext(m.Main.Bridge.BackgroundCtx))
}

func (m *MetaClient) FullReconnect() {
	if m.LoginMeta.Cookies == nil || m.Client == nil {
		return
	} else if !m.reconnecting.CompareAndSwap(false, true) {
		m.UserLogin.Log.Debug().Msg("Not doing full reconnect as another reconnect is in progress")
		return
	}
	defer m.reconnecting.Store(false)
	ctx := m.UserLogin.Log.WithContext(m.Main.Bridge.BackgroundCtx)
	m.connectWaiter.Clear()
	m.e2eeConnectWaiter.Clear()
	m.disconnect(false)
	connecting := status.BridgeState{StateEvent: status.StateConnecting}
	m.setMetaState(connecting)
	m.setWAState(connecting)
	m.sendBridgeState(connecting)
	err := m.Main.DB.DeleteReconnectionState(ctx, m.UserLogin.ID)
	if err != nil {
		m.UserLogin.Log.Err(err).Msg("Failed to delete cached reconnection state for full reconnect")
	}
	m.connectLock.Lock()
	defer m.connectLock.Unlock()
	m.connect(ctx)
	m.lastFullReconnect = time.Now()
}

func (m *MetaClient) resetWADevice() {
	m.WADevice = nil
	m.LoginMeta.WADeviceID = 0
}

// FillBridgeState merges the two internally maintained channel states (Meta
// main channel and WhatsApp E2EE channel) into the single account state sent
// to the bridge state queue. The merge contract and its edge cases are
// implemented and tested in pkg/dualchannel and pkg/connector/dualstate.go:
// a Meta credential failure is the only account-level BAD_CREDENTIALS; a
// healthy Meta channel with a faulty E2EE channel stays CONNECTED and carries
// the E2EE diagnostic.
func (m *MetaClient) FillBridgeState(state status.BridgeState) status.BridgeState {
	m.stateMu.RLock()
	metaState := m.metaState
	waState := m.waState
	m.stateMu.RUnlock()

	filled := mergeBridgeState(state, metaState, waState)
	if filled.Info == nil {
		filled.Info = make(map[string]any)
	}
	filled.Info["mode"] = m.LoginMeta.Platform.String()
	if m.LoginMeta.LoginUA != "" {
		filled.Info["login_user_agent"] = m.LoginMeta.LoginUA
	}
	return filled
}

func (m *MetaClient) sendBridgeState(state status.BridgeState) {
	state.Info = maps.Clone(state.Info)
	m.UserLogin.BridgeState.Send(state)
}

func (m *MetaClient) updateWAPresence(ctx context.Context, presence waTypes.Presence) error {
	err := m.E2EEClient.SendPresence(ctx, presence)
	if err == nil {
		m.waLastPresence = presence
	}
	return err
}
