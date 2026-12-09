package ldapgroupbindingssvc

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	k8ssvc "github.com/froz42/kerbernetes/internal/services/k8s"
	v1 "github.com/froz42/kerbernetes/k8s/api/rbac.kerbernetes.io/v1"
	clientset "github.com/froz42/kerbernetes/k8s/generated/clientset/versioned"
	informers "github.com/froz42/kerbernetes/k8s/generated/informers/externalversions"
	"github.com/samber/do"
	"k8s.io/client-go/tools/cache"
)

// defaultResyncPeriod bounds how long a missed watch event can leave the
// binding snapshot stale. Watch events are delivered immediately; the periodic
// relist is a safety net that keeps the 2 second freshness budget even if a
// watch connection drops.
const defaultResyncPeriod = time.Second

type LdapGroupBindingService interface {
	Start(ctx context.Context) error
	// WaitForSync blocks until the informer has completed its initial list
	// (or the context is cancelled). Callers should wait before serving traffic
	// so the first login sees the authoritative binding set.
	WaitForSync(ctx context.Context) error
	// GetBindings returns a detached copy of the current binding snapshot.
	// Mutating the returned objects never affects the shared cache.
	GetBindings() []*v1.LdapGroupBinding
}

type ldapGroupBindingService struct {
	logger    *slog.Logger
	clientSet clientset.Interface

	informerFactory informers.SharedInformerFactory
	informer        cache.SharedIndexInformer

	syncOnce  sync.Once
	syncReady chan struct{}

	stopCh   chan struct{}
	stopOnce sync.Once
}

func NewProvider() func(i *do.Injector) (LdapGroupBindingService, error) {
	return func(i *do.Injector) (LdapGroupBindingService, error) {
		return New(
			do.MustInvoke[*slog.Logger](i),
			do.MustInvoke[k8ssvc.K8sService](i),
		)
	}
}

func New(logger *slog.Logger, k8sSvc k8ssvc.K8sService) (LdapGroupBindingService, error) {
	cs, err := clientset.NewForConfig(k8sSvc.GetRestConfig())
	if err != nil {
		return nil, err
	}
	return NewWithClientset(logger, cs, defaultResyncPeriod)
}

// NewWithClientset builds the service on an arbitrary (possibly fake) clientset,
// which lets the local simulated Kubernetes API drive the informer in tests.
func NewWithClientset(
	logger *slog.Logger,
	clientSet clientset.Interface,
	resyncPeriod time.Duration,
) (LdapGroupBindingService, error) {
	informerFactory := informers.NewSharedInformerFactory(clientSet, resyncPeriod)

	svc := &ldapGroupBindingService{
		logger:          logger.With("service", "ldapgroupbindings"),
		clientSet:       clientSet,
		informerFactory: informerFactory,
		informer:        informerFactory.RbacKerbernetes().V1().LdapGroupBindings().Informer(),
		syncReady:       make(chan struct{}),
		stopCh:          make(chan struct{}),
	}

	if _, err := svc.informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			if binding, ok := obj.(*v1.LdapGroupBinding); ok {
				svc.logger.Debug("LdapGroupBinding added", "name", binding.Name)
			}
		},
		UpdateFunc: func(_, newObj interface{}) {
			if binding, ok := newObj.(*v1.LdapGroupBinding); ok {
				svc.logger.Debug("LdapGroupBinding updated", "name", binding.Name)
			}
		},
		DeleteFunc: func(obj interface{}) {
			binding, ok := obj.(*v1.LdapGroupBinding)
			if !ok {
				if tombstone, isTombstone := obj.(cache.DeletedFinalStateUnknown); isTombstone {
					binding, ok = tombstone.Obj.(*v1.LdapGroupBinding)
				}
			}
			if ok {
				svc.logger.Debug("LdapGroupBinding deleted", "name", binding.Name)
			}
		},
	}); err != nil {
		return nil, fmt.Errorf("failed to attach informer handler: %w", err)
	}

	return svc, nil
}

func (svc *ldapGroupBindingService) Start(ctx context.Context) error {
	svc.logger.Info("Starting LdapGroupBinding informer")
	svc.informerFactory.Start(svc.stopCh)

	// WaitForCacheSync also returns when the stop channel is closed, so a
	// shutdown before the initial list completes cannot block the process.
	svc.informerFactory.WaitForCacheSync(svc.stopCh)
	svc.syncOnce.Do(func() { close(svc.syncReady) })
	svc.logger.Info("LdapGroupBinding informer started and synced")

	select {
	case <-ctx.Done():
	case <-svc.stopCh:
	}
	svc.stopOnce.Do(func() { close(svc.stopCh) })
	return nil
}

// WaitForSync waits for the initial informer list to be observed.
func (svc *ldapGroupBindingService) WaitForSync(ctx context.Context) error {
	select {
	case <-svc.syncReady:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// GetBindings returns a deep copy of the live informer snapshot. Returning
// copies keeps callers from mutating shared state while leaving reconciliation
// free to build its desired set independently.
func (svc *ldapGroupBindingService) GetBindings() []*v1.LdapGroupBinding {
	objs := svc.informer.GetStore().List()
	bindings := make([]*v1.LdapGroupBinding, 0, len(objs))
	for _, obj := range objs {
		binding, ok := obj.(*v1.LdapGroupBinding)
		if !ok {
			continue
		}
		bindings = append(bindings, binding.DeepCopy())
	}
	svc.logger.Debug("Returning LdapGroupBinding snapshot", "count", len(bindings))
	return bindings
}
