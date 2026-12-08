package app

import (
	"github.com/arixbit/ginblade/internal/bootstrap"
	"github.com/arixbit/ginblade/internal/lifecycle"
	"github.com/arixbit/ginblade/internal/repository"
	"github.com/arixbit/ginblade/internal/service"
	"github.com/arixbit/ginblade/internal/worker"
)

// buildTaskRecordRepository constructs the durable task-record store used by
// both the API (idempotent submission/lookup) and the worker (state machine).
func buildTaskRecordRepository(reg *bootstrap.Registry) *repository.TaskRecordRepository {
	if reg == nil || reg.DB == nil || reg.DB.DB() == nil {
		return nil
	}
	return repository.NewTaskRecordRepository(reg.DB.DB())
}

// buildTaskService wires the idempotent task service.
func buildTaskService(reg *bootstrap.Registry, gate *lifecycle.Gate) *service.TaskService {
	store := buildTaskRecordRepository(reg)
	if store == nil {
		return nil
	}
	return service.NewTaskService(store, reg.Queue, gate, reg.Cfg.Task.IdempotencyTTL)
}

// compile-time check that the concrete repository meets the worker boundary.
var _ worker.TaskRecordStore = (*repository.TaskRecordRepository)(nil)
