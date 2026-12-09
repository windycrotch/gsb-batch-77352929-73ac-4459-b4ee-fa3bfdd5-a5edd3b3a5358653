package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/srl-labs/clab-api-server/internal/clab"
	"github.com/srl-labs/clab-api-server/internal/kube"
)

// Stable lifecycle response codes. The non-streaming error body and the
// terminal event of a streaming response report the same code for the same
// failure, so a caller can decide from either shape whether a retry is safe.
const (
	// lifecycleCodeBusy: another write operation of the lab is running, or a
	// read-only path could not get past one.
	lifecycleCodeBusy = "lab_busy"
	// lifecycleCodeNodeUnknown: the node filter names a node that is not in the
	// lab; nothing was executed.
	lifecycleCodeNodeUnknown = "node_filter_unknown"
	// lifecycleCodeTimeout: the operation ran into its deadline.
	lifecycleCodeTimeout = "timeout"
	// lifecycleCodeCancelled: the client disconnected before the operation ended.
	lifecycleCodeCancelled = "client_disconnected"
	// lifecycleCodeBadInput: the input was rejected before anything ran.
	lifecycleCodeBadInput = "invalid_lifecycle_input"
	// lifecycleCodeLabNotFound: the lab is unknown to the server.
	lifecycleCodeLabNotFound = "lab_not_found"
	// lifecycleCodeConflict: the lab's name or namespace is taken.
	lifecycleCodeConflict = "conflict"
	// lifecycleCodeUnsupported: the runtime does not support the operation.
	lifecycleCodeUnsupported = "unsupported"
	// lifecycleCodeInternal: any other failure.
	lifecycleCodeInternal = "internal_error"
)

// classifyLifecycleError maps a failure of a lifecycle step to the HTTP status
// and stable code used by the non-streaming response and by the terminal event
// of the streaming response. Both shapes use this one function, so the same
// failure is always reported the same way.
func classifyLifecycleError(err error) (int, string) {
	switch {
	case err == nil:
		return http.StatusOK, ""
	case errors.Is(err, context.Canceled):
		// 499 is the conventional status for a closed client connection.
		return 499, lifecycleCodeCancelled
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout, lifecycleCodeTimeout
	case errors.Is(err, clab.ErrNodeFilterUnknown):
		// Checked before ErrIncorrectInput: the filter is an unknown node, not bad input.
		return http.StatusNotFound, lifecycleCodeNodeUnknown
	case errors.Is(err, clab.ErrIncorrectInput), errors.Is(err, clab.ErrInvalidTopology),
		errors.Is(err, clab.ErrMgmtOverrideUnsupported), errors.Is(err, clab.ErrInvalidLabName):
		return http.StatusBadRequest, lifecycleCodeBadInput
	case errors.Is(err, clab.ErrLabNotFound):
		return http.StatusNotFound, lifecycleCodeLabNotFound
	case errors.Is(err, clab.ErrContainerlabBusy):
		return http.StatusServiceUnavailable, lifecycleCodeBusy
	case errors.Is(err, kube.ErrNamespaceTaken), errors.Is(err, kube.ErrNotProvisioned), errors.Is(err, kube.ErrAmbiguousLab):
		return http.StatusConflict, lifecycleCodeConflict
	case isUnsupportedByLabRuntime(err):
		return http.StatusNotImplemented, lifecycleCodeUnsupported
	}
	return http.StatusInternalServerError, lifecycleCodeInternal
}
