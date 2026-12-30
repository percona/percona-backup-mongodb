package api

import (
	"encoding/json"
	"io"
	"net/http"

	"go.uber.org/zap"

	"github.com/percona/percona-backup-mongodb/x/pbm/errors"
	"github.com/percona/percona-backup-mongodb/x/pbm/restore"
)

// restoreHandler serves PBM restore endpoints.
type restoreHandler struct {
	lg      *zap.Logger
	repo    *restore.Repo
	physSvc *restore.PhysSvc
}

func newRestoreHandler(lg *zap.Logger, repo *restore.Repo, physSvc *restore.PhysSvc) *restoreHandler {
	return &restoreHandler{lg: lg, repo: repo, physSvc: physSvc}
}

func (h *restoreHandler) registerRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /restore", h.handleGetAll)
	mux.HandleFunc("POST /restore", h.handleRestore)
}

func (h *restoreHandler) handleGetAll(w http.ResponseWriter, r *http.Request) {
	metas, err := h.repo.GetAll(r.Context())
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	writeJSON(h.lg, w, http.StatusOK, metas)
}

func (h *restoreHandler) handleRestore(w http.ResponseWriter, r *http.Request) {
	opts := restore.Options{}
	if err := json.NewDecoder(r.Body).Decode(&opts); err != nil && !errors.Is(err, io.EOF) {
		http.Error(w, "invalid restore options", http.StatusBadRequest)
		return
	}

	t, err := h.physSvc.Start(r.Context(), opts)
	if err != nil {
		if errors.Is(err, restore.ErrInvalidOptions) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	writeJSON(h.lg, w, http.StatusAccepted, t)
}
