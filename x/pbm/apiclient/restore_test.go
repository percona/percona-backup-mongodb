package apiclient

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/percona/percona-backup-mongodb/x/pbm/errors"
	"github.com/percona/percona-backup-mongodb/x/pbm/restore"
	"github.com/percona/percona-backup-mongodb/x/pbm/task"
)

func TestStartRestore(t *testing.T) {
	t.Run("sends the options", func(t *testing.T) {
		want := restore.Options{
			BackupName:       "2026-04-14T14:07:00Z",
			RSMap:            map[string]string{"from": "to"},
			NumParallelFiles: 4,
		}

		var got restore.Options
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/restore" {
				t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			}
			if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
				t.Errorf("decode options: %v", err)
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(task.Task{Name: "2026-04-15T10:00:00Z"})
		}))
		defer srv.Close()

		restoreTask, err := New([]string{srv.URL}).StartRestore(t.Context(), want)
		if err != nil {
			t.Fatalf("StartRestore: %v", err)
		}
		if restoreTask.Name != "2026-04-15T10:00:00Z" {
			t.Errorf("Name = %q, want %q", restoreTask.Name, "2026-04-15T10:00:00Z")
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("options = %+v, want %+v", got, want)
		}
	})

	t.Run("invalid options", func(t *testing.T) {
		reason := `backup "unknown" not found`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "invalid restore options: "+reason, http.StatusBadRequest)
		}))
		defer srv.Close()

		_, err := New([]string{srv.URL}).StartRestore(t.Context(), restore.Options{BackupName: "unknown"})
		if !errors.Is(err, ErrBadRequest) {
			t.Fatalf("StartRestore: got %v, want ErrBadRequest", err)
		}
		// the API's reason is what the user gets to read.
		if !strings.Contains(err.Error(), reason) {
			t.Errorf("error %q carries no reason", err)
		}
	})
}
