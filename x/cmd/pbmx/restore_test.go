package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/percona/percona-backup-mongodb/x/pbm/apiclient"
	"github.com/percona/percona-backup-mongodb/x/pbm/errors"
	"github.com/percona/percona-backup-mongodb/x/pbm/restore"
	"github.com/percona/percona-backup-mongodb/x/pbm/task"
)

func TestRestoreCommand(t *testing.T) {
	const backupName = "2026-04-14T14:07:00Z"

	t.Run("starts restore", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			args []string
			want restore.Options
		}{
			{
				name: "only backup name",
				args: []string{backupName},
				want: restore.Options{BackupName: backupName},
			},
			{
				name: "all flags",
				args: []string{backupName, "--num-parallel-files", "4"},
				want: restore.Options{
					BackupName:       backupName,
					NumParallelFiles: 4,
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var got restore.Options
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
						t.Errorf("decode options: %v", err)
					}
					w.WriteHeader(http.StatusAccepted)
					_ = json.NewEncoder(w).Encode(task.Task{
						Name:   "2026-04-15T10:00:00Z",
						Agents: []string{"rs1-node1", "rs1-node2"},
						Leader: "rs1-node1",
					})
				}))
				defer srv.Close()

				out, err := runRestore(srv.URL, tc.args...)
				if err != nil {
					t.Fatalf("restore: %v", err)
				}
				if !reflect.DeepEqual(got, tc.want) {
					t.Errorf("options = %+v, want %+v", got, tc.want)
				}

				wantOut := "Starting restore '2026-04-15T10:00:00Z' from '2026-04-14T14:07:00Z'\n" +
					"Agents: rs1-node1, rs1-node2\n" +
					"Leader: rs1-node1\n"
				if out != wantOut {
					t.Errorf("output = %q, want %q", out, wantOut)
				}
			})
		}
	})

	t.Run("refused by the API", func(t *testing.T) {
		reason := "invalid restore options: backup name should be specified"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, reason, http.StatusBadRequest)
		}))
		defer srv.Close()

		_, err := runRestore(srv.URL)
		if !errors.Is(err, apiclient.ErrBadRequest) {
			t.Fatalf("restore: got %v, want ErrBadRequest", err)
		}
		if !strings.Contains(err.Error(), reason) {
			t.Errorf("error %q carries no reason", err)
		}
	})

	t.Run("more than one backup name", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}))
		defer srv.Close()

		if _, err := runRestore(srv.URL, backupName, "2026-04-15T14:07:00Z"); err == nil {
			t.Error("restore: want error")
		}
	})
}

func runRestore(endpoint string, args ...string) (string, error) {
	var out bytes.Buffer
	cmd := rootCommand()
	cmd.AddCommand(restoreCommand())
	cmd.SetOut(&out)
	cmd.SetErr(io.Discard)
	cmd.SetArgs(append([]string{"restore", "--" + apiEndpointsFlag, endpoint}, args...))

	err := cmd.Execute()
	return out.String(), err
}
