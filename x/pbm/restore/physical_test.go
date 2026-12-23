package restore

import (
	"strings"
	"testing"

	"github.com/percona/percona-backup-mongodb/x/pbm/backup"
	"github.com/percona/percona-backup-mongodb/x/pbm/defs"
	"github.com/percona/percona-backup-mongodb/x/pbm/version"
)

func TestCheckBackup(t *testing.T) {
	current := version.Current().Version

	for _, tc := range []struct {
		name    string
		bcp     backup.BackupMeta
		wantErr string // part of the error message, empty if the backup is valid
	}{
		{
			name: "done physical backup",
			bcp:  backup.BackupMeta{Type: defs.PhysicalBackup, Status: backup.StatusDone, PBMVersion: current},
		},
		{
			name: "physical backup from an old PBM version",
			bcp:  backup.BackupMeta{Type: defs.PhysicalBackup, Status: backup.StatusDone, PBMVersion: "2.0.0"},
		},
		{
			name: "incremental backup from the first compatible PBM version",
			bcp:  backup.BackupMeta{Type: defs.IncrementalBackup, Status: backup.StatusDone, PBMVersion: "2.1.0"},
		},
		{
			name:    "incremental backup from an incompatible PBM version",
			bcp:     backup.BackupMeta{Type: defs.IncrementalBackup, Status: backup.StatusDone, PBMVersion: "2.0.0"},
			wantErr: "backup version (v2.0.0) is not compatible",
		},
		{
			name:    "backup in progress",
			bcp:     backup.BackupMeta{Type: defs.PhysicalBackup, Status: backup.StatusInProgress, PBMVersion: current},
			wantErr: "status: inProgress",
		},
		{
			name: "failed backup reports its error",
			bcp: backup.BackupMeta{
				Type:       defs.PhysicalBackup,
				Status:     backup.StatusError,
				Error:      "disk is full",
				PBMVersion: current,
			},
			wantErr: "status: error, error: disk is full",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkBackup(&tc.bcp)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("checkBackup: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("checkBackup: got nil, want=%s", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("checkBackup: got %q, want=%s", err, tc.wantErr)
			}
		})
	}
}
