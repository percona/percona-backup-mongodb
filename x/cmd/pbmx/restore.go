package main

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"

	"github.com/percona/percona-backup-mongodb/x/pbm/apiclient"
	"github.com/percona/percona-backup-mongodb/x/pbm/restore"
)

func restoreCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "restore [backup_name]",
		Short: "Restore backup",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			opts := restoreOptions(cmd, args)
			endpoints := splitList(viper.GetString(apiEndpointsFlag))
			cli := apiclient.New(endpoints)

			t, err := cli.StartRestore(cmd.Context(), opts)
			if err != nil {
				return err
			}

			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "Starting restore '%s' from '%s'\n", t.Name, opts.BackupName)
			fmt.Fprintf(out, "Agents: %s\n", strings.Join(t.Agents, ", "))
			fmt.Fprintf(out, "Leader: %s\n", t.Leader)
			return nil
		},
	}

	cmd.Flags().Int32(numParallelFilesFlag, 0,
		"Number of files to copy in parallel (physical restore, filesystem storage only)")

	return cmd
}

// restoreOptions assembles the restore options from the command's arguments and
// flags. It doesn't check them: the API is the one to accept or refuse a restore.
func restoreOptions(cmd *cobra.Command, args []string) restore.Options {
	numParallelFiles, _ := cmd.Flags().GetInt32(numParallelFilesFlag)

	opts := restore.Options{NumParallelFiles: int(numParallelFiles)}
	if len(args) > 0 {
		opts.BackupName = args[0]
	}

	return opts
}
