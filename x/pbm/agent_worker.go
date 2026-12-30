package pbm

import (
	"context"

	"go.uber.org/zap"

	"github.com/percona/percona-backup-mongodb/x/pbm/backup"
	"github.com/percona/percona-backup-mongodb/x/pbm/config"
	"github.com/percona/percona-backup-mongodb/x/pbm/connect"
	"github.com/percona/percona-backup-mongodb/x/pbm/disco"
	"github.com/percona/percona-backup-mongodb/x/pbm/errors"
	"github.com/percona/percona-backup-mongodb/x/pbm/etcd"
	"github.com/percona/percona-backup-mongodb/x/pbm/restore"
	"github.com/percona/percona-backup-mongodb/x/pbm/status"
	"github.com/percona/percona-backup-mongodb/x/pbm/task"
)

// RunWorkerAgent starts the worker agent: it performs backup/restore work.
func RunWorkerAgent(
	ctx context.Context,
	lg, etcdLg, serfLg *zap.Logger,
	cfg *WorkerAgentConfig,
) error {
	ac, err := connect.ConnectAgent(ctx, lg, cfg.MongoURI, cfg.Name)
	if err != nil {
		return errors.Wrap(err, "resolve agent")
	}
	defer ac.Disconnect(context.Background(), lg)

	lg = lg.With(zap.String("agent", ac.Name))

	statusSvc := status.NewForWorkerAgent(lg, ac.Name, ac.NodeConn)

	d, err := disco.Start(ctx, lg, serfLg, ac.Name, cfg.Config, statusSvc.DiscoSync())
	if err != nil {
		return errors.Wrap(err, "start pbm cluster")
	}
	defer func() {
		if err := d.Stop(); err != nil {
			lg.Warn("serf shutdown", zap.Error(err))
		}
	}()
	lg.Info("added to PBM cluster")

	ccDB, err := etcd.NewClient(etcdLg, cfg.EtcdEndpoints)
	if err != nil {
		return errors.Wrap(err, "connect control state")
	}
	defer ccDB.Close()

	backupRepo := backup.New(ccDB)

	statusSvc.SetPublisher(d)
	statusSvc.SetRepo(status.NewRepo(ccDB))
	go statusSvc.Run(ctx)

	configSvc := config.New(ccDB, backup.NewStorageResyncer(lg, backupRepo))
	composer := task.NewComposer(lg, ccDB, task.NewScheduler(statusSvc, configSvc))

	backupSvc := backup.NewPhysSvc(
		lg,
		ccDB,
		backupRepo,
		statusSvc,
		configSvc,
		composer,
		ac.NodeConn,
		ac.LeadConn,
		ac.Name,
	)

	restoreRepo := restore.New(ccDB)
	restoreSvc := restore.NewPhysSvc(
		lg,
		ccDB,
		restoreRepo,
		backupRepo,
		statusSvc,
		configSvc,
		composer,
		ac.NodeConn,
		ac.LeadConn,
		ac.Name,
	)

	inbox := task.NewInbox(lg, ccDB, ac.Name, backupSvc, restoreSvc)
	go func() {
		lg.Info("run inbox")
		if err := inbox.Run(ctx); err != nil {
			lg.Info("task inbox stopped", zap.Error(err))
		}
	}()

	<-ctx.Done()

	lg.Info("agent is shutdown")
	return nil
}
