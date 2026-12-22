package pbm

import (
	"context"

	"go.uber.org/zap"

	"github.com/percona/percona-backup-mongodb/x/pbm/api"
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

// RunCtrlAgent starts the control agent: it joins the PBM discovery cluster,
// brings up embedded etcd, and blocks until ctx is canceled or the server
// reports a fatal error.
func RunCtrlAgent(
	ctx context.Context,
	lg, etcdLg, serfLg *zap.Logger,
	cfg *CtrlAgentConfig,
) error {
	ac, err := connect.ConnectAgent(ctx, lg, cfg.MongoURI, cfg.Name)
	if err != nil {
		return errors.Wrap(err, "resolve agent")
	}
	defer ac.Disconnect(context.Background(), lg)

	lg = lg.With(zap.String("agent", ac.Name))

	statusSvc := status.NewForCtrlAgent(lg, ac.Name, ac.NodeConn, cfg.APISrvPort)

	d, err := disco.Start(ctx, lg, serfLg, ac.Name, cfg.WorkerAgentConfig.Config, statusSvc.DiscoSync())
	if err != nil {
		return errors.Wrap(err, "start pbm cluster")
	}
	defer func() {
		if err := d.Stop(); err != nil {
			lg.Warn("serf shutdown", zap.Error(err))
		}
	}()
	lg.Info("added to PBM cluster")

	etcdSrv, err := etcd.Start(ctx, etcdLg, ac.Name, cfg.Config)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return errors.Wrap(err, "start etcd")
	}
	defer etcdSrv.Close()
	lg.Info("started control collection db")

	backupRepo := backup.New(etcdSrv.Client())

	storageResyncer := backup.NewStorageResyncer(lg, backupRepo)
	configSvc := config.New(etcdSrv.Client(), storageResyncer)
	composer := task.NewComposer(lg, etcdSrv.Client(), task.NewScheduler(statusSvc, configSvc))

	backupSvc := backup.NewPhysSvc(
		lg,
		etcdSrv.Client(),
		backupRepo,
		statusSvc,
		configSvc,
		composer,
		ac.NodeConn,
		ac.LeadConn,
		ac.Name,
	)

	restoreRepo := restore.New(etcdSrv.Client())
	restoreSvc := restore.NewPhysSvc(
		lg,
		etcdSrv.Client(),
		restoreRepo,
		backupRepo,
		statusSvc,
		configSvc,
		composer,
		ac.NodeConn,
		ac.LeadConn,
		ac.Name,
	)

	inbox := task.NewInbox(
		lg,
		etcdSrv.Client(),
		ac.Name,
		backupSvc,
		restoreSvc,
	)
	go func() {
		lg.Info("run inbox")
		if err := inbox.Run(ctx); err != nil {
			lg.Info("task inbox stopped", zap.Error(err))
		}
	}()

	// wire the status service before starting its loop
	statusSvc.SetPublisher(d)
	statusSvc.SetRepo(status.NewRepo(etcdSrv.Client()))
	statusSvc.SetLeaderChecker(etcdSrv)
	go statusSvc.Run(ctx)

	apiSrv := api.Start(
		api.Config{Port: cfg.APISrvPort},
		api.NewRouter(
			lg,
			statusSvc,
			configSvc,
			backupRepo,
			backupSvc,
			restoreRepo,
			restoreSvc,
		),
	)
	lg.Info("started REST API", zap.Int("port", cfg.APISrvPort))

	select {
	case <-ctx.Done():
		lg.Info("agent is shutdown")
		return nil
	case err := <-etcdSrv.Err():
		return errors.Wrap(err, "embedded etcd stopped")
	case err := <-apiSrv.Err():
		return errors.Wrap(err, "api server stopped")
	}
}
