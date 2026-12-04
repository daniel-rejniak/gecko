package nodepool

import (
	"fmt"

	"github.com/spf13/cobra"

	fstransport "github.com/openshift-online/gecko/controllers/client/transport/firestore"
	"github.com/openshift-online/gecko/controllers/garaccess"
	nodepool "github.com/openshift-online/gecko/controllers/nodepool"
	"github.com/openshift-online/gecko/controllers/util/setup"
	privatev1 "github.com/openshift-online/gecko/platform-api/api/private/v1"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// NewCommand returns the nodepool subcommand.
func NewCommand(rf *setup.RootFlags) *cobra.Command {
	var iamEnforcement bool
	var garConfig garaccess.Config
	cmd := &cobra.Command{
		Use:   "nodepool",
		Short: "Run the nodepool controller",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			if err := garConfig.Validate(); err != nil {
				return err
			}

			log, err := rf.NewLogger("nodepool-controller")
			if err != nil {
				return fmt.Errorf("create logger: %w", err)
			}

			t := fstransport.New(log)
			defer t.Close()

			scheme := setup.NewScheme()
			mgr, err := rf.NewManager(scheme, log)
			if err != nil {
				return fmt.Errorf("create manager: %w", err)
			}
			// KCC is regional even when the Gecko manager uses --orlop-url.
			regionalConfig, err := ctrl.GetConfig()
			if err != nil {
				return fmt.Errorf("get regional Kubernetes config: %w", err)
			}
			regional, err := client.New(regionalConfig, client.Options{Scheme: scheme})
			if err != nil {
				return fmt.Errorf("create Config Connector reader: %w", err)
			}

			rec := nodepool.New(t, log, mgr.GetClient()).
				WithIAMDispatchEnforcement(iamEnforcement).
				WithCatalogReader(mgr.GetAPIReader()).
				WithGARReader(regional, garConfig)

			if err := ctrl.NewControllerManagedBy(mgr).
				For(&privatev1.NodePool{}).
				WithOptions(rf.ControllerOpts()).
				Complete(rec); err != nil {
				return fmt.Errorf("setup controller: %w", err)
			}

			return mgr.Start(ctx)
		},
	}

	cmd.Flags().BoolVar(&iamEnforcement, "iam-dispatch-enforcement", false, "Gate new installation and upgrade dispatch on the IAM dispatch predicate (staged activation; receipts and requirements views are maintained even while disabled)")
	cmd.Flags().StringVar(&garConfig.Repository, "gar-repository", "", "Required GAR resource: projects/PROJECT/locations/LOCATION/repositories/REPOSITORY")
	cmd.Flags().StringVar(&garConfig.IAMNamespace, "iam-namespace", garaccess.DefaultIAMNamespace, "Regional namespace for shared IAMPolicyMembers")

	return cmd
}
