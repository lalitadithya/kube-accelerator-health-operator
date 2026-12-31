package app

import (
	"fmt"
	"path/filepath"

	"github.com/spf13/cobra"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/component-base/term"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/auditfile"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// newAuditDirCommand returns the command audit-dir, which gives the folder of the audit files to a user and a group.
func newAuditDirCommand() *cobra.Command {
	path := ""
	uid := -1
	gid := -1

	cmd := &cobra.Command{
		Use: "audit-dir",
		Long: `The audit-dir command gives the folder of the audit files on the node to the
user of the apiserver. An init container of the apiserver runs it as root: the
kubelet makes a hostPath folder for root, and the apiserver runs with no root
rights.`,

		SilenceUsage: true,
		Args:         cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			switch {
			case !filepath.IsAbs(path):
				return fmt.Errorf("--path must be the absolute path of the audit folder, got %q", path)
			case uid < 0 || gid < 0:
				return fmt.Errorf("--uid and --gid are necessary: %w", sharederrors.ErrInvalid)
			}

			if err := auditfile.Own(path, uid, gid); err != nil {
				return fmt.Errorf("failed to give the audit folder to the apiserver: %w", err)
			}

			return nil
		},
	}

	var namedFlagSets cliflag.NamedFlagSets

	fs := namedFlagSets.FlagSet("audit folder")
	fs.StringVar(&path, "path", path, "Set the folder of the audit files.")
	fs.IntVar(&uid, "uid", uid, "Set the user that gets the folder.")
	fs.IntVar(&gid, "gid", gid, "Set the group that gets the folder.")
	cmd.Flags().AddFlagSet(fs)

	cols, _, _ := term.TerminalSize(cmd.OutOrStdout())
	cliflag.SetUsageAndHelpFunc(cmd, namedFlagSets, cols)

	return cmd
}
