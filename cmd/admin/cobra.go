package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	msg "monitor/transport/protocol/generated"
)

type cliOptions struct {
	config   string
	monitors []string
	timeout  time.Duration
}

func newRootCommand() *cobra.Command {
	opts := &cliOptions{}
	root := &cobra.Command{
		Use:           "admin",
		Short:         "Manage an OmniStore cluster",
		SilenceErrors: true,
		SilenceUsage:  true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	root.PersistentFlags().StringVarP(&opts.config, "config", "c", "/etc/omnistore/omnistore.json", "monitor config file")
	root.PersistentFlags().StringArrayVarP(&opts.monitors, "monitor", "m", nil, "monitor endpoint (repeatable, host[:port])")
	root.PersistentFlags().DurationVar(&opts.timeout, "timeout", 5*time.Second, "connection and request timeout")

	root.AddCommand(newClusterCommand(opts))
	root.AddCommand(newPoolCommand(opts))
	root.AddCommand(newOSDCommand(opts))
	root.AddCommand(newPGCommand(opts))
	root.AddCommand(newTUICommand(opts))
	return root
}

func clientFromOptions(opts *cliOptions) (*adminClient, error) {
	return newAdminClient(opts.config, opts.monitors, opts.timeout)
}

func newClusterCommand(opts *cliOptions) *cobra.Command {
	cluster := &cobra.Command{Use: "cluster", Short: "Inspect cluster state"}
	cluster.AddCommand(&cobra.Command{
		Use:   "status",
		Short: "Show a cluster health summary",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			status, err := client.status(cmd.Context())
			if err != nil {
				return err
			}
			printCLIClusterStatus(status)
			return nil
		},
	})
	cluster.AddCommand(&cobra.Command{
		Use:   "map",
		Short: "Show the OSD and PG placement map",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			clusterMap, err := client.clusterMap(cmd.Context())
			if err != nil {
				return err
			}
			printCLIClusterMap(clusterMap)
			return nil
		},
	})
	return cluster
}

func newPoolCommand(opts *cliOptions) *cobra.Command {
	pool := &cobra.Command{Use: "pool", Short: "Manage storage pools"}
	pool.AddCommand(&cobra.Command{
		Use:   "list",
		Short: "List pools",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			response, err := client.listPools(cmd.Context())
			if err != nil {
				return err
			}
			printCLIPools(response.GetPi())
			return nil
		},
	})

	var name, failureDomain, mode string
	var pgCount, pgSize int32
	create := &cobra.Command{
		Use:   "create",
		Short: "Create a pool",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if mode != "mutable" && mode != "immutable" {
				return fmt.Errorf("--mode must be mutable or immutable")
			}
			if strings.TrimSpace(name) == "" {
				return fmt.Errorf("--name is required")
			}
			if pgCount <= 0 || pgSize <= 0 {
				return fmt.Errorf("--pg-count and --pg-size must be greater than zero")
			}
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			poolMode := msg.PoolMode_MUTABLE
			if mode == "immutable" {
				poolMode = msg.PoolMode_IMMUTABLE
			}
			response, err := client.createPool(cmd.Context(), name, pgCount, pgSize, failureDomain, poolMode)
			if err != nil {
				return err
			}
			if response.GetErrorcode() != 0 {
				return fmt.Errorf("pool creation rejected: %s", response.GetErrorcode().String())
			}
			fmt.Printf("pool %q created (id=%d)\n", name, response.GetPoolid())
			return nil
		},
	}
	create.Flags().StringVar(&name, "name", "", "pool name")
	create.Flags().StringVar(&mode, "mode", "mutable", "pool semantics: mutable or immutable")
	create.Flags().Int32Var(&pgCount, "pg-count", 0, "number of placement groups")
	create.Flags().Int32Var(&pgSize, "pg-size", 3, "replica count per placement group")
	create.Flags().StringVar(&failureDomain, "failure-domain", "osd", "failure domain")
	pool.AddCommand(create)

	var deleteName string
	remove := &cobra.Command{
		Use:   "delete",
		Short: "Delete a pool",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if strings.TrimSpace(deleteName) == "" {
				return fmt.Errorf("--name is required")
			}
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			response, err := client.deletePool(cmd.Context(), deleteName)
			if err != nil {
				return err
			}
			if !response.GetOk() {
				return fmt.Errorf("pool %q was not deleted", deleteName)
			}
			fmt.Printf("pool %q deleted\n", deleteName)
			return nil
		},
	}
	remove.Flags().StringVar(&deleteName, "name", "", "pool name")
	pool.AddCommand(remove)
	return pool
}

func newOSDCommand(opts *cliOptions) *cobra.Command {
	osd := &cobra.Command{Use: "osd", Short: "Inspect and change OSD state"}
	var detail bool
	list := &cobra.Command{
		Use:   "list",
		Short: "List OSDs",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			response, err := client.osdMap(cmd.Context())
			if err != nil {
				return err
			}
			if response.GetErrorcode() != 0 {
				return fmt.Errorf("OSD map request rejected: %s", response.GetErrorcode().String())
			}
			printCLIOSDs(response.GetOsds(), detail)
			return nil
		},
	}
	list.Flags().BoolVar(&detail, "detail", false, "include shard and port details")
	osd.AddCommand(list)

	osd.AddCommand(newOSDStateCommand(opts, "in", "Mark an OSD in", true))
	osd.AddCommand(newOSDStateCommand(opts, "out", "Mark an OSD out", false))
	return osd
}

func newOSDStateCommand(opts *cliOptions, name, short string, in bool) *cobra.Command {
	return &cobra.Command{
		Use:   name + " <osd-id>",
		Short: short,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 32)
			if err != nil || id <= 0 {
				return fmt.Errorf("invalid OSD id %q", args[0])
			}
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			if in {
				response, err := client.setOsdIn(cmd.Context(), int32(id))
				if err != nil {
					return err
				}
				if !response.GetOk() {
					return fmt.Errorf("OSD %d was not marked in", id)
				}
			} else {
				response, err := client.setOsdOut(cmd.Context(), int32(id))
				if err != nil {
					return err
				}
				if !response.GetOk() {
					return fmt.Errorf("OSD %d was not marked out", id)
				}
			}
			fmt.Printf("OSD %d marked %s\n", id, name)
			return nil
		},
	}
}

func newPGCommand(opts *cliOptions) *cobra.Command {
	pg := &cobra.Command{Use: "pg", Short: "Inspect placement groups"}
	pg.AddCommand(&cobra.Command{
		Use:   "list",
		Short: "List placement groups and replicas",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			response, err := client.pgMap(cmd.Context())
			if err != nil {
				return err
			}
			printCLIPGs(response)
			return nil
		},
	})
	return pg
}

func newTUICommand(opts *cliOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "tui",
		Short: "Open the interactive cluster dashboard",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			return runDashboard(client)
		},
	}
}
