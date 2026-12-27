package main

import (
	"encoding/json"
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
	output   string
}

func newRootCommand() *cobra.Command {
	opts := &cliOptions{}
	root := &cobra.Command{
		Use:           "omnistorectl",
		Args:          cobra.NoArgs,
		Short:         "Manage an OmniStore cluster",
		SilenceErrors: true,
		SilenceUsage:  true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	root.PersistentFlags().StringVarP(&opts.config, "config", "c", "/etc/omnistore/omnistore.json", "monitor config file")
	root.PersistentFlags().StringArrayVarP(&opts.monitors, "monitor", "m", nil, "monitor endpoint (repeatable, host[:port])")
	root.PersistentFlags().StringVarP(&opts.output, "output", "o", "text", "query output format: text or json")
	root.PersistentPreRunE = func(_ *cobra.Command, _ []string) error {
		if opts.output != "text" && opts.output != "json" {
			return fmt.Errorf("--output must be text or json")
		}
		return nil
	}
	root.PersistentFlags().DurationVar(&opts.timeout, "timeout", 5*time.Second, "connection and request timeout")

	root.AddCommand(newClusterCommand(opts))
	root.AddCommand(newPoolCommand(opts))
	root.AddCommand(newOSDCommand(opts))
	root.AddCommand(newPGCommand(opts))
	root.AddCommand(newTUICommand(opts))
	root.AddCommand(newConfigCommand(opts))
	return root
}

func clientFromOptions(opts *cliOptions) (*monitorClient, error) {
	return newMonitorClient(opts.config, opts.monitors, opts.timeout)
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
			return opts.print(cmd, status, func() { printCLIClusterStatus(cmd.OutOrStdout(), status) })
		},
	})
	var detail bool
	clusterMap := &cobra.Command{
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
			return opts.print(cmd, clusterMap, func() { printCLIClusterMap(cmd.OutOrStdout(), clusterMap, detail) })
		},
	}
	clusterMap.Flags().BoolVar(&detail, "detail", false, "include OSD shard and port details")
	cluster.AddCommand(watchable(clusterMap, time.Second))
	cluster.AddCommand(newClusterFlagCommand(opts, "set", true), newClusterFlagCommand(opts, "unset", false))
	return cluster
}

func poolPolicy(mode, erasure string, size, writeAcks int32, sizeSet, acksSet bool) (int32, *msg.ReplicationPolicy, error) {
	if erasure != "" {
		if mode != "immutable" || acksSet {
			return 0, nil, fmt.Errorf("--ec requires --mode=immutable and cannot be combined with --write-acks")
		}
		layout := &msg.ErasurePolicy{Version: 1}
		switch erasure {
		case "2+1":
			layout.Data, layout.Parity = 2, 1
		case "4+2":
			layout.Data, layout.Parity = 4, 2
		case "8+2":
			layout.Data, layout.Parity = 8, 2
		default:
			return 0, nil, fmt.Errorf("--ec must be 2+1, 4+2 or 8+2")
		}
		width := int32(layout.Data + layout.Parity)
		if sizeSet && size != width {
			return 0, nil, fmt.Errorf("--pg-size must be %d for --ec=%s", width, erasure)
		}
		return width, &msg.ReplicationPolicy{Version: 3, Erasure: layout}, nil
	}
	if !acksSet {
		writeAcks = size
	} else if mode != "immutable" || (writeAcks != size && !(size == 3 && writeAcks == 2)) {
		return 0, nil, fmt.Errorf("--write-acks requires an immutable pool and either all replicas or two of three")
	}
	if mode != "immutable" {
		return size, nil, nil
	}
	if size > 3 {
		return 0, nil, fmt.Errorf("immutable replication supports --pg-size=1, 2 or 3")
	}
	version := uint32(1)
	if writeAcks != size {
		version = 2
	}
	return size, &msg.ReplicationPolicy{Version: version, Replicas: uint32(size), WriteAcks: uint32(writeAcks)}, nil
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
			return opts.print(cmd, response, func() { printCLIPools(cmd.OutOrStdout(), response.GetPi()) })
		},
	})

	var name, failureDomain, mode, erasure string
	var pgCount, pgSize, writeAcks int32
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
			size, policy, err := poolPolicy(mode, erasure, pgSize, writeAcks, cmd.Flags().Changed("pg-size"), cmd.Flags().Changed("write-acks"))
			if err != nil {
				return err
			}
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			poolMode := msg.PoolMode_MUTABLE
			if mode == "immutable" {
				poolMode = msg.PoolMode_IMMUTABLE
			}
			response, err := client.createPool(cmd.Context(), name, pgCount, size, failureDomain, poolMode, policy)
			if err != nil {
				return err
			}
			if response.GetErrorcode() != 0 {
				return fmt.Errorf("pool creation rejected: %s", response.GetErrorcode().String())
			}
			fmt.Fprintf(cmd.OutOrStdout(), "pool %q created (id=%d)\n", name, response.GetPoolid())
			return nil
		},
	}
	create.Flags().StringVar(&name, "name", "", "pool name")
	create.Flags().StringVar(&mode, "mode", "mutable", "pool semantics: mutable or immutable")
	create.Flags().Int32Var(&pgCount, "pg-count", 0, "number of placement groups")
	create.Flags().Int32Var(&pgSize, "pg-size", 3, "replica count per placement group")
	create.Flags().StringVar(&erasure, "ec", "", "immutable erasure layout: 2+1, 4+2 or 8+2 (sets --pg-size to K+M)")
	create.Flags().Int32Var(&writeAcks, "write-acks", 0, "durable acknowledgments for immutable writes (defaults to replica count)")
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
			fmt.Fprintf(cmd.OutOrStdout(), "pool %q deleted\n", deleteName)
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
			return opts.print(cmd, response, func() { printCLIOSDs(cmd.OutOrStdout(), response.GetOsds(), detail) })
		},
	}
	list.Flags().BoolVar(&detail, "detail", false, "include shard and port details")
	osd.AddCommand(watchable(list, 5*time.Second), newOSDConfigCommand(opts))

	osd.AddCommand(newOSDStateCommand(opts, "in", "Mark an OSD in", true))
	osd.AddCommand(newOSDStateCommand(opts, "out", "Mark an OSD out", false))
	osd.AddCommand(&cobra.Command{
		Use:   "register <uuid> <management-endpoint>",
		Short: "Preregister an OSD management endpoint with Monitor",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			reply, err := client.request(cmd.Context(), &msg.Request{Union: &msg.Request_RegisterOsdManagement{
				RegisterOsdManagement: &msg.RegisterOSDManagementRequest{Uuid: args[0], Endpoint: args[1]},
			}})
			if err != nil {
				return err
			}
			registration := reply.GetOsdManagementRegistration()
			if registration == nil {
				return fmt.Errorf("Monitor returned no OSD registration")
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), registration.GetUuid(), registration.GetEndpoint())
			return err
		},
	})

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
			fmt.Fprintf(cmd.OutOrStdout(), "OSD %d marked %s\n", id, name)
			return nil
		},
	}
}

func newPGCommand(opts *cliOptions) *cobra.Command {
	pg := &cobra.Command{Use: "pg", Short: "Manage placement groups"}
	pg.AddCommand(watchable(&cobra.Command{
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
			return opts.print(cmd, response, func() { printCLIPGs(cmd.OutOrStdout(), response) })
		},
	}, 5*time.Second), newPGReplicasCommand(opts), newPGMigrateCommand(opts))
	return pg
}

func newPGMigrateCommand(opts *cliOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "migrate POOL_ID PG_ID SOURCE_EPOCH TARGET_OSD [TARGET_OSD...]",
		Short: "Stage a planned Immutable PG migration (target order is significant)",
		Args:  cobra.MinimumNArgs(4),
		RunE: func(cmd *cobra.Command, args []string) error {
			pool, err := strconv.ParseInt(args[0], 10, 32)
			if err != nil || pool <= 0 {
				return fmt.Errorf("expected a positive pool ID")
			}
			pg, err := strconv.ParseUint(args[1], 10, 64)
			if err != nil {
				return fmt.Errorf("expected a nonnegative PG ID")
			}
			epoch, err := strconv.ParseUint(args[2], 10, 64)
			if err != nil || epoch == 0 || epoch == ^uint64(0) {
				return fmt.Errorf("expected a positive source epoch with a valid successor")
			}
			transition := &msg.StageImmutableTransitionRequest{PoolId: int32(pool), PgId: pg, SourceEpoch: epoch}
			for _, arg := range args[3:] {
				member, err := strconv.ParseInt(arg, 10, 32)
				if err != nil || member <= 0 {
					return fmt.Errorf("invalid target OSD ID %q", arg)
				}
				transition.TargetMembers = append(transition.TargetMembers, int32(member))
			}
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			response, err := client.stageImmutableTransition(cmd.Context(), transition)
			if err != nil {
				return err
			}
			return opts.print(cmd, response, func() {
				fmt.Fprintf(cmd.OutOrStdout(), "Staged immutable PG %d.%d for epoch %d; not yet published\n", pool, pg, response.GetTargetEpoch())
			})
		},
	}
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
			return runDashboard(cmd.Context(), client)
		},
	}
}

func (opts *cliOptions) print(cmd *cobra.Command, response interface{}, text func()) error {
	if opts.output == "json" {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(response)
	}
	text()
	return nil
}

func watchable(cmd *cobra.Command, defaultInterval time.Duration) *cobra.Command {
	var watch bool
	var interval time.Duration
	cmd.Flags().BoolVar(&watch, "watch", false, "refresh until interrupted")
	cmd.Flags().DurationVar(&interval, "interval", defaultInterval, "watch refresh interval")
	query := cmd.RunE
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		if !watch {
			return query(cmd, args)
		}
		if interval <= 0 {
			return fmt.Errorf("--interval must be positive")
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			if err := query(cmd, args); err != nil && cmd.Context().Err() == nil {
				return err
			}
			select {
			case <-cmd.Context().Done():
				return nil
			case <-ticker.C:
			}
		}
	}
	return cmd
}

func newClusterFlagCommand(opts *cliOptions, action string, enabled bool) *cobra.Command {
	return &cobra.Command{
		Use:   action + " <noout|no-rebalance>",
		Short: action + " a cluster flag",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			if err := client.setClusterFlag(cmd.Context(), args[0], enabled); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "%s %s\n", action, args[0])
			return nil
		},
	}
}

func newOSDConfigCommand(opts *cliOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "config <osd-id>",
		Short: "Show the Monitor-provided OSD configuration",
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
			response, err := client.osdConfig(cmd.Context(), int32(id))
			if err != nil {
				return err
			}
			return opts.print(cmd, response, func() { fmt.Fprintln(cmd.OutOrStdout(), response.GetConfig()) })
		},
	}
}

func newPGReplicasCommand(opts *cliOptions) *cobra.Command {
	var poolID int32
	cmd := &cobra.Command{
		Use:   "replicas",
		Short: "Show the number of PG replicas per OSD core",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if poolID < 0 {
				return fmt.Errorf("--pool-id must not be negative")
			}
			client, err := clientFromOptions(opts)
			if err != nil {
				return err
			}
			response, err := client.pgReplicas(cmd.Context(), poolID)
			if err != nil {
				return err
			}
			return opts.print(cmd, response, func() { printReplicaCounts(cmd.OutOrStdout(), response) })
		},
	}
	cmd.Flags().Int32Var(&poolID, "pool-id", 0, "filter by pool ID (0 means all pools)")
	return cmd
}
