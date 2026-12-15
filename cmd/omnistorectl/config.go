package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v2"
	msg "monitor/transport/protocol/generated"
)

func newConfigCommand(opts *cliOptions) *cobra.Command {
	root := &cobra.Command{Use: "config", Short: "Manage desired cluster configuration"}
	call := func(cmd *cobra.Command, request *msg.ConfigRequest) (*msg.ConfigResponse, error) {
		client, err := clientFromOptions(opts)
		if err != nil {
			return nil, err
		}
		response, err := client.request(cmd.Context(), &msg.Request{Union: &msg.Request_ConfigRequest{ConfigRequest: request}})
		if err != nil {
			return nil, err
		}
		result := response.GetConfigResponse()
		if result == nil {
			return nil, fmt.Errorf("monitor did not return a configuration response")
		}
		return result, nil
	}
	submit := func(cmd *cobra.Command, changes []*msg.ConfigMutation) error {
		response, err := call(cmd, &msg.ConfigRequest{Operation: msg.ConfigRequest_APPLY, Changes: changes})
		if err != nil {
			return err
		}
		return json.NewEncoder(cmd.OutOrStdout()).Encode(response)
	}
	root.AddCommand(
		&cobra.Command{Use: "set <scope> <key> <value>", Args: cobra.ExactArgs(3), RunE: func(cmd *cobra.Command, args []string) error {
			return submit(cmd, []*msg.ConfigMutation{{Scope: args[0], Key: args[1], Operation: &msg.ConfigMutation_Value{Value: args[2]}}})
		}},
		&cobra.Command{Use: "unset <scope> <key>", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, args []string) error {
			return submit(cmd, []*msg.ConfigMutation{{Scope: args[0], Key: args[1], Operation: &msg.ConfigMutation_Unset{Unset: true}}})
		}},
		&cobra.Command{Use: "get <scope> <key>", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, args []string) error {
			response, err := call(cmd, &msg.ConfigRequest{Operation: msg.ConfigRequest_DUMP})
			if err != nil {
				return err
			}
			path := args[0] + "/" + args[1]
			value, ok := response.Values[path]
			if !ok {
				return fmt.Errorf("no explicit configuration for %s", path)
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), value)
			return err
		}},
		&cobra.Command{Use: "dump", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
			response, err := call(cmd, &msg.ConfigRequest{Operation: msg.ConfigRequest_DUMP})
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(response)
		}},
	)
	root.AddCommand(
		&cobra.Command{Use: "show <instance>", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
			response, err := call(cmd, &msg.ConfigRequest{Operation: msg.ConfigRequest_STATUS, Instance: args[0]})
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(response.Instances)
		}},
		&cobra.Command{Use: "status", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
			response, err := call(cmd, &msg.ConfigRequest{Operation: msg.ConfigRequest_STATUS})
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(response.Instances)
		}},
	)
	var settingsFile string
	var overrides []string
	apply := &cobra.Command{Use: "apply", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		path := settingsFile
		if !cmd.Flags().Changed("config") {
			path = os.Getenv("OMNISTORE_SETTINGS_FILE")
		}
		var data []byte
		if path != "" {
			var err error
			data, err = os.ReadFile(path)
			if err != nil {
				return err
			}
		}
		changes, err := resolveConfigChanges(data, os.Getenv("OMNISTORE_SETTINGS"), overrides)
		if err != nil {
			return err
		}
		return submit(cmd, changes)
	}}
	apply.Flags().StringVar(&settingsFile, "config", "", "YAML or JSON settings file")
	apply.Flags().StringArrayVar(&overrides, "set", nil, "Override scope/key=value (repeatable)")
	root.AddCommand(apply)
	return root
}

func resolveConfigChanges(file []byte, environment string, flags []string) ([]*msg.ConfigMutation, error) {
	merged := make(map[string]*msg.ConfigMutation)
	for _, input := range []struct {
		name string
		data []byte
	}{{"settings file", file}, {"OMNISTORE_SETTINGS", []byte(environment)}} {
		if len(input.data) == 0 {
			continue
		}
		changes, err := parseConfigChanges(input.data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", input.name, err)
		}
		for _, change := range changes {
			merged[change.Scope+"/"+change.Key] = change
		}
	}
	for _, flag := range flags {
		path, value, found := strings.Cut(flag, "=")
		scope, key, valid := strings.Cut(path, "/")
		if !found || !valid || scope == "" || key == "" || strings.Contains(key, "/") {
			return nil, fmt.Errorf("invalid --set %q; expected scope/key=value", flag)
		}
		merged[path] = &msg.ConfigMutation{Scope: scope, Key: key, Operation: &msg.ConfigMutation_Value{Value: value}}
	}
	if len(merged) == 0 {
		return nil, fmt.Errorf("no explicit configuration values were provided")
	}
	keys := make([]string, 0, len(merged))
	for key := range merged {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	changes := make([]*msg.ConfigMutation, 0, len(keys))
	for _, key := range keys {
		changes = append(changes, merged[key])
	}
	return changes, nil
}

func parseConfigChanges(data []byte) ([]*msg.ConfigMutation, error) {
	var scopes map[string]map[string]*string
	if err := yaml.UnmarshalStrict(data, &scopes); err != nil {
		return nil, err
	}
	var changes []*msg.ConfigMutation
	for scope, values := range scopes {
		for key, value := range values {
			if value == nil {
				return nil, fmt.Errorf("configuration %s/%s has a null value; use config unset", scope, key)
			}
			changes = append(changes, &msg.ConfigMutation{Scope: scope, Key: key, Operation: &msg.ConfigMutation_Value{Value: *value}})
		}
	}
	return changes, nil
}
