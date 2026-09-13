/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
)

const (
	defaultEtcdStartTimeout = "5s"
	defaultEtcdMaxTTL       = "5s"

	defaultEtcdMasterRetryInterval = "5s"

	defaultRecheckPGInterval = "5s"

	defaultLogPath               = "/var/log/omnistore/monitor.log"
	defaultLogLevel              = "info"
	defaultMonitorHostName       = "fbmonitor"
	defaultMonitorAddress        = "127.0.0.1"
	defaultMonitorPort           = 3333
	defaultPrometheusMonitorPort = 3332
	defaultEtcdServerPort        = 2379
	defaultEtcdPort              = 2380
)

// TODO: where should we keep all these keys?
const (
	// Input
	ConfigPoolsKeyPrefix         = "/config/pools/"
	ConfigClusterStatesKeySuffix = "/cluster/states/"
	ConfigOSDMapKey              = "/osd/osdmap"
	ConfigTopologyKeyPrefix      = "/config/topology/"
	ConfigHostsPrefix            = ConfigTopologyKeyPrefix + "hosts/"
	ConfigRacksPrefix            = ConfigTopologyKeyPrefix + "racks/"
	ConfigRootsPrefix            = ConfigTopologyKeyPrefix + "roots/"
	ConfigStateKey               = ConfigClusterStatesKeySuffix + "state"
	ClusterUnprocessedEvKey      = "/cluster/unprocessedev"
)

// Config types.
type Config struct {
	Monitors           []string `json:"monitors"`
	MonHost            []string `json:"mon_host"`
	EtcdServer         []string `json:"etcd_server"`
	EtcdName           string   `json:"etcd_name"`
	EtcdInitialCluster string   `json:"etcd_initial_cluster"`
	EtcdACUrls         []string `json:"etcd_advertise_client_urls"`
	EtcdAPUrls         []string `json:"etcd_advertise_peer_urls"`
	EtcdLPUrls         []string `json:"etcd_listen_peer_urls"`
	EtcdLCUrls         []string `json:"etcd_listen_client_urls"`
	EtcdPrefix         string   `json:"etcd_prefix"`
	EtcdStartTimeout   string   `json:"etcd_start_timeout"` // In seconds.
	EtcdMaxTTL         string   `json:"etcd_max_ttl"`

	ElectionMasterKey       string `json:"election_master_key"`
	EtcdMasterRetryInterval string `json:"etcd_master_retry_interval"`
	LogPath                 string `json:"log_path"`
	LogLevel                string `json:"log_level"` // "info", "warn", "error"
	HostName                string `json:"hostname"`
	Address                 string `json:"mon_rpc_address"`
	DataDir                 string `json:"data_dir"`
	Port                    int    `json:"mon_rpc_port"`
	PrometheusPort          int    `json:"prometheus_port"`
	MetricsAddress          string `json:"metrics_address"`
	ProfilingEnabled        bool   `json:"profiling_enabled"`
}

// CONFIG parsed.
var CONFIG Config

// SetupConfig parse and check config file.
func SetupConfig(configFilePath string, monitorId string) {
	marshalJsonConfig(configFilePath, monitorId)
}

func marshalJsonConfig(configFilePath string, monitorId string) error {
	data, err := os.ReadFile(configFilePath)
	if err != nil {
		panic("Cannot open " + configFilePath)
	}
	var c Config
	err = json.Unmarshal([]byte(data), &c)
	if err != nil {
		panic("load config file error: " + err.Error())
	}

	validate(&c)

	// setup CONFIG with defaults if necessary.
	c.EtcdStartTimeout = Ternary(c.EtcdStartTimeout == "", defaultEtcdStartTimeout, c.EtcdStartTimeout).(string)
	c.EtcdMaxTTL = Ternary(c.EtcdMaxTTL == "", defaultEtcdMaxTTL, c.EtcdMaxTTL).(string)

	c.EtcdMasterRetryInterval = Ternary(c.EtcdMasterRetryInterval == "", defaultEtcdMasterRetryInterval, c.EtcdMasterRetryInterval).(string)
	c.LogPath = Ternary(c.LogPath == "", defaultLogPath, c.LogPath).(string)
	c.LogLevel = Ternary(c.LogLevel == "", defaultLogLevel, c.LogLevel).(string)

	c.EtcdServer = []string{}
	c.EtcdACUrls = []string{}
	c.EtcdAPUrls = []string{}
	c.EtcdLPUrls = []string{}
	c.EtcdLCUrls = []string{}
	initialCluster := make([]string, 0, len(c.Monitors))

	for i := range c.Monitors {
		initialCluster = append(initialCluster, fmt.Sprintf("%s=http://%s:%d", c.Monitors[i], c.MonHost[i], defaultEtcdPort))
		if c.Monitors[i] == monitorId {
			c.EtcdName = c.Monitors[i]
			c.HostName = c.Monitors[i]
			curl := fmt.Sprintf("http://%s:%d", c.MonHost[i], defaultEtcdServerPort)
			c.EtcdACUrls = append(c.EtcdACUrls, curl)
			url := fmt.Sprintf("http://%s:%d", c.MonHost[i], defaultEtcdPort)
			c.EtcdAPUrls = append(c.EtcdAPUrls, url)
			// The advertise URLs may use Docker DNS names, but embedded etcd
			// requires IP addresses for its local listen/bind URLs.
			c.EtcdLPUrls = append(c.EtcdLPUrls, fmt.Sprintf("http://0.0.0.0:%d", defaultEtcdPort))

			c.EtcdLCUrls = append(c.EtcdLCUrls, fmt.Sprintf("http://0.0.0.0:%d", defaultEtcdServerPort))
			c.Address = c.MonHost[i]

		}
		server := fmt.Sprintf("%s:%d", c.MonHost[i], defaultEtcdServerPort)
		c.EtcdServer = append(c.EtcdServer, server)
	}
	c.EtcdInitialCluster = strings.Join(initialCluster, ",")

	if c.Port == 0 {
		c.Port = defaultMonitorPort
	}

	if c.PrometheusPort == 0 {
		c.PrometheusPort = defaultPrometheusMonitorPort
	}

	if c.MetricsAddress == "" {
		c.MetricsAddress = "0.0.0.0"
	}

	if len(c.DataDir) == 0 {
		c.DataDir = "/var/lib/omnistore/mon_" + c.HostName
	}

	if len(c.ElectionMasterKey) == 0 {
		c.ElectionMasterKey = "omnistore_monitor_election"
	}

	CONFIG = c
	return nil
}

func validate(config *Config) {
	if len(config.Monitors) == 0 {
		panic("Monitors invalid")
	}

	if len(config.MonHost) == 0 {
		panic("MonHost invalid")
	}

	if len(config.Monitors) != len(config.MonHost) {
		panic("Monitors and MonHost invalid")
	}
}

// Ternary is mimic `?:` operator
// Need type assertion to convert output to expected type
func Ternary(IF bool, THEN interface{}, ELSE interface{}) interface{} {
	if IF {
		return THEN
	} else {
		return ELSE
	}
}

// Duration wrapper.
type Duration struct {
	time.Duration
}

// UnmarshalText for toml to time.Duration.
func (d *Duration) UnmarshalText(text []byte) error {
	var err error
	d.Duration, err = time.ParseDuration(string(text))
	if err != nil {
		return fmt.Errorf("parse duration %q: %w", string(text), err)
	}
	return nil
}
