package config

import "github.com/kelseyhightower/envconfig"

type config struct {
	DatabaseURL           string `envconfig:"DATABASE_URL"`
	ToncenterURL          string `envconfig:"TONCENTER_URL"`
	ToncenterAPIKey       string `envconfig:"TONCENTER_API_KEY"`
	ConcurrentBlocks      int    `envconfig:"CONCURRENT_BLOCKS" default:"5"`
	UseBlockchainIndexer2 bool   `envconfig:"USE_BLOCKCHAIN_INDEXER2" default:"false"`
	PrintBps              bool   `envconfig:"PRINT_BPS" default:"false"`
	PrintPerf             bool   `envconfig:"PRINT_PERF" default:"false"`
	PrintIndexerPerf      bool   `envconfig:"PRINT_INDEXER_PERF" default:"false"`
	HostAPI               bool   `envconfig:"HOST_API" default:"true"`
}

var Config config

func init() {
	envconfig.MustProcess("", &Config)
}
