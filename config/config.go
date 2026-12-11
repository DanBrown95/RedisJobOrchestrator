package config

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/DanBrown95/paramtag"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/spf13/viper"
)

// Utility function to get environment variables
func GetEnvVar(key, fallback string) string {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	return value
}

type Config struct {
	Redis struct {
		Address           string `ssm:"/redis-job-orchestrator/{{.Env}}/redis/address,decrypt"`
		StreamPrefix      string `mapstructure:"StreamPrefix"`
		ManagerStream     string `mapstructure:"ManagerStream"`
		ConsumerGroup     string `mapstructure:"ConsumerGroup"`
		AbortedJobsKey    string `mapstructure:"AbortedJobsKey"`
		ProcessCatalogKey string `mapstructure:"ProcessCatalogKey"`
	} `mapstructure:"Redis"`
	ReadBlockTimeoutSeconds int `mapstructure:"ReadBlockTimeoutSeconds"`
	MaxJobCount             int `mapstructure:"MaxJobCount"`
	StuckJobMaxAgeMinutes   int `mapstructure:"StuckJobMaxAgeMinutes"`
	JobRecordTTLHours       int `mapstructure:"JobRecordTTLHours"`
	ElasticSearch           struct {
		Index   string `mapstructure:"Index"`
		CloudId string `mapstructure:"CloudId"`
		APIKey  string `ssm:"/redis-job-orchestrator/{{.Env}}/elasticsearch/apiKey,decrypt"`
	} `mapstructure:"ElasticSearch"`
	ProcessCatalogRefreshSeconds int `mapstructure:"ProcessCatalogRefreshSeconds"`
}

var AppConfig Config

// ssmParams fills the {{.Env}} placeholder in the ssm struct tags.
type ssmParams struct {
	Env string
}

func loadSSMConfig() {
	ctx := context.Background()

	// Region and credentials come from the standard AWS environment variables and shared config files.
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		println("Failed to load AWS config: ", err.Error())
		os.Exit(1)
	}

	err = loadParameters(ctx, ssm.NewFromConfig(cfg), secretsmanager.NewFromConfig(cfg), GetEnvVar("ENV", "dev"))
	if err != nil {
		println("Failed to load config from SSM: ", err.Error())
		os.Exit(1)
	}
}

// loadParameters fills the ssm-tagged fields of AppConfig for env.
func loadParameters(ctx context.Context, ssmClient paramtag.SSMAPI, secretsClient paramtag.SecretsManagerAPI, env string) error {
	return paramtag.LoadWithParameters(ctx, ssmClient, secretsClient, &AppConfig, ssmParams{Env: env})
}

// LoadConfig loads ./config/appsettings.json, merges appsettings.<ENV>.json over it, then loads
// the SSM parameters.
func LoadConfig() error {
	if err := loadFiles("./config", GetEnvVar("ENV", "dev")); err != nil {
		return err
	}
	// load the ssm config last
	loadSSMConfig()
	return nil
}

// loadFiles reads dir/appsettings.json and merges dir/appsettings.<env>.json (if present) over it
// into AppConfig.
func loadFiles(dir, env string) error {
	v := viper.New()
	v.AddConfigPath(dir)

	// Read the default config file
	v.SetConfigName("appsettings")
	if err := v.ReadInConfig(); err != nil {
		return fmt.Errorf("fatal error reading default config: %w", err)
	}

	// Read the environment-specific config file (qa, prod, etc.); a missing one is not an error
	v.SetConfigName(fmt.Sprintf("appsettings.%s", strings.ToLower(env)))
	if err := v.MergeInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return fmt.Errorf("fatal error reading config for %s: %w", env, err)
		}
	}

	if err := v.Unmarshal(&AppConfig); err != nil {
		return fmt.Errorf("unable to unmarshal config into struct: %w", err)
	}
	return nil
}
