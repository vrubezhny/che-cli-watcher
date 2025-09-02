package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v2"
)

const DefaultCheckPeriodSeconds = 60
const DefaultActivityReportPeriodSeconds = 60
const DefaultRetryPeriodSeconds = 5
const DefaultRetryMaxCount = 5

var (
	warnedMissingPort   bool
	warnedMissingConfig bool
	activityChan        = make(chan struct{}, 1)
	lastActivityTime    time.Time
)

type Config struct {
	WatchedCommands             []string  `yaml:"watchedCommands"`
	CheckPeriodSeconds          int       `yaml:"checkPeriodSeconds"`
	ActivityReportPeriodSeconds int       `yaml:"activityReportPeriodSeconds"`
	RetryPeriodSeconds          int       `yaml:"retryPeriodSeconds"`
	RetryMaxCount               int       `yaml:"retryMaxCount"`
	_lastModTime                time.Time `json:"-"`
}

// Finds the che-cli-watcher's configuration file in:
// 1. Use explicit override by using "CLI_WATCHER_CONFIG" env. variable, or if not set then
// 2. Fallback to $HOME/.<binary> file, or if doesn't exist/isn't accessble then
// 3. Search upward from current working directory up to "PROJECTS_ROOT" directory, or
// 4. Otherwise, give up. Repeating the search on next run (thus waiting for a config to appear)
func getConfigPath() string {
	// 1. Use explicit override
	if configEnv := os.Getenv("CLI_WATCHER_CONFIG"); configEnv != "" {
		log.Printf("📁 Using config from CLI_WATCHER_CONFIG: %s", configEnv)
		return configEnv
	}

	execPath, _ := os.Executable()
	binaryName := filepath.Base(execPath)
	configFileName := "." + binaryName

	// 2. Fallback to $HOME/.<binary>
	if home := os.Getenv("HOME"); home != "" && home != "/" {
		homeCfg := filepath.Join(home, configFileName)
		if _, err := os.Stat(homeCfg); err == nil {
			log.Printf("📁 Found config in home directory: %s", homeCfg)
			return homeCfg
		}
	}

	// 3. Search upward from current working directory
	cwd, err := os.Getwd()
	if err == nil {
		projectsRoot := os.Getenv("PROJECTS_ROOT")
		if projectsRoot == "" {
			projectsRoot = "/projects"
		}

		dir := cwd
		for {
			try := filepath.Join(dir, configFileName)
			if _, err := os.Stat(try); err == nil {
				log.Printf("📁 Found config at: %s", try)
				return try
			}

			if dir == projectsRoot || dir == "/" {
				break
			}

			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}

	// 4. Give up
	log.Printf("⚠️  No configuration file found. Set CHE_CLI_WATCHER_CONFIG or place .%s in your project or home directory.", binaryName)
	return ""
}

func loadConfig(path string, current *Config) (*Config, error) {
	info, err := os.Stat(path)
	if os.IsNotExist(err) {
		if current != nil {
			log.Printf("❌ Config file at %s was removed, stopping config-based detection", path)
		} else if !warnedMissingConfig {
			log.Printf("⏳ Config file not found at %s, waiting for it to appear...", path)
			warnedMissingConfig = true
		}
		return nil, nil // <--- This is the key change!
	} else if err != nil {
		// Other unexpected error
		return current, fmt.Errorf("failed to stat config file: %w", err)
	}

	if warnedMissingConfig {
		log.Printf("✅ Config file appeared at %s", path)
		warnedMissingConfig = false
	}

	if current != nil && !info.ModTime().After(current._lastModTime) {
		return current, nil // no change
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return current, fmt.Errorf("failed to read config file: %w", err)
	}

	var newCfg Config
	if err := yaml.Unmarshal(data, &newCfg); err != nil {
		return current, fmt.Errorf("failed to parse config file: %w", err)
	}

	newCfg._lastModTime = info.ModTime()
	log.Printf("Config reloaded. Detecting active commands: %v...", newCfg.WatchedCommands)

	return &newCfg, nil
}

func isWatchedProcessRunning(watched []string) (bool, string) {
	procDirs, _ := os.ReadDir("/proc")
	for _, f := range procDirs {
		if !f.IsDir() || !isNumeric(f.Name()) {
			continue
		}
		cmdline, err := os.ReadFile(filepath.Join("/proc", f.Name(), "cmdline"))
		if err != nil || len(cmdline) == 0 {
			continue
		}
		parts := strings.Split(string(cmdline), "\x00")
		cmd := filepath.Base(parts[0])
		for _, target := range watched {
			if cmd == target {
				return true, cmd
			}
		}
	}
	return false, ""
}

func isNumeric(s string) bool {
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func sendActivity() bool {
	port := os.Getenv("MACHINE_EXEC_PORT")
	if port == "" {
		if !warnedMissingPort {
			log.Printf("⚠️  MACHINE_EXEC_PORT environment variable is not set — cannot report activity")
			warnedMissingPort = true
		}
		return false
	}

	url := fmt.Sprintf("http://127.0.0.1:%s/activity/tick", port)
	resp, err := http.Post(url, "application/json", nil)
	if err != nil {
		log.Printf("Failed to tick activity: %v", err)
		return false
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		log.Printf("Unexpected response when ticking activity: %s", resp.Status)
		return false
	}

	log.Printf("✅ Activity tick sent to %s", url)
	warnedMissingPort = false
	return true
}

func activityReporter(configPath string) {
	var cfg *Config
	var lastActivityTime time.Time
	var pendingActivity bool

	ticker := time.NewTicker(60 * time.Second) // default interval
	defer ticker.Stop()

	for {
		select {
		case <-activityChan:
			pendingActivity = true

		case <-ticker.C:
			// Reload config
			var err error
			cfg, err = loadConfig(configPath, cfg)
			if err != nil {
				log.Printf("Activity reporter: failed to reload config: %v", err)
				continue
			}

			if cfg == nil {
				continue
			}

			// Adjust ticker duration if config changed
			ticker.Stop()
			reportPeriod := time.Duration(cfg.ActivityReportPeriodSeconds) * time.Second
			if reportPeriod <= 0 {
				reportPeriod = time.Duration(DefaultActivityReportPeriodSeconds) * time.Second
			}
			ticker = time.NewTicker(reportPeriod)

			if !pendingActivity {
				continue
			}

			if time.Since(lastActivityTime) < reportPeriod {
				continue // throttle: not time yet
			}

			// Retry logic with linear backoff
			retries := cfg.RetryMaxCount
			if retries <= 0 {
				retries = DefaultRetryMaxCount
			}

			baseDelay := time.Duration(cfg.RetryPeriodSeconds) * time.Second
			if baseDelay <= 0 {
				baseDelay = DefaultRetryPeriodSeconds * time.Second
			}

			var success bool
			for i := 0; i < retries; i++ {
				if sendActivity() {
					success = true
					break
				}
				if i < retries-1 {
					delay := time.Duration(i+1) * baseDelay // linear backoff
					log.Printf("⏳ Retry %d/%d failed. Retrying in %s...", i+1, retries, delay)
					time.Sleep(delay)
				} else {
					log.Printf("⏳ Retry %d/%d failed.", i+1, retries)
				}
			}

			if success {
				lastActivityTime = time.Now()
			} else {
				log.Printf("❌ All %d activity reporting attempts failed.", retries)
			}

			// Clear the pending flag either way
			pendingActivity = false
		}
	}
}

func usage() {
	execPath, err := os.Executable()
	binaryName := "che-cli-watcher"
	if err == nil {
		binaryName = filepath.Base(execPath)
	}

	fmt.Printf(`CLI Watcher — Keeps your Che DevSpaces workspace active during long-running CLI tasks

This tool monitors selected long-lived CLI processes and prevents the workspace from idling
by periodically reporting activity to the DevSpaces agent.

Configuration:
  Create a YAML config file at: ~/.%s

Example config (~/.%s):

watchedCommands:
  - ra-aid
  - oc
  - odo
  - helm
  - func
checkPeriodSeconds: 60
activityReportPeriodSeconds: 60
retryPeriodSeconds: 5
retryCount: 5

Config fields:
  watchedCommands              List of command names to monitor (long-running only)
  checkPeriodSeconds           How often to check for running commands (default: 60 seconds)
  activityReportPeriodSeconds  Minimum interval between activity reports (default: 60 seconds)
  retryPeriodSeconds           Delay between retries if activity reporting fails (default: 5 seconds)
  retryCount                   Number of retry attempts for failed activity reports (default: 5)

Notes:
  - The config file is automatically reloaded when created or modified.
  - Commands like 'sleep', 'ra-aid', 'helm', or 'odo' are good examples of long-running tasks to watch.
  - Short-lived commands are ignored — this tool is optimized to avoid unnecessary workspace wakeups.
`, binaryName, binaryName)
}

func main() {
	if len(os.Args) > 1 && (os.Args[1] == "--help" || os.Args[1] == "-h") {
		usage()
		os.Exit(0)
	}

	if os.Getenv("MACHINE_EXEC_PORT") == "" {
		log.Printf("⚠️  MACHINE_EXEC_PORT is not set. The watcher will not be able to tick activity until it's available.")
	}

	configPath := getConfigPath()

	var cfg *Config
	var err error

	log.Println("Started CLI activity watcher...")

	// Start activity reporting goroutine
	go activityReporter(configPath)

	for {
		cfg, err = loadConfig(configPath, cfg)
		if err != nil {
			log.Fatalf("Failed to load config: %v", err)
		}

		if cfg != nil {
			found, name := isWatchedProcessRunning(cfg.WatchedCommands)
			if found {
				log.Printf("Detected active command: %s — keeping workspace alive", name)

				// Signal activity, but non-blocking
				select {
				case activityChan <- struct{}{}:
				default:
					// Already have pending activity signal
				}
			}
		}

		interval := DefaultCheckPeriodSeconds * time.Second
		if cfg != nil && cfg.CheckPeriodSeconds > 0 {
			interval = time.Duration(cfg.CheckPeriodSeconds) * time.Second
		}
		time.Sleep(interval)
	}
}
