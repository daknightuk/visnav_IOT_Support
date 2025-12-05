package cmd

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"
	"github.com/libdyson-wg/opendyson/devices"
	"github.com/libdyson-wg/opendyson/internal/config"
	"github.com/libdyson-wg/opendyson/internal/shell"
	"github.com/spf13/cobra"
)

var (
	visnavResetConfig bool
)

const haDiscoveryPrefix = "homeassistant"

var (
	discoveryOnce sync.Map // serial -> bool
	logMu         sync.Mutex
)

const maxLogBytes = 4096 // prevents console spam

// visnavCmd
// 1) Loads (or creates) an encrypted local MQTT config
// 2) Logs into Dyson (OTP) using existing opendyson flow
// 3) Finds RB03 devices
// 4) Subscribes to IoT MQTT topics for each RB03
// 5) Rebroadcasts all payloads to the local MQTT broker using Dyson/<SERIAL>/...
// 6) Publishes HA-friendly retained topics per serial:
//    - Dyson/<SERIAL>/state       (JSON summary)
//    - Dyson/<SERIAL>/battery     (number string)
//    - Dyson/<SERIAL>/state_text  (plain string)
// 7) Publishes MQTT Discovery config so HA auto-creates sensors per serial.
var visnavCmd = &cobra.Command{
	Use:   "visnav",
	Short: "Bridge Dyson RB03 IoT MQTT topics to your local MQTT broker",
	RunE: func(cmd *cobra.Command, args []string) error {
		fmt.Println("=== OpenDyson VisNav Bridge (RB03) ===")

		//
		// 0) Load or create local MQTT settings (encrypted)
		//
		settings, err := ensureVisNavSettings(visnavResetConfig)
		if err != nil {
			return err
		}

		//
		// 0.1) Connect to local MQTT broker (prompt again only if connect fails)
		//
		local, err := connectLocalBroker(settings)
		if err != nil {
			fmt.Printf("Cannot connect to local MQTT broker (%s): %v\n", settings.MQTTServer, err)
			fmt.Println("Re-entering MQTT settings...\n")

			settings, err = promptVisNavSettings()
			if err != nil {
				return err
			}
			if err := config.SetVisNavSettings(settings); err != nil {
				return err
			}
			local, err = connectLocalBroker(settings)
			if err != nil {
				return fmt.Errorf("still cannot connect to local MQTT broker after reconfigure: %w", err)
			}
		}
		defer local.Disconnect(250)

		fmt.Printf("Local MQTT connected: %s\n\n", normalizeBroker(settings.MQTTServer))

		//
		// 1) LOGIN (same as opendyson login)
		//
		if err := funcs.Login(); err != nil {
			fmt.Println("Login failed or skipped; continuing in case cached token is valid.")
			fmt.Printf("Login error: %v\n\n", err)
		} else {
			fmt.Println("Login completed.\n")
		}

		//
		// 2) FETCH DEVICES (same as opendyson devices)
		//
		ds, err := funcs.GetDevices()
		if err != nil {
			return fmt.Errorf("failed to fetch devices: %w", err)
		}

		//
		// 3) FILTER RB03 DEVICES
		//
		var rb03 []devices.Device
		for _, d := range ds {
			if d.GetModel() == "RB03" {
				rb03 = append(rb03, d)
			}
		}

		if len(rb03) == 0 {
			fmt.Println("No RB03 devices found.")
			return nil
		}

		fmt.Printf("Found %d RB03 device(s):\n", len(rb03))
		for _, d := range rb03 {
			fmt.Printf("- %s (%s)\n", d.GetName(), d.GetSerial())
		}
		fmt.Println()

		//
		// 4) Subscribe to IoT topics and rebroadcast to local MQTT
		//
		for _, d := range rb03 {
			serial := d.GetSerial()
			name := d.GetName()

			cd, ok := d.(devices.ConnectedDevice)
			if !ok {
				fmt.Printf("Skipping %s (%s): not a connected device\n", name, serial)
				continue
			}

			// Publish HA discovery (retained) once per serial so HA auto-creates sensors
			publishHADiscovery(local, serial)

			// Use cloud IoT mode (WSS)
			cd.SetMode(devices.ModeIoT)

			fmt.Printf("Subscribing to IoT topics for %s (%s)...\n", name, serial)

			// Most command topics look like: 277/<SERIAL>/command
			// We can wildcard subscribe: 277/<SERIAL>/#
			base := strings.TrimSuffix(cd.CommandTopic(), "/command")
			wild := base + "/#"

			fmt.Printf("  - %s -> %s\n", wild, mapLocalTopic(wild))

			err := cd.SubscribeRawWithTopic(wild, func(topic string, payload []byte) {
				localTopic := mapLocalTopic(topic)

				// Log each IoT message and the forwarded local MQTT publish
				logBridge(topic, localTopic, payload)

				// Publish raw messages unchanged (cloud JSON untouched)
				local.Publish(localTopic, 0, false, payload)

				// Publish HA-friendly retained topics for status messages
				maybePublishStateAndBattery(local, localTopic, payload)
			})
			if err != nil {
				// Fallback to known topics if wildcard isn't accepted.
				fmt.Printf("  (Wildcard subscribe failed: %v)\n", err)
				fmt.Println("  Falling back to status/fault/command topics...")

				topics := []string{
					cd.StatusTopic(),
					cd.FaultTopic(),
					cd.CommandTopic(),
				}

				for _, tpc := range topics {
					tpc := tpc // capture
					localTopic := mapLocalTopic(tpc)
					fmt.Printf("  - %s -> %s\n", tpc, localTopic)

					// Status needs derived retained topics; command/fault just raw
					if strings.HasSuffix(tpc, "/status") {
						if err2 := cd.SubscribeRaw(tpc, func(payload []byte) {
							logBridge(tpc, localTopic, payload)
							local.Publish(localTopic, 0, false, payload)
							maybePublishStateAndBattery(local, localTopic, payload)
						}); err2 != nil {
							return fmt.Errorf("subscribe failed for %s (%s) topic %s: %w", name, serial, tpc, err2)
						}
					} else {
						if err2 := cd.SubscribeRaw(tpc, func(payload []byte) {
							logBridge(tpc, localTopic, payload)
							local.Publish(localTopic, 0, false, payload)
						}); err2 != nil {
							return fmt.Errorf("subscribe failed for %s (%s) topic %s: %w", name, serial, tpc, err2)
						}
					}
				}
			}
		}

		fmt.Println()
		fmt.Println("Bridge is running. Press Ctrl+C to exit.")

		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGTERM, os.Interrupt)
		<-sig

		fmt.Println("\nStopping...")
		time.Sleep(250 * time.Millisecond)
		return nil
	},
}

func init() {
	visnavCmd.Flags().BoolVar(&visnavResetConfig, "reset", false, "Reset local MQTT settings (re-prompt and overwrite encrypted config)")
	rootCmd.AddCommand(visnavCmd)
}

func ensureVisNavSettings(forceReset bool) (config.VisNavSettings, error) {
	if forceReset {
		s, err := promptVisNavSettings()
		if err != nil {
			return s, err
		}
		if err := config.SetVisNavSettings(s); err != nil {
			return s, err
		}
		return s, nil
	}

	s, err := config.GetVisNavSettings()
	if err == nil {
		return s, nil
	}

	if errors.Is(err, config.ErrVisNavConfigNotFound) {
		fmt.Println("First run: local MQTT settings not found.")
		s, err = promptVisNavSettings()
		if err != nil {
			return s, err
		}
		if err := config.SetVisNavSettings(s); err != nil {
			return s, err
		}
		return s, nil
	}

	return s, err
}

func promptVisNavSettings() (config.VisNavSettings, error) {
	s := config.VisNavSettings{}

	server, err := shell.PromptForInput("MQTT Server (IP/host or tcp://host:port): ")
	if err != nil {
		return s, err
	}

	username, err := shell.PromptForInput("MQTT Username (blank for none): ")
	if err != nil {
		return s, err
	}

	password := ""
	if strings.TrimSpace(username) != "" {
		password, err = shell.PromptForPassword("MQTT Password: ")
		if err != nil {
			return s, err
		}
	}

	s.MQTTServer = strings.TrimSpace(server)
	s.Username = strings.TrimSpace(username)
	s.Password = password
	return s, nil
}

func connectLocalBroker(s config.VisNavSettings) (paho.Client, error) {
	broker := normalizeBroker(s.MQTTServer)
	if broker == "" {
		return nil, fmt.Errorf("MQTT server is empty")
	}

	opts := paho.NewClientOptions()
	opts.AddBroker(broker)
	opts.SetClientID("opendyson-visnav-" + uuid.NewString())

	if s.Username != "" {
		opts.SetUsername(s.Username)
		opts.SetPassword(s.Password)
	}

	opts.SetAutoReconnect(true)

	c := paho.NewClient(opts)
	t := c.Connect()
	if !t.WaitTimeout(8 * time.Second) {
		return nil, fmt.Errorf("timeout connecting to broker")
	}
	if err := tokenErr(t); err != nil {
		return nil, err
	}
	return c, nil
}

func tokenErr(t paho.Token) error {
	if t == nil {
		return nil
	}
	if err := t.Error(); err != nil {
		return err
	}
	return nil
}

func normalizeBroker(in string) string {
	s := strings.TrimSpace(in)
	if s == "" {
		return ""
	}

	if !strings.Contains(s, "://") {
		s = "tcp://" + s
	}

	u, err := url.Parse(s)
	if err != nil {
		if strings.HasPrefix(s, "tcp://") {
			return s
		}
		return "tcp://" + s
	}

	if u.Port() == "" && (u.Scheme == "tcp" || u.Scheme == "mqtt") {
		u.Host = u.Hostname() + ":1883"
	}

	if u.Scheme == "mqtt" {
		u.Scheme = "tcp"
	}

	return u.String()
}

// mapLocalTopic converts Dyson cloud topics into local HA-friendly topics.
// Cloud example: 277/<SERIAL>/status
// Local example: Dyson/<SERIAL>/status
func mapLocalTopic(cloudTopic string) string {
	topic := strings.TrimSpace(cloudTopic)
	topic = strings.TrimPrefix(topic, "/")
	if topic == "" {
		return "Dyson/unknown/raw"
	}

	parts := strings.Split(topic, "/")

	// Expected: 277/<SERIAL>/<TYPE>[/...]
	if len(parts) >= 3 && parts[0] == "277" {
		serial := parts[1]
		rest := strings.Join(parts[2:], "/")
		if serial == "" {
			serial = "unknown"
		}
		if rest == "" {
			rest = "raw"
		}
		return "Dyson/" + serial + "/" + rest
	}

	// If topic looks like */277/<SERIAL>/...
	for i := 0; i+2 < len(parts); i++ {
		if parts[i] == "277" {
			serial := parts[i+1]
			rest := strings.Join(parts[i+2:], "/")
			if serial == "" {
				serial = "unknown"
			}
			if rest == "" {
				rest = "raw"
			}
			return "Dyson/" + serial + "/" + rest
		}
	}

	return "Dyson/unknown/raw/" + strings.ReplaceAll(topic, " ", "_")
}

type stateSummary struct {
	Time               string `json:"time,omitempty"`
	Msg                string `json:"msg,omitempty"`
	CurrentState       string `json:"currentState,omitempty"`
	OldState           string `json:"oldState,omitempty"`
	NewState           string `json:"newState,omitempty"`
	DisplayState       string `json:"displayState,omitempty"`
	BatteryChargeLevel int    `json:"batteryChargeLevel,omitempty"`
}

// maybePublishStateAndBattery publishes HA-friendly retained values for status messages.
func maybePublishStateAndBattery(local paho.Client, localTopic string, payload []byte) {
	if !strings.Contains(localTopic, "/status") {
		return
	}

	parts := strings.Split(strings.TrimPrefix(strings.TrimSpace(localTopic), "/"), "/")
	if len(parts) < 3 || parts[0] != "Dyson" {
		return
	}
	serial := parts[1]
	if serial == "" {
		return
	}

	var m map[string]any
	if err := json.Unmarshal(payload, &m); err != nil {
		return
	}

	getStr := func(key string) string {
		if v, ok := m[key]; ok {
			if s, ok := v.(string); ok {
				return s
			}
		}
		return ""
	}
	getInt := func(key string) int {
		if v, ok := m[key]; ok {
			switch t := v.(type) {
			case float64:
				return int(t)
			case int:
				return t
			case int64:
				return int(t)
			}
		}
		return 0
	}

	msg := getStr("msg")
	oldState := getStr("oldstate")
	newState := getStr("newstate")
	currentState := getStr("state")
	batt := getInt("batteryChargeLevel")

	display := ""
	if newState != "" {
		display = newState
	} else if currentState != "" {
		display = currentState
	} else if oldState != "" {
		display = oldState
	}

	summary := stateSummary{
		Time:               getStr("time"),
		Msg:                msg,
		CurrentState:       currentState,
		OldState:           oldState,
		NewState:           newState,
		DisplayState:       display,
		BatteryChargeLevel: batt,
	}

	if b, err := json.Marshal(summary); err == nil {
		local.Publish("Dyson/"+serial+"/state", 0, true, b)
	}
	if batt > 0 {
		local.Publish("Dyson/"+serial+"/battery", 0, true, []byte(fmt.Sprintf("%d", batt)))
	}
	if display != "" {
		local.Publish("Dyson/"+serial+"/state_text", 0, true, []byte(display))
	}
}

// ----- MQTT Discovery (HA auto creates sensors) -----

func publishHADiscovery(local paho.Client, serial string) {
	if strings.TrimSpace(serial) == "" {
		return
	}
	if _, loaded := discoveryOnce.LoadOrStore(serial, true); loaded {
		return
	}

	deviceID := "dyson_rb03_" + serial
	device := map[string]any{
		"identifiers":  []string{deviceID},
		"name":         "Dyson VisNav " + serial,
		"manufacturer": "Dyson",
		"model":        "RB03",
	}

	nodeID := "dyson_" + sanitizeID(serial)

	pubDiscovery(local,
		fmt.Sprintf("%s/sensor/%s/battery/config", haDiscoveryPrefix, nodeID),
		map[string]any{
			"name":                "Dyson " + serial + " Battery",
			"unique_id":           "dyson_" + serial + "_battery",
			"state_topic":         "Dyson/" + serial + "/battery",
			"unit_of_measurement": "%",
			"device_class":        "battery",
			"state_class":         "measurement",
			"device":              device,
		},
	)

	pubDiscovery(local,
		fmt.Sprintf("%s/sensor/%s/state/config", haDiscoveryPrefix, nodeID),
		map[string]any{
			"name":        "Dyson " + serial + " State",
			"unique_id":   "dyson_" + serial + "_state",
			"state_topic": "Dyson/" + serial + "/state_text",
			"icon":        "mdi:robot-vacuum",
			"device":      device,
		},
	)

	pubDiscovery(local,
		fmt.Sprintf("%s/sensor/%s/state_json/config", haDiscoveryPrefix, nodeID),
		map[string]any{
			"name":                  "Dyson " + serial + " State (JSON)",
			"unique_id":             "dyson_" + serial + "_state_json",
			"state_topic":           "Dyson/" + serial + "/state",
			"value_template":        "{{ value_json.displayState }}",
			"json_attributes_topic": "Dyson/" + serial + "/state",
			"icon":                  "mdi:robot-vacuum",
			"device":                device,
		},
	)
}

func pubDiscovery(local paho.Client, topic string, payload map[string]any) {
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	local.Publish(topic, 0, true, b)
}

func sanitizeID(in string) string {
	s := strings.ToLower(strings.TrimSpace(in))
	s = strings.ReplaceAll(s, " ", "_")
	s = strings.ReplaceAll(s, "/", "_")
	s = strings.ReplaceAll(s, "\\", "_")
	s = strings.ReplaceAll(s, ":", "_")
	return s
}

// ----- Console logging: show IOT message and the forwarded MQTT publish -----

func logBridge(iotTopic, mqttTopic string, payload []byte) {
	logMu.Lock()
	defer logMu.Unlock()

	fmt.Printf("\n[IOT  IN ] %s\n%s\n", iotTopic, formatPayload(payload))
	fmt.Printf("[MQTT OUT] %s\n%s\n", mqttTopic, formatPayload(payload))
}

func formatPayload(payload []byte) string {
	if len(payload) == 0 {
		return ""
	}

	p := payload
	truncated := false
	if len(p) > maxLogBytes {
		p = p[:maxLogBytes]
		truncated = true
	}

	var js any
	if err := json.Unmarshal(p, &js); err == nil {
		b, _ := json.MarshalIndent(js, "", "  ")
		if truncated {
			return string(b) + fmt.Sprintf("\n... (truncated, showing first %d bytes)", maxLogBytes)
		}
		return string(b)
	}

	if truncated {
		return string(p) + fmt.Sprintf("\n... (truncated, showing first %d bytes)", maxLogBytes)
	}
	return string(p)
}
