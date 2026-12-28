package cli_test

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/yasyf/cc-inbox/internal/cli"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && slices.Contains([]string{"hook", "post"}, os.Args[1]) {
		root := cli.NewRootCmd()
		root.SetArgs(os.Args[1:])
		if err := root.Execute(); err != nil {
			fmt.Fprintln(os.Stderr, "cci:", err)
			if down := (*cli.BusDown)(nil); errors.As(err, &down) {
				os.Exit(cli.BusDownExit)
			}
			os.Exit(1)
		}
		os.Exit(0)
	}
	for _, key := range []string{
		"CCI_SESSION_ID",
		"GROK_SESSION_ID",
		"CURSOR_CONVERSATION_ID",
		"CURSOR_AGENT_SOCKET",
		"CURSOR_PROJECT_DIR",
		"CURSOR_API_KEY",
		"CURSOR_API_BASE_URL",
		"CCI_CURSOR_AUTO_STEER",
		"CCI_CURSOR_STEER_DELIVERY",
		"CCI_SESSION_LEASE",
	} {
		_ = os.Unsetenv(key)
	}
	kit, err := os.MkdirTemp("/tmp", "cci-dk")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = os.Setenv("DAEMONKIT_HOME", kit)
	code := m.Run()
	_ = os.RemoveAll(kit)
	os.Exit(code)
}
