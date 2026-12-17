package cli

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/yasyf/cc-inbox/internal/pacific"
	"github.com/yasyf/cc-inbox/internal/store"
)

const (
	unsentEnv   = "CCI_UNSENT"
	unsentDir   = store.UnsentDir
	refusedExt  = ".refused"
	writeExt    = ".write"
	drainBound  = 30 * time.Second
	stallGrace  = 2 * time.Second
	BusDownExit = 75
)

var postPatience = 15 * time.Second

// BusDown is the error of a post the store did not take; cci exits with
// BusDownExit on it.
type BusDown struct {
	Cause error
	Path  string
}

func (e *BusDown) Error() string {
	switch {
	case e.Path == "":
		return fmt.Sprintf("the bus is down, this post was NOT stored: %v", e.Cause)
	case errors.Is(e.Cause, store.ErrUnconfirmed):
		return fmt.Sprintf("the daemon did not confirm this post, which may or may not be stored: %v; it is kept at %s and the next cci post that reaches the bus stores it unless it already landed", e.Cause, e.Path)
	}
	return fmt.Sprintf("the bus is down, this post was NOT stored yet: %v; it is kept at %s and the next cci post that reaches the bus stores it", e.Cause, e.Path)
}

func (e *BusDown) Unwrap() error { return e.Cause }

type givenFlag interface{ Given() []string }

type unsent struct {
	Args []string  `json:"args"`
	Dir  string    `json:"dir"`
	At   time.Time `json:"at"`
}

func untilStored(run func(*cobra.Command, []string) error) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, args []string) error {
		parent := cmd.Context()
		if err := parent.Err(); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(parent, postPatience)
		defer cancel()
		cmd.SetContext(ctx)
		done := make(chan error, 1)
		go func() { done <- run(cmd, args) }()
		stall := time.NewTimer(postPatience + stallGrace)
		defer stall.Stop()
		var cause error
		select {
		case err := <-done:
			if err == nil {
				return drainUnsent(parent, cmd)
			}
			if parent.Err() != nil {
				return err
			}
			if down := (*BusDown)(nil); errors.As(err, &down) || !store.Unstored(err) {
				return err
			}
			cause = err
		case <-parent.Done():
			cancel()
			return parent.Err()
		case <-stall.C:
			cancel()
			cause = fmt.Errorf("the store did not answer within %s", postPatience)
		}
		return keepUnsent(cmd, args, cause)
	}
}

func invokedHome(ctx context.Context) (string, error) {
	if inv := invoked(ctx); inv != nil && inv.st != nil && inv.st.HomeDir() != "" {
		return inv.st.HomeDir(), nil
	}
	return store.Home()
}

func keepUnsent(cmd *cobra.Command, args []string, cause error) error {
	if getenv(cmd.Context(), unsentEnv) != "" {
		return &BusDown{Cause: cause}
	}
	for _, name := range []string{"lane", "drive"} {
		if !cmd.Flags().Changed(name) {
			return &BusDown{Cause: fmt.Errorf("%w; repost it with --lane and --drive, which a post kept for the bus to come back must name", cause)}
		}
	}
	if slices.Contains(args, "-") || slices.ContainsFunc([]string{"text", "path", "body-file", batchFlag}, func(name string) bool {
		return slices.Contains([]string{"-", "/dev/stdin"}, cmd.Flags().Lookup(name).Value.String())
	}) {
		return &BusDown{Cause: fmt.Errorf("%w; a post read from stdin cannot be kept, so repost it once the bus answers", cause)}
	}
	home, err := invokedHome(cmd.Context())
	if err != nil {
		return errors.Join(&BusDown{Cause: cause}, err)
	}
	dir, err := getwd(cmd.Context())
	if err != nil {
		return errors.Join(&BusDown{Cause: cause}, err)
	}
	body, err := json.Marshal(unsent{Args: rebuiltArgs(cmd, args), Dir: dir, At: time.Now().UTC()})
	if err != nil {
		return errors.Join(&BusDown{Cause: cause}, err)
	}
	path := filepath.Join(home, unsentDir, fmt.Sprintf("%d.json", time.Now().UnixNano()))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return errors.Join(&BusDown{Cause: cause}, err)
	}
	if err := os.WriteFile(path+".tmp", body, 0o600); err != nil {
		return errors.Join(&BusDown{Cause: cause}, err)
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return errors.Join(&BusDown{Cause: cause}, err)
	}
	return &BusDown{Cause: cause, Path: path}
}

func keepWrite(ctx context.Context, w store.Write, cause error) error {
	home, err := invokedHome(ctx)
	if err != nil {
		return errors.Join(&BusDown{Cause: cause}, err)
	}
	body, err := json.Marshal(w)
	if err != nil {
		return errors.Join(&BusDown{Cause: cause}, err)
	}
	path := filepath.Join(home, unsentDir, fmt.Sprintf("%d%s", time.Now().UnixNano(), writeExt))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return errors.Join(&BusDown{Cause: cause}, err)
	}
	if err := os.WriteFile(path+".tmp", body, 0o600); err != nil {
		return errors.Join(&BusDown{Cause: cause}, err)
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return errors.Join(&BusDown{Cause: cause}, err)
	}
	return &BusDown{Cause: cause, Path: path}
}

func rebuiltArgs(cmd *cobra.Command, args []string) []string {
	out := []string{cmd.Name()}
	cmd.Flags().Visit(func(f *pflag.Flag) {
		var values []string
		switch value := f.Value.(type) {
		case givenFlag:
			values = value.Given()
		case pflag.SliceValue:
			values = value.GetSlice()
		default:
			values = []string{strings.TrimSuffix(strings.TrimPrefix(f.Value.String(), "["), "]")}
			if f.Value.Type() != "stringToString" {
				values = []string{f.Value.String()}
			}
		}
		for _, v := range values {
			out = append(out, "--"+f.Name+"="+v)
		}
	})
	return append(append(out, "--"), args...)
}

func dropKept(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// replayProgram replays kept posts when this process is not cci itself.
var replayProgram string

// ReplayThrough names the cci an embedder replays its kept posts with: its own
// program would not know the post verb's flags.
func ReplayThrough(program string) {
	replayProgram = program
}

func drainUnsent(ctx context.Context, cmd *cobra.Command) error {
	if getenv(ctx, unsentEnv) != "" {
		return nil
	}
	home, err := invokedHome(ctx)
	if err != nil {
		return err
	}
	stored, err := drainWrites(ctx, cmd, home)
	if err != nil {
		return err
	}
	kept, err := filepath.Glob(filepath.Join(home, unsentDir, "*.json"))
	if err != nil {
		return err
	}
	slices.Sort(kept)
	inv := invoked(ctx)
	var self string
	if inv == nil {
		self = replayProgram
		if self == "" {
			if self, err = os.Executable(); err != nil {
				return err
			}
		}
	}
drain:
	for _, path := range kept {
		raw, err := os.ReadFile(path) //nolint:gosec // G304: a post this cci home kept while its bus was down.
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		var post unsent
		if err := json.Unmarshal(raw, &post); err != nil {
			return fmt.Errorf("read the kept post %s: %w", path, err)
		}
		out, timedOut, busDown, err := replayUnsent(ctx, inv, self, home, path, post)
		switch {
		case err == nil:
			if err := dropKept(path); err != nil {
				return err
			}
			stored++
		case timedOut, busDown:
			break drain
		default:
			if err := os.WriteFile(path+refusedExt, append(raw, "\n"+strings.TrimSpace(out)+"\n"...), 0o600); err != nil { //nolint:gosec // G703: path is a kept post this cci home globbed under its own unsent directory.
				return err
			}
			if err := dropKept(path); err != nil {
				return err
			}
			if _, err := fmt.Fprintf(cmd.ErrOrStderr(), "cci: the bus refused a post kept since %s: %s; it is at %s\n", post.At.In(pacific.Zone).Format(time.Kitchen), strings.TrimSpace(out), path+refusedExt); err != nil {
				return err
			}
		}
	}
	if stored == 0 {
		return nil
	}
	_, err = fmt.Fprintf(cmd.ErrOrStderr(), "cci: stored %d post(s) kept while the bus was down\n", stored)
	return err
}

func replayUnsent(ctx context.Context, inv *invocation, self, home, path string, post unsent) (out string, timedOut, busDown bool, err error) {
	bounded, cancel := context.WithTimeout(ctx, drainBound)
	defer cancel()
	if inv != nil {
		env := maps.Clone(inv.env)
		if env == nil {
			env = map[string]string{}
		}
		env[unsentEnv] = path
		env[homeEnv] = home
		replayInv := *inv
		replayInv.env = env
		replayInv.cwd = cmp.Or(post.Dir, inv.cwd)
		replayCtx := context.WithValue(bounded, invocationKey{}, &replayInv)
		stdout, stderr, runErr := runCCI(replayCtx, "", post.Args...)
		combined := strings.TrimSpace(stdout + stderr)
		if runErr != nil && !strings.Contains(combined, runErr.Error()) {
			if combined != "" {
				combined += "\n"
			}
			combined += runErr.Error()
		}
		var down *BusDown
		return combined, bounded.Err() != nil, errors.As(runErr, &down) || store.Unstored(runErr), runErr
	}
	child := exec.CommandContext(bounded, self, post.Args...) //nolint:gosec // G204: this cci, rerunning a post its sender ran.
	child.Dir = post.Dir
	child.Env = append(os.Environ(), unsentEnv+"="+path, homeEnv+"="+home)
	rawOut, runErr := child.CombinedOutput()
	var exit *exec.ExitError
	return string(rawOut), bounded.Err() != nil, errors.As(runErr, &exit) && exit.ExitCode() == BusDownExit, runErr
}

func drainWrites(ctx context.Context, cmd *cobra.Command, home string) (int, error) {
	kept, err := filepath.Glob(filepath.Join(home, unsentDir, "*"+writeExt))
	if err != nil || len(kept) == 0 {
		return 0, err
	}
	slices.Sort(kept)
	ctx, cancel := context.WithTimeout(ctx, drainBound)
	defer cancel()
	st, release, err := hookStore(ctx)
	if err != nil {
		return 0, nil
	}
	defer release()
	stored := 0
	for _, path := range kept {
		raw, err := os.ReadFile(path) //nolint:gosec // G304: a post this cci home kept when the daemon did not confirm it.
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return stored, err
		}
		var w store.Write
		if err := json.Unmarshal(raw, &w); err != nil {
			return stored, fmt.Errorf("read the kept post %s: %w", path, err)
		}
		_, refused := st.Commit(ctx, w)
		switch {
		case refused == nil:
			stored++
		case store.Unstored(refused):
			return stored, nil
		default:
			if err := os.WriteFile(path+refusedExt, append(raw, "\n"+refused.Error()+"\n"...), 0o600); err != nil { //nolint:gosec // G703: path is a kept post this cci home globbed under its own unsent directory.
				return stored, err
			}
			if _, err := fmt.Fprintf(cmd.ErrOrStderr(), "cci: the bus refused a kept post: %v; it is at %s\n", refused, path+refusedExt); err != nil {
				return stored, err
			}
		}
		if err := dropKept(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return stored, err
		}
	}
	return stored, nil
}
