package sdk

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/skillsgo/agentsview/internal/parser"
	"github.com/stretchr/testify/require"
)

func isolatedConfig(databasePath, root string) Config {
	agentDirs := make(map[string][]string, len(parser.Registry))
	for _, definition := range parser.Registry {
		agentDirs[string(definition.Type)] = []string{}
	}
	agentDirs["codex"] = []string{root}
	return Config{DatabasePath: databasePath, AgentDirs: agentDirs}
}

func TestOpenAndClose(t *testing.T) {
	a, e := Open(isolatedConfig(filepath.Join(t.TempDir(), "sessions.db"), t.TempDir()))
	require.NoError(t, e)
	p, e := a.Sessions(context.Background(), SessionQuery{IncludeOneShot: true})
	require.NoError(t, e)
	require.Zero(t, p.Total)
	require.NoError(t, a.Close())
}

func TestBackgroundSyncCompletesInitialPass(t *testing.T) {
	root := t.TempDir()
	archive, err := Open(isolatedConfig(filepath.Join(t.TempDir(), "sessions.db"), root))
	require.NoError(t, err)
	completed := make(chan error, 1)
	background, err := archive.StartBackgroundSync(t.Context(), BackgroundSyncOptions{
		PollInterval: time.Hour,
		OnComplete: func(_ SyncResult, syncErr error) {
			completed <- syncErr
		},
	})
	require.NoError(t, err)
	require.NoError(t, <-completed)
	background.Close()
	require.NoError(t, archive.Close())
}

func TestBackgroundSyncReportsInitialProgress(t *testing.T) {
	root := t.TempDir()
	archive, err := Open(isolatedConfig(filepath.Join(t.TempDir(), "sessions.db"), root))
	require.NoError(t, err)
	progress := make(chan SyncProgress, 8)
	completed := make(chan error, 1)
	background, err := archive.StartBackgroundSync(t.Context(), BackgroundSyncOptions{
		PollInterval: time.Hour,
		OnProgress: func(update SyncProgress) {
			progress <- update
		},
		OnComplete: func(_ SyncResult, syncErr error) {
			completed <- syncErr
		},
	})
	require.NoError(t, err)
	require.NoError(t, <-completed)
	close(progress)
	var phases []string
	for update := range progress {
		phases = append(phases, update.Phase)
	}
	require.Contains(t, phases, "discovering")
	require.Contains(t, phases, "syncing")
	background.Close()
	require.NoError(t, archive.Close())
}

func TestSyncContainsProgressCallbackPanic(t *testing.T) {
	archive, err := Open(isolatedConfig(filepath.Join(t.TempDir(), "sessions.db"), t.TempDir()))
	require.NoError(t, err)
	_, err = archive.SyncWithProgress(t.Context(), func(SyncProgress) {
		panic("callback sentinel")
	})
	require.NoError(t, err)
	require.NoError(t, archive.Close())
}

func TestBackgroundSyncContainsCompletionCallbackPanic(t *testing.T) {
	archive, err := Open(isolatedConfig(filepath.Join(t.TempDir(), "sessions.db"), t.TempDir()))
	require.NoError(t, err)
	called := make(chan struct{}, 1)
	background, err := archive.StartBackgroundSync(t.Context(), BackgroundSyncOptions{
		PollInterval: time.Hour,
		OnComplete: func(_ SyncResult, _ error) {
			called <- struct{}{}
			panic("callback sentinel")
		},
	})
	require.NoError(t, err)
	select {
	case <-called:
	case <-time.After(5 * time.Second):
		t.Fatal("background completion callback was not called")
	}
	require.Eventually(t, func() bool {
		return background.Status().State == "running"
	}, 5*time.Second, 10*time.Millisecond)
	background.Close()
	require.NoError(t, archive.Close())
}

func TestOpenRequiresPath(t *testing.T) {
	a, e := Open(Config{})
	require.Nil(t, a)
	require.EqualError(t, e, "sdk: DatabasePath is required")
}
