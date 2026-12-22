// SPDX-License-Identifier: AGPL-3.0-only

package outbound

import (
	"errors"
	"sync"
	"time"

	"github.com/daeuniverse/dae/component/outbound/smart"
)

// Reload can overlap a draining generation. Share one writer per group until
// the last control plane releases it, including rollback of a prepared plane.
type smartStateKey struct{ dir, group string }
type smartWriter struct {
	engine     *smart.Engine
	refs       int
	stop, done chan struct{}
}

var smartStateMu sync.Mutex
var smartWriters = make(map[smartStateKey]*smartWriter)

// ShareSmartState must run during construction, before publishing the group.
func (g *DialerGroup) ShareSmartState(dir string) func() error {
	key := smartStateKey{dir, g.Name}
	smartStateMu.Lock()
	defer smartStateMu.Unlock()
	w := smartWriters[key]
	s := g.smart.Load()
	if w == nil {
		w = &smartWriter{engine: s.engine, stop: make(chan struct{}), done: make(chan struct{})}
		smartWriters[key] = w
		if err := w.engine.Open(dir, g.Name); err != nil {
			g.log.WithError(err).Warn("Smart persistence unavailable, learning in memory")
			close(w.done)
		} else {
			log := g.log
			go func() {
				defer close(w.done)
				tick := time.NewTicker(time.Minute)
				defer tick.Stop()
				for {
					select {
					case <-tick.C:
					case <-w.stop:
						if err := w.engine.Save(); err != nil {
							log.WithError(err).Warn("Smart final snapshot failed")
						}
						return
					}
					if err := w.engine.Save(); err != nil {
						log.WithError(err).Warn("Smart snapshot failed")
					}
				}
			}()
		}
	} else {
		s.engine = w.engine
	}
	// Opening a snapshot may replace the HMAC key, and a reloaded group
	// shares its predecessor's engine. Bind only to the final writer key.
	for i := range s.members {
		if !s.members[i].disabled {
			s.engine.BindProbeConfig(&s.members[i].candidate, g.Dialers[i].ProbeConfigKey())
		}
	}
	w.refs++
	return sync.OnceValue(func() error {
		smartStateMu.Lock()
		defer smartStateMu.Unlock()
		w.refs--
		if w.refs != 0 {
			return nil
		}
		delete(smartWriters, key)
		close(w.stop)
		<-w.done
		return w.engine.Close()
	})
}

// FlushSmartState covers the signal path that deliberately skips ControlPlane.Close.
func FlushSmartState() error {
	smartStateMu.Lock()
	defer smartStateMu.Unlock()
	var err error
	for _, writer := range smartWriters {
		err = errors.Join(err, writer.engine.Save())
	}
	return err
}
