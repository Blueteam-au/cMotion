package migration

import (
	"os"
	"time"
)

// LockController and SaveJournal share the controller's persistence contract
// with the optional Pod experiment. Use a separate directory per controller.
func LockController(dir string) (*os.File, error) { return lock(dir) }
func SaveJournal(path string, value any) error    { return save(path, value) }

// PodPass applies the existing transfer floor, pause margin and stall rules
// to a combined Pod transport. The measured duration includes checkpoint work.
func (p Policy) PodPass(history []Sample, memory, disk int64, duration, elapsed time.Duration) Sample {
	return p.defaults().sample(history, stats{Bytes: memory, Elapsed: duration}, stats{Bytes: disk}, elapsed)
}
