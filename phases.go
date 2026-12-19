// Run from the bbolt PR checkout with go run /path/to/phases.go.
// Each run uses a fresh local database, the same keys and durable commits.
package main

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	bolt "github.com/nspcc-dev/bbolt"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

var bucket = []byte("writes")

const phaseN = 512
const offered = 1600
const burstN = 3 * offered
const warmN = 64

var keys [warmN + 2*phaseN + burstN][32]byte

func run(order int, mode string) {
	dir, err := os.MkdirTemp("", "batch-phases-")
	check(err)
	defer os.RemoveAll(dir)
	db, err := bolt.Open(filepath.Join(dir, "test.db"), 0600, nil)
	check(err)
	defer db.Close()
	db.MaxBatchDelay = 10 * time.Millisecond
	switch mode {
	case "fixed1":
		db.MaxBatchDelay = time.Millisecond
	case "adaptive":
		db.MinBatchDelay = time.Millisecond
	}
	check(db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucket(bucket); return err }))
	var value [250]byte
	offset := 0
	phase := func(label string, n int, paced bool) {
		lat := make([]time.Duration, n)
		var wg sync.WaitGroup
		var lastID, txs int
		// Batch callbacks run serially on the DB's write transaction.
		put := func(i int, arrival time.Time) {
			check(db.Batch(func(tx *bolt.Tx) error {
				if tx.ID() != lastID {
					lastID = tx.ID()
					txs++
				}
				return tx.Bucket(bucket).Put(keys[offset+i][:], value[:])
			}))
			lat[i] = time.Since(arrival)
		}
		start := time.Now()
		if paced {
			for i := range n {
				due := start.Add(time.Duration(i) * time.Second / offered)
				time.Sleep(time.Until(due))
				wg.Add(1)
				go func() { defer wg.Done(); put(i, due) }()
			}
		} else {
			for w := range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := w; i < n; i += 8 {
						put(i, time.Now())
					}
				}()
			}
		}
		wg.Wait()
		seconds := time.Since(start).Seconds()
		offset += n
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		fmt.Printf("%d,%s,%s,%d,%d,%.6f,%.2f,%.3f,%.3f\n", order, mode, label, n, txs, seconds, float64(n)/seconds, float64(lat[(n-1)/2])/1e6, float64(lat[(99*n+99)/100-1])/1e6)
	}
	phase("warm", warmN, false)
	phase("eight", phaseN, false)
	phase("burst", burstN, true)
	time.Sleep(1100 * time.Millisecond)
	phase("resume", phaseN, false)
	check(db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if b.Stats().KeyN != len(keys) {
			panic("wrong key count")
		}
		for _, k := range keys {
			if len(b.Get(k[:])) != len(value) {
				panic("missing value")
			}
		}
		for err := range tx.Check() {
			check(err)
		}
		return nil
	}))
}
func main() {
	for i := range keys {
		keys[i] = sha256.Sum256(binary.BigEndian.AppendUint64(nil, uint64(i)))
	}
	fmt.Println("round,mode,phase,calls,transactions,seconds,calls_s,p50_ms,p99_ms")
	// All six permutations put each setting in each position twice.
	for i, seq := range []string{"ABC", "CBA", "BCA", "ACB", "CAB", "BAC"} {
		for _, k := range seq {
			run(i+1, []string{"fixed10", "fixed1", "adaptive"}[k-'A'])
		}
	}
}
