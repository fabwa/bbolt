package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	bolt "github.com/nspcc-dev/bbolt"
	"os"
	"sort"
	"sync"
	"time"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func run(mode string, pass int) {
	f, err := os.CreateTemp("", "arrivals")
	must(err)
	name := f.Name()
	defer os.Remove(name)
	must(f.Close())
	db, err := bolt.Open(name, 0600, nil)
	must(err)
	defer db.Close()
	switch mode {
	case "adaptive":
		db.MinBatchDelay = time.Millisecond
	case "fixed1":
		db.MaxBatchDelay = time.Millisecond
	}
	must(db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucket([]byte("b")); return err }))
	count := 0
	for i, rate := range []int{20, 100, 400, 1600, 20} {
		var wg sync.WaitGroup
		var lastID, txs int
		lat := make([]float64, rate*3)
		v := bytes.Repeat([]byte{35}, 250)
		start := time.Now()
		for j := range lat {
			target := start.Add(time.Duration(j) * time.Second / time.Duration(rate))
			time.Sleep(time.Until(target))
			wg.Add(1)
			go func() {
				defer wg.Done()
				k := sha256.Sum256([]byte(fmt.Sprintf("key-%d-%d", i, j)))
				must(db.Batch(func(tx *bolt.Tx) error {
					if tx.ID() != lastID {
						txs++
						lastID = tx.ID()
					}
					return tx.Bucket([]byte("b")).Put(k[:], v)
				}))
				lat[j] = float64(time.Since(target)) / 1e6
			}()
		}
		wg.Wait()
		sort.Float64s(lat)
		n := len(lat)
		count += n
		must(db.View(func(tx *bolt.Tx) error {
			if tx.Bucket([]byte("b")).Stats().KeyN != count {
				panic("data loss")
			}
			for err := range tx.Check() {
				must(err)
			}
			return nil
		}))
		fmt.Printf("%d,%s,%d,%d,%d,%d,%.2f,%.2f,%.2f,%.2f\n", pass, mode, i, rate, n, txs, lat[n/2], lat[n*95/100], lat[n*99/100], float64(txs)*1000/float64(n))
	}
}
func main() {
	fmt.Println("pass,mode,phase,demand,calls,txs,p50_ms,p95_ms,p99_ms,txs_per_1000")
	for i, m := range []string{"fixed10", "fixed1", "adaptive", "adaptive", "fixed1", "fixed10"} {
		run(m, i/3+1)
	}
}
