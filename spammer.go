package main

import (
	"fmt"
	"log"
	"sort"
	"sync"
)

// RunPipeline запускает последовательное выполнение функций конвейера
func RunPipeline(cmds ...cmd) {
	if len(cmds) == 0 {
		return
	}

	in := make(chan interface{})

	var wg sync.WaitGroup
	for _, c := range cmds {
		out := make(chan interface{})
		wg.Add(1)
		go func(cmd cmd, inCh, outCh chan interface{}) {
			defer wg.Done()
			cmd(inCh, outCh)
			close(outCh)
		}(c, in, out)
		in = out
	}
	wg.Wait()
}

// SelectUsers получает User по email и убирает дубликаты
// in - string
// out - User
func SelectUsers(in, out chan interface{}) {
	var wg sync.WaitGroup
	var mu sync.Mutex

	uniq := make(map[uint64]struct{})

	for i := range in {
		email, ok := i.(string)
		if !ok {
			continue
		}
		wg.Add(1)
		go func(email string) {
			defer wg.Done()
			user := GetUser(email)

			mu.Lock()
			if _, exists := uniq[user.ID]; exists {
				mu.Unlock()
				return
			}
			uniq[user.ID] = struct{}{}
			mu.Unlock()

			out <- user
		}(email)
	}

	wg.Wait()
}

// SelectMessages получает MsgID для батча пользователей
// in - User
// out - MsgID
func SelectMessages(in, out chan interface{}) {
	var wg sync.WaitGroup

	batch := make([]User, 0, GetMessagesMaxUsersBatch)

	sendBatch := func(b []User) {
		wg.Add(1)
		local := make([]User, len(b))
		copy(local, b)
		go func(users []User) {
			defer wg.Done()
			msg, _ := GetMessages(users...)
			for _, m := range msg {
				out <- m
			}
		}(local)
	}

	for v := range in {
		var u User
		switch t := v.(type) {
		case User:
			u = t
		case *User:
			if t == nil {
				continue
			}
			u = *t
		default:
			continue
		}

		batch = append(batch, u)
		if len(batch) == GetMessagesMaxUsersBatch {
			sendBatch(batch)
			batch = batch[:0]
		}

	}

	if len(batch) > 0 {
		sendBatch(batch)
	}

	wg.Wait()
}

// CheckSpam проверяет каждый MsgID на спам
// in - MsgID
// out - MsgData
func CheckSpam(in, out chan interface{}) {
	var wg sync.WaitGroup

	sem := make(chan struct{}, HasSpamMaxAsyncRequests)

	for i := range in {
		id := i.(MsgID)
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			res, err := HasSpam(id)
			if err != nil {
				log.Printf("error")
			}
			<-sem
			out <- MsgData{ID: id, HasSpam: res}
		}()

	}
	wg.Wait()
}

// CombineResults собирает и сортирует результаты
// in - MsgData
// out - string
func CombineResults(in, out chan interface{}) {
	results := []MsgData{}

	for i := range in {
		res, ok := i.(MsgData)
		if !ok {
			continue
		}
		results = append(results, res)
	}

	// сортировка: по id и спаму
	sort.Slice(results, func(i, j int) bool {
		if results[i].HasSpam != results[j].HasSpam {
			return results[i].HasSpam
		}
		return results[i].ID < results[j].ID
	})

	for _, r := range results {
		out <- fmt.Sprintf("%v %v", r.HasSpam, r.ID)
	}
}
