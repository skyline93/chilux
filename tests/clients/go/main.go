package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "go (go-redis):", err)
		os.Exit(1)
	}
}

func check(ok bool, msg string) {
	if !ok {
		fmt.Fprintln(os.Stderr, "go (go-redis): assertion failed:", msg)
		os.Exit(1)
	}
}

func run(ctx context.Context, addr string, protocol int, version string) {
	r := redis.NewClient(&redis.Options{Addr: addr, Protocol: protocol})
	defer r.Close()

	check(r.Ping(ctx).Val() == "PONG", "PING")
	prefix := "chilux:smoke:go:"
	r.Del(ctx, prefix+"k1", prefix+"k2", prefix+"counter")

	must(r.Set(ctx, prefix+"k1", "value", 60*time.Second).Err())
	check(r.Get(ctx, prefix+"k1").Val() == "value", "GET")
	ttl := r.TTL(ctx, prefix+"k1").Val()
	check(ttl > 0 && ttl <= 60*time.Second, "TTL")
	check(r.Incr(ctx, prefix+"counter").Val() == 1, "INCR")
	check(r.Append(ctx, prefix+"k1", "!").Val() == 6, "APPEND")
	must(r.MSet(ctx, prefix+"k2", "second").Err())
	vals := r.MGet(ctx, prefix+"k1", prefix+"k2").Val()
	check(len(vals) == 2 && vals[0] == "value!" && vals[1] == "second", "MGET")
	check(r.Exists(ctx, prefix+"k1", prefix+"k2").Val() == 2, "EXISTS")

	info := r.Info(ctx, "server").Val()
	check(len(info) > 0, "INFO")

	var cursor uint64
	found := map[string]bool{}
	for {
		keys, next, err := r.Scan(ctx, cursor, prefix+"*", 10).Result()
		must(err)
		for _, k := range keys {
			found[k] = true
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	check(found[prefix+"k1"] && found[prefix+"counter"], "SCAN")

	pipe := r.Pipeline()
	pipe.Set(ctx, prefix+"k2", "pipelineset", 0)
	get := pipe.Get(ctx, prefix+"k2")
	_, err := pipe.Exec(ctx)
	must(err)
	check(get.Val() == "pipelineset", "pipeline")

	check(r.Del(ctx, prefix+"k1", prefix+"k2", prefix+"counter").Val() == 3, "DEL")
	fmt.Printf("go (go-redis %s, RESP%d): ok\n", version, protocol)
}

func main() {
	host := os.Getenv("CHILUX_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	port := os.Getenv("CHILUX_PORT")
	if port == "" {
		port = "6379"
	}
	if _, err := strconv.Atoi(port); err != nil {
		fmt.Fprintln(os.Stderr, "invalid CHILUX_PORT")
		os.Exit(2)
	}
	addr := host + ":" + port
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	run(ctx, addr, 2, redis.Version())
	run(ctx, addr, 3, redis.Version())
}
