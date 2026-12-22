package idempotency

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisStore shares idempotency state across every worker instance.
//
//	idem:done:{id}   set when finished (TTL keep)
//	idem:lease:{id}  set while in progress (TTL lease), claimed with SET NX
type RedisStore struct {
	rdb    *redis.Client
	prefix string
}

func NewRedisStore(rdb *redis.Client, prefix string) *RedisStore {
	if prefix == "" {
		prefix = "idem"
	}
	return &RedisStore{rdb: rdb, prefix: prefix}
}

// begin runs atomically on the Redis server: check done, then claim the lease.
var begin = redis.NewScript(`
if redis.call("EXISTS", KEYS[1]) == 1 then return 2 end
if redis.call("SET", KEYS[2], "1", "NX", "PX", ARGV[1]) then return 0 end
return 1
`)

func (r *RedisStore) Begin(ctx context.Context, id string, lease time.Duration) (State, error) {
	n, err := begin.Run(ctx, r.rdb, []string{r.prefix + ":done:" + id, r.prefix + ":lease:" + id}, lease.Milliseconds()).Int()
	if err != nil {
		return 0, err
	}
	return State(n), nil
}

func (r *RedisStore) Complete(ctx context.Context, id string, keep time.Duration) error {
	_, err := r.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, r.prefix+":done:"+id, "1", keep)
		p.Del(ctx, r.prefix+":lease:"+id)
		return nil
	})
	return err
}

func (r *RedisStore) Release(ctx context.Context, id string) error {
	return r.rdb.Del(ctx, r.prefix+":lease:"+id).Err()
}
