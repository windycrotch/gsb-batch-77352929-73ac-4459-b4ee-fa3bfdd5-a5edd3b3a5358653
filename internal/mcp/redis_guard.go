package mcp

import "strings"

// redisWriteCommands 会改动数据或服务器状态的 Redis 命令（大写）。
// 只读模式下这些命令在真正下发前被拒绝。
var redisWriteCommands = map[string]bool{
	// string/key
	"SET": true, "SETNX": true, "SETEX": true, "PSETEX": true,
	"MSET": true, "MSETNX": true, "GETSET": true, "GETDEL": true,
	"APPEND": true, "SETRANGE": true, "SETBIT": true,
	"INCR": true, "DECR": true, "INCRBY": true, "DECRBY": true, "INCRBYFLOAT": true,
	"DEL": true, "UNLINK": true, "COPY": true, "RENAME": true, "RENAMENX": true,
	"EXPIRE": true, "PEXPIRE": true, "EXPIREAT": true, "PEXPIREAT": true,
	"PERSIST": true, "MOVE": true, "SWAPDB": true, "RESTORE": true, "MIGRATE": true,
	// hash
	"HSET": true, "HSETNX": true, "HMSET": true, "HDEL": true,
	"HINCRBY": true, "HINCRBYFLOAT": true,
	// list
	"LPUSH": true, "RPUSH": true, "LPUSHX": true, "RPUSHX": true,
	"LPOP": true, "RPOP": true, "LMPOP": true, "BLPOP": true, "BRPOP": true,
	"BLMPOP": true, "RPOPLPUSH": true, "BRPOPLPUSH": true, "LMOVE": true, "BLMOVE": true,
	"LSET": true, "LINSERT": true, "LREM": true, "LTRIM": true,
	// set / zset
	"SADD": true, "SREM": true, "SPOP": true, "SMOVE": true,
	"ZADD": true, "ZINCRBY": true, "ZREM": true, "ZPOPMIN": true, "ZPOPMAX": true,
	"BZPOPMIN": true, "BZPOPMAX": true, "ZMPOP": true, "BZMPOP": true,
	"ZREMRANGEBYSCORE": true, "ZREMRANGEBYRANK": true, "ZREMRANGEBYLEX": true,
	"ZDIFFSTORE": true, "ZINTERSTORE": true, "ZUNIONSTORE": true,
	"SINTERSTORE": true, "SUNIONSTORE": true, "SDIFFSTORE": true,
	// stream / hyperloglog / geo / bitmap
	"XADD": true, "XDEL": true, "XTRIM": true, "XSETID": true,
	"XGROUP": true, "XACK": true, "XCLAIM": true, "XAUTOCLAIM": true,
	"PFADD": true, "PFMERGE": true, "GEOADD": true, "BITOP": true,
	// 服务器与管理
	"FLUSHDB": true, "FLUSHALL": true, "CONFIG": true, "SAVE": true,
	"BGSAVE": true, "BGREWRITEAOF": true, "SHUTDOWN": true,
	"SLAVEOF": true, "REPLICAOF": true, "FAILOVER": true,
	"SCRIPT": true, "EVAL": true, "EVALSHA": true,
	"FUNCTION": true, "FCALL": true,
	"CLIENT": true, "ACL": true, "MULTI": true, "EXEC": true, "DISCARD": true,
	"WATCH": true, "UNWATCH": true, "MONITOR": true, "RESET": true,
	"SUBSCRIBE": true, "PSUBSCRIBE": true, "PUBLISH": true, "SPUBLISH": true,
}

// isRedisWriteCommand 判断 Redis 命令是否为写/管理类命令。
func isRedisWriteCommand(command string) bool {
	return redisWriteCommands[strings.ToUpper(strings.TrimSpace(command))]
}
