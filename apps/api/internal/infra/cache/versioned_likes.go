package infracache

import (
	applicationinteraction "GCFeed/internal/application/interaction"
	domaininteraction "GCFeed/internal/domain/interaction"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type likeSnapshotRepository interface {
	GetVideoStat(context.Context, int64) (*domaininteraction.VideoStat, error)
	LoadLikeSnapshot(context.Context, int64, int64) (bool, int64, string, error)
}

func (c *FeedCache) EnableVersionedLikes(repo likeSnapshotRepository) {
	c.versionedLikeRepo = repo
}

func (c *FeedCache) UsesVersionedLikes() bool { return c.versionedLikeRepo != nil }

// The legacy counter key hashes its complete name. Using that name as the
// other keys' hash tag keeps the four keys in the same Redis Cluster slot.
func likeShardKeys(videoID, userID int64) []string {
	counter := interactionStatCounterShardKey(videoID, interactionStatCounterShardIndex(userID))
	group := "{" + counter + "}:likes:"
	return []string{group + "members", group + "versions", counter, group + "pending"}
}

var applyLikeScript = redis.NewScript(`
local user=ARGV[1]
local desired=tonumber(ARGV[2])
local request=ARGV[3]
local previous=redis.call('HGET',KEYS[2],user)
if not previous and ARGV[7]=='' then return {0,0,0} end

local version
local active
if previous then
  local separator=string.find(previous,'|',1,true)
  version=tonumber(string.sub(previous,1,separator-1))
  active=redis.call('ZSCORE',KEYS[1],user) and 1 or 0
  if request~='' and string.sub(previous,separator+1)==request then
    return {1,active,0}
  end
else
  version=tonumber(ARGV[7])
  active=tonumber(ARGV[8])
  if active==1 then redis.call('ZADD',KEYS[1],0,user) end
  if request~='' and request==ARGV[11] then
    redis.call('HSET',KEYS[2],user,string.format('%.0f',version)..'|'..request)
    redis.call('PEXPIRE',KEYS[1],ARGV[10])
    redis.call('PEXPIRE',KEYS[2],ARGV[10])
    return {1,active,0}
  end
end

local delta=desired-active
if delta~=0 then
  version=math.max(version+1,tonumber(ARGV[4]))
  local versionText=string.format('%.0f',version)
  if desired==1 then
    redis.call('ZADD',KEYS[1],0,user)
  else
    redis.call('ZREM',KEYS[1],user)
  end
  redis.call('HINCRBY',KEYS[3],'like_count',delta)
  redis.call('PEXPIRE',KEYS[3],ARGV[9])
  redis.call('HSET',KEYS[4],ARGV[5],versionText..'|'..ARGV[6])
end
redis.call('HSET',KEYS[2],user,string.format('%.0f',version)..'|'..request)
redis.call('PEXPIRE',KEYS[1],ARGV[10])
redis.call('PEXPIRE',KEYS[2],ARGV[10])
return {1,desired,delta,version}
`)

// Only a base checked against the published SQL row can bypass MySQL.
var touchLikeBase = redis.NewScript(`
if redis.call('HEXISTS',KEYS[1],'likes_closed')==1 then return -1 end
if redis.call('HEXISTS',KEYS[1],'likes_validated')==0 or
   redis.call('HEXISTS',KEYS[1],'like_count')==0 or
   redis.call('HEXISTS',KEYS[1],'comment_count')==0 or
   redis.call('HEXISTS',KEYS[1],'favorite_count')==0 then return 0 end
redis.call('PEXPIRE',KEYS[1],ARGV[1])
return 1
`)

var initializeLikeBase = redis.NewScript(`
if redis.call('HEXISTS',KEYS[1],'likes_closed')==1 then return 0 end
redis.call('HSETNX',KEYS[1],'like_count',ARGV[1])
redis.call('HSETNX',KEYS[1],'comment_count',ARGV[2])
redis.call('HSETNX',KEYS[1],'favorite_count',ARGV[3])
redis.call('HSET',KEYS[1],'likes_validated',1)
redis.call('PEXPIRE',KEYS[1],ARGV[4])
return 1
`)

func (c *FeedCache) ensureLikeBase(ctx context.Context, videoID int64, base string) error {
	keys := []string{base}
	ttl := actionStatTTL.Milliseconds()
	status, err := touchLikeBase.Run(ctx, c.client, keys, ttl).Int()
	if err != nil {
		return err
	}
	if status < 0 {
		return domaininteraction.ErrVideoNotFound
	}
	if status > 0 {
		return nil
	}

	_, err, _ = c.likeBaseLoads.Do(base, func() (any, error) {
		status, err := touchLikeBase.Run(ctx, c.client, keys, ttl).Int()
		if err != nil {
			return nil, err
		}
		if status < 0 {
			return nil, domaininteraction.ErrVideoNotFound
		}
		if status > 0 {
			return nil, nil
		}
		stat, err := c.versionedLikeRepo.GetVideoStat(ctx, videoID)
		if err != nil {
			return nil, err
		}
		valid, err := initializeLikeBase.Run(ctx, c.client, keys, stat.LikeCount, stat.CommentCount, stat.FavoriteCount, ttl).Int()
		if err == nil && valid == 0 {
			err = domaininteraction.ErrVideoNotFound
		}
		return nil, err
	})
	return err
}

func (c *FeedCache) CloseVersionedLikes(ctx context.Context, videoID int64) error {
	base := interactionStatCounterBaseKey(videoID)
	_, err := c.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.HSet(ctx, base, "likes_closed", 1)
		pipe.Expire(ctx, base, actionStatTTL)
		return nil
	})
	return err
}

func (c *FeedCache) ApplyVersionedLike(ctx context.Context, event *applicationinteraction.ActionChangedEvent) (*applicationinteraction.ActionStateResult, error) {
	keys := likeShardKeys(event.VideoID, event.UserID)
	base := interactionStatCounterBaseKey(event.VideoID)
	if err := c.ensureLikeBase(ctx, event.VideoID, base); err != nil {
		return nil, err
	}
	data, err := json.Marshal(event)
	if err != nil {
		return nil, err
	}
	desired := 0
	if event.Active {
		desired = 1
	}
	args := []any{event.UserID, desired, event.IdempotencyKey, time.Now().UnixMicro(), event.EventID,
		string(data), "", 0, actionStatTTL.Milliseconds(), actionStateTTL.Milliseconds(), ""}
	result, err := applyLikeScript.Run(ctx, c.client, keys, args...).Int64Slice()
	if err != nil {
		return nil, err
	}
	if result[0] == 0 {
		active, version, savedKey, err := c.versionedLikeRepo.LoadLikeSnapshot(ctx, event.UserID, event.VideoID)
		if err != nil {
			return nil, err
		}
		args[6] = version
		args[10] = savedKey
		if active {
			args[7] = 1
		}
		result, err = applyLikeScript.Run(ctx, c.client, keys, args...).Int64Slice()
		if err != nil {
			return nil, err
		}
	}

	if result[2] != 0 {
		event.Version = result[3]
	}
	return &applicationinteraction.ActionStateResult{
		VideoID: event.VideoID, ActionType: event.ActionType, Active: result[1] == 1,
		Delta:          int(result[2]),
		IdempotencyKey: event.IdempotencyKey,
	}, nil
}

func (c *FeedCache) ConfirmVersionedLike(ctx context.Context, event *applicationinteraction.ActionChangedEvent) error {
	return c.client.HDel(ctx, likeShardKeys(event.VideoID, event.UserID)[3], event.EventID).Err()
}

// Replay unconfirmed changes directly through the same version-aware consumer.
func (c *FeedCache) RecoverPendingLikes(ctx context.Context, apply func(context.Context, *applicationinteraction.ActionChangedEvent) error) error {
	iter := c.client.Scan(ctx, 0, "{video:stat:counter:v1:*}:likes:pending", 100).Iterator()
	for iter.Next(ctx) {
		key := iter.Val()
		rows := c.client.HScan(ctx, key, 0, "", 100).Iterator()
		for rows.Next(ctx) {
			id := rows.Val()
			if !rows.Next(ctx) {
				return fmt.Errorf("incomplete pending like %s", id)
			}
			version, payload, ok := strings.Cut(rows.Val(), "|")
			var event applicationinteraction.ActionChangedEvent
			if !ok || json.Unmarshal([]byte(payload), &event) != nil {
				return fmt.Errorf("invalid pending like %s", id)
			}
			parsed, err := strconv.ParseInt(version, 10, 64)
			if err != nil {
				return err
			}
			event.Version = parsed
			if time.Since(event.OccurredAt) < 5*time.Second {
				continue
			}
			if err = apply(ctx, &event); err != nil && !errors.Is(err, domaininteraction.ErrVideoNotFound) {
				return err
			}
			if err = c.client.HDel(ctx, key, id).Err(); err != nil {
				return err
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
	}
	return iter.Err()
}

func (c *FeedCache) RunLikeRecovery(ctx context.Context, apply func(context.Context, *applicationinteraction.ActionChangedEvent) error, report func(error)) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := c.RecoverPendingLikes(ctx, apply); err != nil && ctx.Err() == nil {
				report(err)
			}
		}
	}
}
