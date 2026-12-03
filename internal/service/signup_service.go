package service

import (
	"context"
	"errors"
	"fmt"

	"activity/internal/logger"
	"activity/internal/metrics"
	"activity/model"
	"activity/mq"
	"activity/redisclient"
	"activity/repository"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

const (
	signUpResultOK int64 = iota
	signUpResultAlreadySigned
	signUpResultQuotaExhausted
	signUpResultActivityMissing
	signUpResultActivityEnded
	signUpResultNotStarted
)

var signUpLua = redis.NewScript(`
	redis.replicate_commands()

	local quotaKey = KEYS[1]
	local userSignKey = KEYS[2]
	local startTimeKey = KEYS[3]
	local endTimeKey = KEYS[4]
	local userId = ARGV[1]

	local quota = redis.call("GET", quotaKey)
	local endTimeRaw = redis.call("GET", endTimeKey)
	local startTimeRaw = redis.call("GET", startTimeKey)
	if not quota or not endTimeRaw or not startTimeRaw then
		return 3 -- 活动不存在或运行期元数据未就绪
	end

	local endTime = tonumber(endTimeRaw)
	local startTime = tonumber(startTimeRaw)
	if endTime == nil or startTime == nil then
		return 3
	end
	local redisTime = redis.call("TIME")
	local now = tonumber(redisTime[1])
	if endTime > 0 and now >= endTime then
		return 4 -- 活动已结束
	end
	if startTime > 0 and now < startTime then
		return 5 -- 活动未开始报名
	end

	-- 判断是否已经报名
	if redis.call("SISMEMBER", userSignKey, userId) == 1 then
		return 1
	end

	local remain = tonumber(quota)
	if remain == nil or remain <= 0 then
		return 2
	end

	redis.call("DECR", quotaKey)
	redis.call("SADD", userSignKey, userId)
	return 0
`)

func activityStartTimeKey(activityID int64) string {
	return fmt.Sprintf("activity:start_time:%d", activityID)
}

func activityEndTimeKey(activityID int64) string {
	return fmt.Sprintf("activity:end_time:%d", activityID)
}

// 活动报名：Redis Lua扣库存（AOF fsync后响应=事实源），发送RabbitMQ消息异步落库
func SignUpActivity(ctx context.Context, activityId, userId int64) error {
	// 1. Lua脚本校验起止时间、扣减名额、判断是否已报名
	quotaKey := fmt.Sprintf("activity:quota:%d", activityId)
	signSetKey := fmt.Sprintf("activity:sign:%d", activityId)
	startTimeKey := activityStartTimeKey(activityId)
	endTimeKey := activityEndTimeKey(activityId)
	keys := []string{quotaKey, signSetKey, startTimeKey, endTimeKey}
	resp, err := signUpLua.Run(ctx, redisclient.Rdb, keys, userId).Int64()
	if err != nil {
		metrics.SignupTotal.WithLabelValues("error").Inc()
		return err
	}
	switch resp {
	case signUpResultAlreadySigned:
		metrics.SignupTotal.WithLabelValues("already_signed").Inc()
		return ErrAlreadySignedUp
	case signUpResultQuotaExhausted:
		metrics.SignupTotal.WithLabelValues("quota_exhausted").Inc()
		return ErrQuotaExhausted
	case signUpResultActivityMissing:
		metrics.SignupTotal.WithLabelValues("activity_missing").Inc()
		return ErrActivityMissing
	case signUpResultActivityEnded:
		metrics.SignupTotal.WithLabelValues("activity_ended").Inc()
		return ErrActivityEnded
	case signUpResultNotStarted:
		metrics.SignupTotal.WithLabelValues("activity_not_started").Inc()
		return ErrActivityNotStarted
	}
	metrics.SignupTotal.WithLabelValues("ok").Inc()

	// 2. 发送消息给RabbitMQ，异步写入数据库
	// Redis已持久化，报名事实成立；发布失败只告警，由定时对账兜底补发
	msg := &mq.SignUpMsg{
		ActivityId: activityId,
		StudentId:  userId,
	}
	if err := mq.Publish(ctx, msg); err != nil {
		logger.L.Errorw("报名消息发布失败，等待对账补发",
			"activityId", activityId, "userId", userId, "err", err)
	}
	return nil
}

// MQ消费回调：幂等写入报名记录，联合唯一索引兜底防重复
// 已报名人数不落库统计，由Redis报名集合的SCARD实时获取
func ConsumeSignUpMsg(ctx context.Context, msg *mq.SignUpMsg) error {
	signRecord := model.ActivitySignUp{
		ActivityId: msg.ActivityId,
		UserId:     msg.StudentId,
	}
	err := repository.DB.Create(&signRecord).Error
	if err == nil {
		return nil
	}
	// 唯一索引冲突=该报名已落库，幂等视为成功
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return nil
	}
	return err
}

// 创建活动：MySQL是唯一事实源，Redis运行期key只是派生缓存（创建时预热）
func CreateActivity(ctx context.Context, title, content string, total, startTime, endTime int64) (*model.Activity, error) {
	act := model.Activity{
		Title:      title,
		Content:    content,
		TotalQuota: total,
		StartTime:  startTime,
		EndTime:    endTime,
	}
	if err := repository.DB.Create(&act).Error; err != nil {
		return nil, err
	}
	// 运行期key预热：失败不影响创建成功（事实源在MySQL），对账一个周期内自愈修复。
	// 不做删除补偿——消除双写的删除歧义与孤儿窗口；Redis故障时报名链路本身
	// 不可用，且业务上报名通常数天后才开放，60s修复窗口无感
	quotaKey := fmt.Sprintf("activity:quota:%d", act.ID)
	startTimeKey := activityStartTimeKey(int64(act.ID))
	endTimeKey := activityEndTimeKey(int64(act.ID))
	if err := redisclient.Rdb.MSet(ctx, quotaKey, total, startTimeKey, startTime, endTimeKey, endTime).Err(); err != nil {
		logger.L.Warnw("运行期key写入失败，等待对账修复", "activityId", act.ID, "err", err)
	}
	return &act, nil
}
