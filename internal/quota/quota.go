package quota

import (
	"context"
	"fmt"
	"github.com/redis/go-redis/v9"
)

type QuotaManager struct {
	client      *redis.Client
	globalLimit int64
	totalWeight float64
}

func NewQuotaManager(client *redis.Client, globalLimit int64, totalWeight float64) *QuotaManager {
	return &QuotaManager{
		client:      client,
		globalLimit: globalLimit,
		totalWeight: totalWeight,
	}
}

// AllowLuaScript checks budget and fair share, and increments active request counters.
// KEYS[1] = global active count
// KEYS[2] = org active count
// KEYS[3] = org budget used
// ARGV[1] = global limit
// ARGV[2] = total weight
// ARGV[3] = org weight
// ARGV[4] = org budget limit
// Returns: {allowed (1/0), reason (string), budget_used (float)}
const AllowLuaScript = `
local globalActiveKey = KEYS[1]
local orgActiveKey = KEYS[2]
local orgBudgetKey = KEYS[3]

local globalLimit = tonumber(ARGV[1])
local totalWeight = tonumber(ARGV[2])
local orgWeight = tonumber(ARGV[3])
local orgBudgetLimit = tonumber(ARGV[4])

-- Check budget first
local budgetUsed = tonumber(redis.call("GET", orgBudgetKey) or "0")
if budgetUsed >= orgBudgetLimit then
    return {0, "budget_exceeded", budgetUsed}
end

-- Check fair share if near global capacity
local globalActive = tonumber(redis.call("GET", globalActiveKey) or "0")
local orgActive = tonumber(redis.call("GET", orgActiveKey) or "0")

if globalActive >= globalLimit then
    local fairShare = globalLimit * (orgWeight / totalWeight)
    if orgActive >= fairShare then
        return {0, "fair_share_exceeded", budgetUsed}
    end
end

-- Allowed: increment active counters
redis.call("INCR", globalActiveKey)
redis.call("INCR", orgActiveKey)

return {1, "ok", budgetUsed}
`

// ReleaseLuaScript decrements active counters and applies the cost of the request.
// KEYS[1] = global active count
// KEYS[2] = org active count
// KEYS[3] = org budget used
// ARGV[1] = cost
const ReleaseLuaScript = `
local globalActiveKey = KEYS[1]
local orgActiveKey = KEYS[2]
local orgBudgetKey = KEYS[3]
local cost = tonumber(ARGV[1])

local g = redis.call("DECR", globalActiveKey)
if g < 0 then redis.call("SET", globalActiveKey, "0") end

local o = redis.call("DECR", orgActiveKey)
if o < 0 then redis.call("SET", orgActiveKey, "0") end

redis.call("INCRBYFLOAT", orgBudgetKey, cost)
return 1
`

func (qm *QuotaManager) Allow(ctx context.Context, orgID string, orgWeight float64, orgBudgetLimit float64) (bool, string, float64, error) {
	globalActiveKey := "quota:global:active"
	orgActiveKey := fmt.Sprintf("quota:org:%s:active", orgID)
	orgBudgetKey := fmt.Sprintf("quota:org:%s:budget_used", orgID)

	res, err := qm.client.Eval(ctx, AllowLuaScript, []string{globalActiveKey, orgActiveKey, orgBudgetKey}, 
		qm.globalLimit, qm.totalWeight, orgWeight, orgBudgetLimit).Result()
	if err != nil {
		return false, "error", 0, err
	}

	resArr := res.([]interface{})
	allowedInt := resArr[0].(int64)
	reason := resArr[1].(string)
	
	// Handle float from lua (returned as string by redis if it has decimals, or int64)
	var budgetUsed float64
	switch v := resArr[2].(type) {
	case int64:
		budgetUsed = float64(v)
	case string:
		fmt.Sscanf(v, "%f", &budgetUsed)
	}

	return allowedInt == 1, reason, budgetUsed, nil
}

func (qm *QuotaManager) Release(ctx context.Context, orgID string, cost float64) error {
	globalActiveKey := "quota:global:active"
	orgActiveKey := fmt.Sprintf("quota:org:%s:active", orgID)
	orgBudgetKey := fmt.Sprintf("quota:org:%s:budget_used", orgID)

	_, err := qm.client.Eval(ctx, ReleaseLuaScript, []string{globalActiveKey, orgActiveKey, orgBudgetKey}, cost).Result()
	return err
}

// ResetBudget is an admin utility for tests
func (qm *QuotaManager) ResetBudget(ctx context.Context, orgID string) error {
	orgBudgetKey := fmt.Sprintf("quota:org:%s:budget_used", orgID)
	return qm.client.Del(ctx, orgBudgetKey).Err()
}
