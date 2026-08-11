package circuitbreaker

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type State int

const (
	StateClosed State = 0
	StateOpen   State = 1
	StateHalfOpen State = 2
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half_open"
	default:
		return "unknown"
	}
}

type CircuitBreaker struct {
	client    *redis.Client
	threshold int
	cooldown  time.Duration
}

func NewCircuitBreaker(client *redis.Client, threshold int, cooldown time.Duration) *CircuitBreaker {
	return &CircuitBreaker{
		client:    client,
		threshold: threshold,
		cooldown:  cooldown,
	}
}

// CheckStateLuaScript returns the current state and handles time-based transitions
// KEYS[1]: state key
// KEYS[2]: failures key
// KEYS[3]: open_time key
// ARGV[1]: threshold
// ARGV[2]: cooldown in seconds
// ARGV[3]: now in seconds
const CheckStateLuaScript = `
local stateKey = KEYS[1]
local failsKey = KEYS[2]
local openTimeKey = KEYS[3]
local trialKey = stateKey .. ":trial"

local threshold = tonumber(ARGV[1])
local cooldown = tonumber(ARGV[2])
local now = tonumber(ARGV[3])

local state = tonumber(redis.call("GET", stateKey) or "0")
local fails = tonumber(redis.call("GET", failsKey) or "0")
local openTime = tonumber(redis.call("GET", openTimeKey) or "0")

local initialState = state

if state == 0 then -- Closed
    if fails >= threshold then
        state = 1 -- Open
        redis.call("SET", stateKey, "1")
        redis.call("SET", openTimeKey, tostring(now))
    end
elseif state == 1 then -- Open
    if (now - openTime) >= cooldown then
        state = 2 -- HalfOpen
        redis.call("SET", stateKey, "2")
        redis.call("SET", trialKey, "1", "EX", cooldown)
    end
end

local allowRequest = 1
if state == 1 then
    allowRequest = 0
elseif state == 2 then
    local trial = redis.call("GET", trialKey)
    if trial == "1" then
        redis.call("DEL", trialKey)
    else
        allowRequest = 0
    end
end

return {initialState, state, allowRequest}
`

func (cb *CircuitBreaker) CheckState(ctx context.Context, backend string) (State, State, bool, error) {
	stateKey := fmt.Sprintf("cb:%s:state", backend)
	failsKey := fmt.Sprintf("cb:%s:fails", backend)
	openTimeKey := fmt.Sprintf("cb:%s:opentime", backend)

	now := time.Now().Unix()

	res, err := cb.client.Eval(ctx, CheckStateLuaScript, []string{stateKey, failsKey, openTimeKey}, cb.threshold, int(cb.cooldown.Seconds()), now).Result()
	if err != nil {
		return StateClosed, StateClosed, false, err
	}

	arr, ok := res.([]interface{})
	if !ok || len(arr) != 3 {
		return StateClosed, StateClosed, false, fmt.Errorf("unexpected lua result type")
	}

	initialState := State(arr[0].(int64))
	newState := State(arr[1].(int64))
	allowRequest := arr[2].(int64) == 1

	return initialState, newState, allowRequest, nil
}

const RecordSuccessLuaScript = `
local stateKey = KEYS[1]
local failsKey = KEYS[2]
local openTimeKey = KEYS[3]

local initialState = tonumber(redis.call("GET", stateKey) or "0")

redis.call("SET", stateKey, "0")
redis.call("SET", failsKey, "0")
redis.call("SET", openTimeKey, "0")

return {initialState, 0}
`

func (cb *CircuitBreaker) RecordSuccess(ctx context.Context, backend string) (State, State, error) {
	stateKey := fmt.Sprintf("cb:%s:state", backend)
	failsKey := fmt.Sprintf("cb:%s:fails", backend)
	openTimeKey := fmt.Sprintf("cb:%s:opentime", backend)

	res, err := cb.client.Eval(ctx, RecordSuccessLuaScript, []string{stateKey, failsKey, openTimeKey}).Result()
	if err != nil {
		return StateClosed, StateClosed, err
	}
	
	arr, ok := res.([]interface{})
	if !ok || len(arr) != 2 {
		return StateClosed, StateClosed, fmt.Errorf("unexpected lua result type")
	}

	initialState := State(arr[0].(int64))
	newState := State(arr[1].(int64))
	return initialState, newState, nil
}

const RecordFailureLuaScript = `
local stateKey = KEYS[1]
local failsKey = KEYS[2]
local openTimeKey = KEYS[3]
local now = tonumber(ARGV[1])

local state = tonumber(redis.call("GET", stateKey) or "0")

if state == 2 then -- HalfOpen
    -- Failed while HalfOpen, immediately transition back to Open
    redis.call("SET", stateKey, "1")
    redis.call("SET", openTimeKey, tostring(now))
    return {2, 1}
else
    redis.call("INCR", failsKey)
    return {state, state}
end
`

func (cb *CircuitBreaker) RecordFailure(ctx context.Context, backend string) (State, State, error) {
	stateKey := fmt.Sprintf("cb:%s:state", backend)
	failsKey := fmt.Sprintf("cb:%s:fails", backend)
	openTimeKey := fmt.Sprintf("cb:%s:opentime", backend)
	now := time.Now().Unix()

	res, err := cb.client.Eval(ctx, RecordFailureLuaScript, []string{stateKey, failsKey, openTimeKey}, now).Result()
	if err != nil {
		return StateClosed, StateClosed, err
	}
	
	arr, ok := res.([]interface{})
	if !ok || len(arr) != 2 {
		return StateClosed, StateClosed, fmt.Errorf("unexpected lua result type")
	}

	initialState := State(arr[0].(int64))
	newState := State(arr[1].(int64))
	return initialState, newState, nil
}
