<?php

declare(strict_types=1);

namespace Workflow\Middleware;

use Illuminate\Container\Container;
use Illuminate\Contracts\Cache\Repository as Cache;
use Illuminate\Support\InteractsWithTime;
use Illuminate\Support\Str;

class WithoutOverlappingUsingRedisMiddleware
{
    use InteractsWithTime;

    public const WORKFLOW = 1;

    public const ACTIVITY = 2;

    public string $key;

    public int $type;

    public $releaseAfter;

    public $expiresAfter;

    public string $prefix = 'laravel-workflow-overlap:';

    private $redis;

    public function __construct($workflowId, $type, $releaseAfter = 0, $expiresAfter = 0)
    {
        $this->key = "{$workflowId}";
        $this->type = $type;
        $this->releaseAfter = $releaseAfter;
        $this->expiresAfter = $this->secondsUntil($expiresAfter);

        $cache = Container::getInstance()->make(Cache::class);
        $this->redis = $cache->getStore()->connection();
    }

    public function handle($job, $next)
    {
        $locked = $this->lock($job);

        if ($locked) {
            try {
                $next($job);
            } finally {
                $shouldSignal = $this->unlock($job);
                if (isset($job->onUnlock) && is_callable($job->onUnlock)) {
                    ($job->onUnlock)($shouldSignal);
                }
            }
        } elseif ($this->releaseAfter !== null) {
            $job->release($this->releaseAfter);
        }
    }

    public function getLockKey()
    {
        return $this->prefix . $this->key;
    }

    public function getWorkflowSemaphoreKey()
    {
        return $this->getLockKey() . ':workflow';
    }

    public function getActivitySemaphoreKey()
    {
        return $this->getLockKey() . ':activity';
    }

    public function lock($job)
    {
        switch ($this->type) {
            case self::WORKFLOW:
                return $this->acquireWorkflowLock();

            case self::ACTIVITY:
                $job->key = $this->getActivitySemaphoreKey() . ':' . (string) Str::uuid();
                return $this->acquireActivityLock($job);

            default:
                return false;
        }
    }

    private function acquireWorkflowLock(): bool
    {
        $script = <<<'LUA'
local workflowKey = KEYS[1]
local activityKey = KEYS[2]

local workflowSemaphore = tonumber(redis.call('GET', workflowKey) or '0')
if workflowSemaphore > 0 then return 0 end

local activityCount = redis.call('SCARD', activityKey)
if activityCount > 0 then return 0 end

redis.call('INCR', workflowKey)
return 1
LUA;

        $result = $this->redis->eval(
            $script,
            2,
            $this->getWorkflowSemaphoreKey(),
            $this->getActivitySemaphoreKey()
        );

        return (bool) $result;
    }

    private function acquireActivityLock($job): bool
    {
        $script = <<<'LUA'
local workflowKey = KEYS[1]
local activityKey = KEYS[2]
local jobKey = KEYS[3]
local expiresAfter = tonumber(ARGV[1])

local workflowSemaphore = tonumber(redis.call('GET', workflowKey) or '0')
if workflowSemaphore > 0 then return 0 end

if expiresAfter > 0 then
    redis.call('SET', jobKey, '1', 'EX', expiresAfter)
else
    redis.call('SET', jobKey, '1')
end

redis.call('SADD', activityKey, jobKey)
return 1
LUA;

        $result = $this->redis->eval(
            $script,
            3,
            $this->getWorkflowSemaphoreKey(),
            $this->getActivitySemaphoreKey(),
            $job->key,
            [$this->expiresAfter]
        );

        return (bool) $result;
    }

    public function unlock($job): bool
    {
        switch ($this->type) {
            case self::WORKFLOW:
                return $this->releaseWorkflowLock();

            case self::ACTIVITY:
                return $this->releaseActivityLock($job);

            default:
                return true;
        }
    }

    private function releaseWorkflowLock(): bool
    {
        $script = <<<'LUA'
local workflowKey = KEYS[1]

local workflowSemaphore = tonumber(redis.call('GET', workflowKey) or '0')
if workflowSemaphore > 0 then
    redis.call('SET', workflowKey, workflowSemaphore - 1)
end

return 1
LUA;

        $this->redis->eval(
            $script,
            1,
            $this->getWorkflowSemaphoreKey()
        );

        return true;
    }

    private function releaseActivityLock($job): bool
    {
        $script = <<<'LUA'
local activityKey = KEYS[1]
local jobKey = KEYS[2]

redis.call('SREM', activityKey, jobKey)
redis.call('DEL', jobKey)

local remaining = redis.call('SCARD', activityKey)

if remaining == 0 then
    return 1
end
return 0
LUA;

        $result = $this->redis->eval(
            $script,
            2,
            $this->getActivitySemaphoreKey(),
            $job->key
        );

        return (bool) $result;
    }
}