-- Thin wrappers over the vshard router internals that Rust cannot reach yet.
-- SQL dispatch itself lives in `src/sql/dispatch.rs`. These wrappers go away
-- once the new sharding subsystem replaces vshard routing.

local fiber = require('fiber')
local lerror = require('vshard.error')
local vconsts = require('vshard.consts')

local dispatch = {}

local function get_router_for_tier(tier_name)
    return _G.pico.get_router_for_tier(tier_name)
end

-- Returns the UUIDs of all replicasets in the vshard route map of the tier.
dispatch.replicasets_from_tier = function(tier_name)
    local router = get_router_for_tier(tier_name)
    local uuids = {}
    for uuid, _ in pairs(router:routeall()) do
        table.insert(uuids, uuid)
    end
    return uuids
end

dispatch.bucket_into_rs = function(bucket_id, tier)
    local router = _G.pico.router[tier] or get_router_for_tier(tier)
    -- A cached route, as `router:route` returns it, without the wrappers of the
    -- router API: of all their checks only these two apply to a call from here.
    if router.is_configured and router.is_enabled then
        local rs = router.route_map[bucket_id]
        if rs ~= nil then
            return rs.uuid, nil
        end
    end
    local rs, err = router:route(bucket_id)
    if err ~= nil then
        return nil, err
    end
    return rs.uuid, nil
end

--
-- Whether vshard considers the replica fit for reads.
--
-- A read-only copy of `replicaset_check_replica_health` from
-- vshard/vshard/replicaset.lua; compare the two when bumping the vshard
-- submodule. Unlike vshard's `replica_check_backoff`, it does not clear
-- an expired `backoff_ts`, it only compares the timestamps.
--
-- `is_replication_alive` is computed once per replicaset by the caller.
--
local function replica_is_healthy(replica, is_replication_alive, now)
    if replica.backoff_ts ~= nil and
       replica.backoff_ts + vconsts.REPLICA_BACKOFF_INTERVAL > now then
        return false
    end
    -- `down_ts` set does not mean the replica is disconnected: it may be
    -- fetching the schema or authenticating. It is unhealthy only when it has
    -- been down for too long.
    if replica.down_ts ~= nil and
       now - replica.down_ts >= vconsts.FAILOVER_DOWN_TIMEOUT then
        return false
    end
    if replica.net_sequential_fail >= replica.failover_sequential_fail_count then
        return false
    end
    -- A replica with a broken or lagging upstream has stale data. This only
    -- counts when some node of the replicaset has alive replication.
    if is_replication_alive and replica.health_status == vconsts.STATUS.RED then
        return false
    end
    return true
end

local function replicaset_is_replication_alive(replicaset)
    for _, r in pairs(replicaset.replicas) do
        local is_master = r == replicaset.master
        if (is_master and r.health_status == vconsts.STATUS.GREEN) or
           (not is_master and r.health_status ~= vconsts.STATUS.RED) then
            return true
        end
    end
    return false
end

-- When `replicaset_read_candidates` last asked vshard to connect to a replica.
local connect_requested_at = setmetatable({}, {__mode = 'k'})

--
-- Returns the instance names of the replicas of the replicaset that are
-- connected and healthy, in the vshard priority order. The master is not
-- excluded: Rust filters the candidates against the catalog.
--
-- Returns an empty list if the route map has no such replicaset, e.g. when a
-- reconfiguration replaced it between planning and dispatch.
--
dispatch.replicaset_read_candidates = function(replicaset_uuid, tier_name)
    local router = get_router_for_tier(tier_name)
    local replicaset = router:routeall()[replicaset_uuid]
    local names = {}
    if replicaset == nil then
        return names
    end
    local now = fiber.clock()
    local is_replication_alive = replicaset_is_replication_alive(replicaset)
    for _, replica in ipairs(replicaset.priority_list) do
        if replica:is_connected() then
            if replica_is_healthy(replica, is_replication_alive, now) then
                table.insert(names, replica.name)
            end
        else
            -- vshard restores a connection it has closed, e.g. on a peer
            -- uuid mismatch, only on a request to the replica: SQL sends
            -- none through vshard. Does not wait for the connection, and asks
            -- as often as net.box reconnects, as the next one may be closed
            -- for the same reason.
            local requested_at = connect_requested_at[replica]
            if requested_at == nil or
               now - requested_at >= vconsts.RECONNECT_TIMEOUT then
                connect_requested_at[replica] = now
                replica:connect()
            end
        end
    end
    return names
end

-- `router_session_id` returns the vshard ref session of the refs this instance
-- takes on storages as a router. Rust owns the session.
local function init(router_session_id)
    if rawget(_G, 'pico') == nil then
        error("dispatch must be initialized after pico module was set!")
    end
    _G.pico.dispatch = dispatch
    -- The same module instance as vshard's own: a bucket move collects the
    -- expired refs of one instance only, the one in vshard.registry.
    local lref = require('vshard.storage.ref')
    _G.pico.dispatch.lref = lref
    -- vshard counts a ref in the scheduler and then reads the `status` index
    -- of `_bucket`. Until the index is created, e.g. while a new replicaset of
    -- a sync tier elects its master, that throws and leaves the count behind,
    -- which holds bucket moves back until a restart. vshard creates the space
    -- and its indexes one after another, each waiting for the quorum there.
    local lref_add = lref.add
    lref.add = function(rid, sid, timeout)
        local bucket = box.space._bucket
        if bucket == nil or bucket.index.status == nil then
            return nil, lerror.vshard(lerror.code.STORAGE_CFG_IS_IN_PROGRESS)
        end
        return lref_add(rid, sid, timeout)
    end
    -- Rust releases a storage ref taken without Lua through it when a bucket
    -- move waits. The scheduler is looked up on the call: loaded here, before
    -- vshard.storage, it would let an early lref.add count a ref and then fail
    -- on the missing storage module, leaving the count behind.
    _G.pico.dispatch.sched_ref_end = function(count)
        return require('vshard.registry').storage_sched.ref_end(count)
    end
    -- The session of the refs this instance takes on storages as a router.
    _G.pico.dispatch.session_id = router_session_id
end

return {
    init = init
}
