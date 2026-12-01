-- rCache scripting sandbox, run once per interpreter before any user code.
--
-- Reproduces Redis 7.2's Lua environment: the redis API, Redis's pcall
-- semantics, and globals protection. Redis marks tables read-only inside its
-- patched Lua; here every protected table is replaced by an empty proxy whose
-- metatable forwards reads to the real table and rejects writes. All real
-- tables stay reachable only through locals of this chunk.
--
-- Arguments: N (native helpers implemented in Rust), is_functions (true for
-- the Redis Functions interpreter), allow_deprecated (setfenv/getfenv/newproxy).

local N, is_functions, allow_deprecated = ...

local G = _G
local type, error, next, select, tostring, rawget, rawset =
      type, error, next, select, tostring, rawget, rawset
local setmt, getmt = setmetatable, getmetatable
local pcall_raw, xpcall_raw, unpack_raw = pcall, xpcall, unpack
local loadstring_raw, ipairs_raw, pairs_raw = loadstring, ipairs, pairs
local tconcat, tinsert, tremove, tsort = table.concat, table.insert, table.remove, table.sort
local co_resume = coroutine.resume
local sbyte = string.byte
local string_real = string

local RO_MSG = "Attempt to modify a readonly table"

-- Globals Redis does not expose.
local removed = {'print', 'dofile', 'loadfile', 'module', 'require', 'package',
                 'io', 'os', 'debug'}
if not allow_deprecated then
    removed[#removed + 1] = 'setfenv'
    removed[#removed + 1] = 'getfenv'
    removed[#removed + 1] = 'newproxy'
end
for i = 1, #removed do G[removed[i]] = nil end
-- Only os.clock() survives the sandbox, as in Valkey.
G.os = {clock = N.os_clock}

---------------------------------------------------------------------------
-- Read-only proxies.
---------------------------------------------------------------------------
local ro = setmt({}, {__mode = 'k'})        -- proxy -> real table
local proxy_of = setmt({}, {__mode = 'k'})  -- real table -> proxy
local mt_view = setmt({}, {__mode = 'k'})   -- proxy -> what getmetatable() returns

local function deny_newindex() error(RO_MSG, 2) end

local function protect(t)
    local p = proxy_of[t]
    if p then return p end
    p = setmt({}, {__index = t, __newindex = deny_newindex, __metatable = false})
    ro[p] = t
    proxy_of[t] = p
    return p
end

local visited = setmt({}, {__mode = 'k'})
local function deep_protect(t)
    if ro[t] then return t end
    local p = protect(t)
    if visited[t] then return p end
    visited[t] = true
    for k, v in next, t do
        if type(v) == 'table' then rawset(t, k, deep_protect(v)) end
    end
    return p
end

local function missing_global(_, k)
    error("Script attempted to access nonexistent global variable '" .. tostring(k) .. "'", 2)
end
local function error_on_missing(t)
    return setmt(t, {__index = missing_global})
end

---------------------------------------------------------------------------
-- redis API.
---------------------------------------------------------------------------
local I = {}  -- per-run natives installed by the engine (I.exec)

local function ret(ok, ...)
    if not ok then error((...)) end
    return ...
end

local function check_single_string(...)
    local s = ...
    if select('#', ...) ~= 1 or type(s) ~= 'string' then return nil end
    return s
end

-- Long argument lists travel in a table: a native function cannot receive
-- more arguments than the C stack limit (8000) allows.
local function exec(op, ...)
    local n = select('#', ...)
    if n > 64 then return I.exec(op, I, n, {...}) end
    return I.exec(op, ...)
end

local redis = {}
redis.call = function(...) return ret(exec(1, ...)) end
redis.pcall = function(...) return ret(exec(2, ...)) end
redis.setresp = function(...) return ret(exec(3, ...)) end
redis.set_repl = function(...) return ret(exec(4, ...)) end
redis.acl_check_cmd = function(...) return ret(exec(5, ...)) end
redis.sha1hex = function(...) return ret(N.sha1hex(...)) end
redis.error_reply = function(...)
    local s = check_single_string(...)
    if not s then return N.error_table('wrong number or type of arguments') end
    if sbyte(s, 1) ~= 45 then s = '-' .. s end
    return N.error_table(s)
end
redis.status_reply = function(...)
    local s = check_single_string(...)
    if not s then return N.error_table('wrong number or type of arguments') end
    return {ok = s}
end

local function add_common(t)
    t.log = function(...) return ret(N.log(...)) end
    t.LOG_DEBUG = 0
    t.LOG_VERBOSE = 1
    t.LOG_NOTICE = 2
    t.LOG_WARNING = 3
    t.REDIS_VERSION = N.version
    t.REDIS_VERSION_NUM = N.version_num
    t.VALKEY_VERSION = N.valkey_version
    t.VALKEY_VERSION_NUM = N.valkey_version_num
    t.SERVER_NAME = N.server_name
end
add_common(redis)
redis.REPL_NONE = 0
redis.REPL_AOF = 1
redis.REPL_SLAVE = 2
redis.REPL_REPLICA = 2
redis.REPL_ALL = 3
if not is_functions then
    redis.breakpoint = function() return false end
    redis.debug = function() end
    redis.replicate_commands = function() return true end
end
G.redis = redis
-- Valkey's name for the same API table.
G.server = redis

math.random = N.random
math.randomseed = N.randomseed

---------------------------------------------------------------------------
-- Builtin overrides.
---------------------------------------------------------------------------

-- Redis's pcall: an error table is reduced to its message. Errors raised
-- because the script was killed cannot be caught.
local function after_pcall(ok, ...)
    if not ok then
        local e = ...
        if N.killed() then error(e, 0) end
        if type(e) == 'table' then
            local m = e.err
            if type(m) == 'string' or type(m) == 'number' then return false, m end
        elseif type(e) == 'userdata' then
            return false, N.errmsg(e)
        end
    end
    return ok, ...
end
local function after_xpcall(ok, ...)
    if not ok and N.killed() then error((...), 0) end
    return ok, ...
end
pcall = function(...) return after_pcall(pcall_raw(...)) end
xpcall = function(...) return after_xpcall(xpcall_raw(...)) end
coroutine.resume = function(...) return after_xpcall(co_resume(...)) end

-- unpack: reject ranges whose size overflows a C int (Lua 5.1.5 bug fixed
-- in Redis's bundled Lua).
unpack = function(...)
    local n = select('#', ...)
    local t, i, j = ...
    if ro[t] then t = ro[t] end
    if n >= 2 then
        if i == nil then i = 1 end
        if j == nil and type(t) == 'table' then j = #t end
        if type(i) == 'number' and type(j) == 'number' then
            if i > j then return end
            if j - i >= 2147483647 then error("too many results to unpack", 0) end
        end
    end
    return unpack_raw(t, select(2, ...))
end

-- Binary chunks are refused (Redis disables loading precompiled code).
loadstring = function(s, ...)
    if type(s) == 'string' and sbyte(s, 1) == 27 then
        return nil, "binary code loading is not supported"
    end
    return loadstring_raw(s, ...)
end
load = function(f, name)
    if type(f) ~= 'function' then return loadstring_raw(f, name) end
    local parts = {}
    while true do
        local piece = f()
        if piece == nil or piece == '' then break end
        if type(piece) ~= 'string' then return nil, "reader function must return a string" end
        parts[#parts + 1] = piece
    end
    return loadstring(tconcat(parts), name or '=(load)')
end

local function guard(f)
    return function(t, ...)
        if ro[t] then error(RO_MSG, 2) end
        return f(t, ...)
    end
end
setmetatable = guard(setmt)
G.rawset = guard(rawset)
table.insert = guard(tinsert)
table.remove = guard(tremove)
table.sort = guard(tsort)

G.rawget = function(t, ...)
    if ro[t] then return rawget(ro[t], ...) end
    return rawget(t, ...)
end
getmetatable = function(o)
    if ro[o] then return mt_view[o] end
    local m = getmt(o)
    if m ~= nil and type(o) == 'string' then return protect(m) end
    return m
end
G.next = function(t, k)
    local r = ro[t]
    if r then return next(r, k) end
    return next(t, k)
end
local next_wrapped = G.next
pairs = function(t)
    if ro[t] then return next_wrapped, t, nil end
    return pairs_raw(t)
end
local function ro_inext(p, i)
    i = i + 1
    local v = ro[p][i]
    if v ~= nil then return i, v end
end
ipairs = function(t)
    if ro[t] then return ro_inext, t, 0 end
    return ipairs_raw(t)
end

---------------------------------------------------------------------------
-- Lock everything down.
---------------------------------------------------------------------------
local global_view = protect({__index = missing_global})

-- Run f(a, b) under the engine's message handler (Lua 5.1's xpcall does
-- not forward arguments).
local function run(f, handler, a, b)
    return xpcall_raw(function() return f(a, b) end, handler)
end

local out = {I = I, G = G, xpcall = run}

if is_functions then
    -- Globals while FUNCTION LOAD runs the library code: only the library API.
    local load_api = {}
    load_api.register_function = function(...)
        local e = N.register_function(...)
        if e then error(e) end
    end
    add_common(load_api)
    error_on_missing(load_api)
    local load_env = error_on_missing({redis = load_api, server = load_api})
    deep_protect(load_env)

    -- The environment table every library function sees. Its __index is
    -- switched by the engine between load_env and the runtime globals.
    local env_meta = {__index = G, __newindex = deny_newindex, __metatable = false}
    local P = setmt({}, env_meta)
    ro[P] = G
    proxy_of[G] = P
    mt_view[P] = global_view
    error_on_missing(G)
    deep_protect(G)
    out.P = P
    out.env_meta = env_meta
    out.load_env = load_env
else
    error_on_missing(G)
    local P = deep_protect(G)
    mt_view[P] = global_view
    out.P = P
end

getmt('').__index = proxy_of[string_real]

return out
