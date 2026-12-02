-- Must precede this script's first write so that the `TIME` call below is
-- permitted on servers with `lua-replicate-commands no` (Redis 6 and older).
-- A no-op returning true on Redis >= 7, where effects replication is the
-- only mode. Don't remove.
redis.replicate_commands();

local mid = _:mid;
local t   = redis.call('TIME'); -- Server clock, avoids client clock skew
local now = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000); -- Epoch msecs

--[[include:msg-status-fn]]
local status, is_bo, is_rq, exp_lock, exp_bo = msg_status(mid, now);
-- Return {action, error}

local can_upd    = (_:can-upd?   == '1');
local can_rq     = (_:can-rq?    == '1');
local reset_ibo  = (_:reset-ibo? == '1');

local interrupt_sleep = function ()
   if     redis.call('rpoplpush', _:qk-isleep-a, _:qk-isleep-b) then
   elseif redis.call('rpoplpush', _:qk-isleep-b, _:qk-isleep-a) then
   else   redis.call('lpush',     _:qk-isleep-a, '_'); end -- Init
end

local reset_init_backoff = function()
   local init_bo = tonumber(_:init-bo);
   if (init_bo ~= 0) then
      redis.call('hset', _:qk-backoffs, _:mid, now + init_bo);
      return true;
   else
      redis.call('hdel', _:qk-backoffs, _:mid);
      return false;
   end
end

local reschedule_in_queue = function()
   -- As `reset_init_backoff`, but when this makes a queued mid due earlier
   -- also ensure that workers notice promptly: wake a sleeper, and lower the
   -- due hint of any worker lap that has already passed this mid.
   local new_due = now + tonumber(_:init-bo);
   reset_init_backoff();

   if (is_bo and (new_due < exp_bo)) then
      local next_due = tonumber(redis.call('get', _:qk-next-due));
      if (next_due and (new_due < next_due)) then
         redis.call('set', _:qk-next-due, new_due);
      end
      interrupt_sleep();
   end
end

local reset_in_queue = function()
   redis.call('hset',   _:qk-messages, _:mid, _:mcnt);
   redis.call('hsetnx', _:qk-udts,     _:mid, now);

   local lock_ms = tonumber(_:lock-ms);
   if   (lock_ms ~= -1) then
      redis.call('hset', _:qk-lock-times, _:mid, lock_ms);
   else
      redis.call('hdel', _:qk-lock-times, _:mid);
   end
end

local reset_in_requeue = function()
   redis.call('hset', _:qk-messages-rq, _:mid, _:mcnt);

   local lock_ms = tonumber(_:lock-ms);
   if   (lock_ms ~= -1) then
      redis.call('hset', _:qk-lock-times-rq, _:mid, lock_ms);
   else
      redis.call('hdel', _:qk-lock-times-rq, _:mid);
   end
end

local ensure_update_in_requeue = function()
   if is_rq then
      if can_upd then
	 reset_in_requeue();
	 return {'updated'};
      else
	 return {false, 'already-queued'};
      end
   else
      reset_in_requeue();
      return {'added'};
   end
end

local clear_stale_lock = function()
   -- Status 'queued' means any lock has expired. Clear the stale lock +
   -- fencing token when the producer re-asserts this message so that the
   -- previous (stalled) handler can no longer finalize or extend, which
   -- could otherwise discard the re-asserted work.
   redis.call('hdel', _:qk-locks,       _:mid);
   redis.call('hdel', _:qk-lock-tokens, _:mid);
end

local add_new = function(has_entry)
   -- Ensure that mid-circle is initialized
   if redis.call('exists', _:qk-mid-circle) ~= 1 then
      redis.call('lpush',  _:qk-mid-circle, 'end-of-circle');
   end

   if reset_init_backoff() then
      if not has_entry then
         redis.call('lpush', _:qk-mid-circle, _:mid); -- -> Maintenance queue
      end

      -- Ensure that workers sleep no later than this backoff's expiry
      local due      = now + tonumber(_:init-bo);
      local next_due = tonumber(redis.call('get', _:qk-next-due));
      if ((not next_due) or (due < next_due)) then
         redis.call('set', _:qk-next-due, due);
      end
   else
      redis.call('lpush', _:qk-mids-ready, _:mid); -- -> Priority queue
   end

   reset_in_queue();
   interrupt_sleep();
   return {'added'};
end

local clear_done = function()
   -- As dequeue.lua's full GC, but keeps mid's existing list entry
   redis.call('hdel', _:qk-messages,      _:mid);
   redis.call('hdel', _:qk-messages-rq,   _:mid);
   redis.call('hdel', _:qk-lock-times,    _:mid);
   redis.call('hdel', _:qk-lock-times-rq, _:mid);
   redis.call('hdel', _:qk-udts,          _:mid);
   redis.call('hdel', _:qk-locks,         _:mid);
   redis.call('hdel', _:qk-backoffs,      _:mid);
   redis.call('hdel', _:qk-nattempts,     _:mid);
   redis.call('hdel', _:qk-lock-tokens,   _:mid);
   redis.call('srem', _:qk-done,          _:mid);
   redis.call('srem', _:qk-requeue,       _:mid);
end

if (status == 'nx') then
   -- {nil, _bo, _rq} -> add to queue
   return add_new(false);

elseif (status == 'queued') then
   if can_upd then
      -- {queued, *bo, _rq} -> update in queue
      if reset_ibo then reschedule_in_queue(); end
      reset_in_queue();
      clear_stale_lock();
      return {'updated'};
   elseif reset_ibo then
      -- {queued, *bo, _rq} -> reschedule in queue
      reschedule_in_queue();
      clear_stale_lock();
      return {'updated'};
   else
      return {false, 'already-queued'};
   end

elseif (status == 'locked') then

   if can_rq then
      -- {locked, _bo, *rq} -> ensure/update in requeue
      return ensure_update_in_requeue();
   else
      return {false, 'locked'};
   end

elseif (status == 'done') then

   if is_bo then
      if can_rq then
	 -- {done, +bo, *rq} -> ensure/update in requeue
	 return ensure_update_in_requeue();
      else
	 return {false, 'backoff'};
      end
   elseif (is_rq or (tonumber(_:init-bo) == 0)) then
      -- {done, -bo, *rq} -> ensure/update in requeue
      -- (We're appropriating the requeue mechanism here)

      if not is_rq then -- Else already pending
         -- Move (don't copy) mid's entry from circle to priority queue, so
         -- that re-enqueues after handling can't accumulate entries. LREM
         -- scans from circle head, where dequeued mids go: short if
         -- re-enqueued soon after handling, else up to O(n).
         redis.call('lrem',  _:qk-mid-circle, 1, _:mid);
         redis.call('lpush', _:qk-mids-ready, _:mid); -- -> Priority queue
         interrupt_sleep();
      end

      return ensure_update_in_requeue();
   else
      -- {done, -bo, -rq} with init backoff (which requeue would ignore)
      -- -> add as new, as if already GC'd
      clear_done();
      return add_new(true);
   end

end

return {false, 'unexpected'};
