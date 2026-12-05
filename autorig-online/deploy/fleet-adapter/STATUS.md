# worker-4090 3D (Hunyuan3D-2.1) - status, newest first

Doc (what/where/md5/rollback): `R:\autorig\autorig-online\docs\worker-4090-hunyuan-priority-20261003.md`

## 2026-10-03 09:12 - after the 05:40-08:10 account-limit stop; probe fix measured
- The detached pieces ran through the stop: 05:49-06:46 ~34 agent jobs back to back, all first attempt, 71-98 s;
  Hunyuan idle-stopped 06:51:58, lease released 06:51:59; tunnels dropped once (~05:22) and were back by 05:23.
- Site-side probe (VPS, 10 s timeout) at 85 % CPU: 17/20 (3 timeouts) - server-status spawned nvidia-smi / PDH /
  process scans inline. Fix 09:09 (adapter md5 F16A2EF3...): sampler thread + snapshot, cheap adopted-pid check.
  After: 20/20 at 88 % CPU (median 0.43 s, max 5.9 s), 30/30 at 67 % (median 0.22 s, max 0.36 s).
- Totals 02:35-06:46: 64 agent jobs, 63 Completed, 1 Failed (my 03:23 PAUSE); accept->GLB median 92 s; gen median
  86 s (73 s before the game, 153 s while other sessions loaded the PC, 82 s overnight); GPU wait median 0 s (max
  22 s); 1 retry used; 63 standard + 1 high. Farm renders on the card overall: 26.
- Now: gate open (no 3D), Hunyuan stopped, renderfin has worker-4090 online via 19410, all 4 pieces + ComfyUI up.

## 2026-10-03 05:40 - probes under saturated CPU
- 05:27 degraded mode tripped as designed (a 293 s mesh): bias off, idle f7/f12 take new jobs.
- Other sessions' Blender used ~95 % of 32 cores; adapter healthz 9 s, server-status up to 20 s -> the site's 10 s
  probe missed the 4090 at times. Adapter + gate raised to above-normal priority (live at 05:38, in code for
  restarts; md5 adapter 97BA4FC1..., gate 9FD550AC...). 4/4 VPS probes answered afterwards.

## 2026-10-03 05:18 - PC overload, degraded routing added
- ~05:00 other sessions (Unity presentation player, ffmpeg, Blender) took the CPU to 99.7 %: Hunyuan ~6 GiB resident,
  steps 13-49 s/it, one mesh 1108 s (shape 832 s); the job queued behind it waited ~20 min. Load eased by 05:13.
- New: a mesh > 240 s (or the running one past 240 s) drops the route bias for 10 min, so idle f7/f12 win ties.
  adapter.py md5 A6C07BBD..., up 05:17:23 (RESTART set 05:03, waited for the 2 jobs in hand).

## 2026-10-03 04:44 - steady
- Agent jobs on the 4090 since 02:48: 19 (17 Completed, 1 Failed = my 03:23 PAUSE, 1 running). Accept->GLB median
  109 s (74-538), generation median 94 s, GPU wait median 0 s (max 22 s, the 04:17 farm-render drain). 1 retry used
  (03:18 profile switch). 18 standard, 1 high. All components up; RAM available ~22 GiB with Hunyuan warm.

## 2026-10-03 04:28 - live preemption seen; warm window 300 s
- 04:17 a props job arrived while ComfyUI rendered for the farm: lease at once, render finished 21 s later, /free
  dropped VRAM 20.6 -> 6.1 GiB, Hunyuan cold start 155 s, mesh done 346 s. Next props job warm: 156 s.
- Hunyuan (mmgp profile 5) keeps all weights in RAM: 47 GiB committed, ~12 GiB resident under pressure -> PC at
  7.9 GiB available, loads/meshes 2-3x slower than at 02:5x. Warm window cut 600 -> 300 s (adapter md5 C6788805...,
  graceful restart at a lull 04:26:45 -> up 04:27:06).

## 2026-10-03 04:18 - the owner left cs2 (04:09:49); VRAM check fixed
- After the game the 4090 answered 503 "busy with other apps (5.9 GiB VRAM available)" although the VRAM was ComfyUI's
  own fleet render: ComfyUI v0.37 allocates with cudaMallocAsync and its torch counter said 0.84 GiB while it held
  12.9 GiB. The routing check now reads per-process VRAM from the Windows GPU counters (PDH via ctypes, 0.5 s,
  no WMI): ComfyUI and our Hunyuan never count as "other apps". adapter.py md5 E7BC0944..., up 04:17:14 (graceful).
  The site sees the 4090 again: HTTP 200, load -2.
- Cold start after the drain: if ComfyUI still holds > 2 GiB after /free, /free is repeated (max 1/min, logged).

## 2026-10-03 03:57 - WMI jam vs Python; RAM floor 24 GiB
- 03:52 an adapter restart hung 98 s (1 thread, no output) until WMI recovered: Python 3.12's platform module
  queries WMI. adapter.py/gate.py now stub platform._wmi_query (fallbacks). Restart 03:56: up in 13 s.
  adapter.py md5 DA2F57AA... (running); gate.py B7CC9BFC... (running since 03:59, restarted while idle).
- Cold-start RAM floor 32 -> 24 GiB available (32 would refuse 3D right after the game for no gain).
- Tests rerun on the new code: gate 16/16, wait paths 10/10, renderfin protocol 8/8.
- Owner still in cs2: 3D -> f7/f12; the card rendered fleet jobs since 03:44 (LTX-10Eros video, Krea 2 image, ...).

## 2026-10-03 03:50 - watchdog no longer trusts WMI
- 03:47 WMI listed 1 of 3 ssh processes with no error (memory pressure): a watchdog trusting it would end live
  tunnels. start.ps1 (md5 2A09B2FE...) now uses health URLs, netstat and PID files (pids\*.pid + Get-Process);
  the stale-port helper runs only when our recorded tunnel process is gone. Both live tunnels adopted 03:49.
- While the owner plays (cs2) the 4090 gives no 3D (503 -> f7/f12) and serves fleet renders as before
  (ComfyUI rendered again from 03:44). Unit test of the wait paths (game / drain / RAM / timeout): 10/10.

## 2026-10-03 03:46 - owner-first guard live (the owner is playing cs2)
- cs2 since 03:15. Hunyuan (mmgp profile 5) holds ~30 GB RAM / ~50 GB committed: a 03:31 reload left 1-3 GB
  free RAM; load 216 s, meshes 344-370 s. New adapter code (md5 89273438...): while a game runs the box answers
  503 "the owner is playing (cs2.exe)", Hunyuan is stopped when not generating (03:44:15, free RAM 2.7 -> 11.8 GB),
  queued jobs wait <= 25 min then "resubmit", the lease is let go (renders as before while he plays).
  Cold start also needs >= 32 GiB available RAM and >= 10 GiB free VRAM.
- PAUSE now refuses NEW jobs only (the first swap's PAUSE failed the Patient agent's queued job 03:23:48; its
  client resubmits). Code swapped twice with the RESTART flag (03:25:39, 03:43:27): no job lost.
- Profile switch fixed: 03:31:35 high -> standard clean (port waited).
- Second network outage 03:20-03:30: the watchdog's stale-port helper ended the dead 15409 session at 03:28:53;
  tunnels back 03:29. Site job ecfd748e (end-to-end on the new code) Completed.
- Protocol: owner-first note appended (md5 5e2c81bc...). Doc updated.
- Totals since 02:35: 13 jobs on the 4090 - 12 Completed (3 my tests + 9 agent jobs), 1 Failed (my PAUSE,
  Patient). Agents: Ape, Patient, gurney, IV stand, privacy screen, Orderly, OrderlyMop, OrderlyHigh, wheelchair.

## 2026-10-03 03:24 (local, UTC+7) - live; hardening after the 02:50-03:10 session cutoff
- Verified after the cutoff: gate held by hy3d-adapter; renderfin worker-4090 url 19410 (offline while held);
  site-3d-extra-workers.json md5 45047a7e...; "4090 LIVE" section present in the lock protocol (since 02:45).
- Fleet renders on the 4090: none since ComfyUI v0.37 started at 02:48 (ComfyUI history empty) - 3D held the card the
  whole time; renderfin's /queue probes got 423 2-3x/min.
- 03:09/03:12 the PC's VPN reconnected (network state events) and killed every ssh tunnel; the VPS kept the dead
  listeners ~6 min, so the 4090 was unreachable 03:05-03:14. Fix: watchdog every minute + VPS helper
  ~/fleet4090/clear_stale_port.sh (whitelist 15409/19410) when the local tunnel is gone; keepalive 15 s x 2.
  Tested 03:19: ended the 19410 session on purpose -> restored by the task at 03:20:04.
- 03:18 bug: standard -> high profile switch re-adopted the dying Hunyuan ("port taken"), retry-once saved the job.
  Fixed in adapter.py (wait for the port; prefer jobs for the loaded profile, patience 300 s; RESTART flag for
  graceful updates). New code goes live via PAUSE + swap when the two jobs in hand finish.
- Jobs on the 4090 so far: 2 tests + 9 agent jobs, all Completed (74-174 s; warm standard mostly 74-113 s).

## 2026-10-03 02:45 - live
- Tunnel 15409 up; site job through /api/3dmodel routed to worker-4090 and completed in 108 s (warm).
- Lock protocol: "4090 LIVE" appended (two lock files, same URL).
- Scheduled task "AutoRig 4090 3D Adapter" registered (Interactive, user; logon + repeat).

## 2026-10-03 02:38 - setup in progress
- gate.py up (127.0.0.1:8987 -> ComfyUI 8988, control 18778); unit test 16/16, renderfin live-client
  protocol test 8/8 (held -> /queue 423 gpu_leased -> offline, submit -> ComfyCapacityWait, history passes).
- renderfin registry: worker-4090 render_server_url 19409 -> 19410 (gate tunnel).
- site registry site-3d-extra-workers.json: worker-4090 notes + priority 1 / route_bias 2 (doc fields).
- adapter.py rewritten (queue of 3, gate lease, drain + VRAM wait, route bias -2, retry once, job index).
- 02:33 first local test refused correctly: RHH capture (Unity) held ~18 GiB VRAM -> 503.
- 02:35 local real test job (bed cut-out ee0df4a57a03.png): Completed 193 s cold (load 72 s).
