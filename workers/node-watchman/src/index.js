/**
 * node-watchman — Cloudflare Worker
 * ---------------------------------------
 * Monitors GitHub Actions workflows across node-1..node-15 repos and
 * Supabase-Actions. Restarts any workflow that has been inactive/dead longer
 * than its grace period.
 *
 * Standalone worker: deliberately separate from workflow-watchman so the node
 * fleet keeps its own cron/token/dashboard and no other worker is disturbed.
 *
 * Repo-specific behaviour:
 *   - node-1..node-15 (secure-rdp.yml):  20 min grace,  8 restarts / 24h max
 *     (checked every 5th minute — long grace, no need for fast polls)
 *   - Supabase-Actions (supabase-host.yml): 1 min grace — 24/7 session chaining
 *     (fast-polled EVERY minute so the handoff gap stays ~1-2 min)
 */

const OWNER = "iamoxyg3nnn-cloud";

// ===== Per-repo configuration ================================================
const REPO_CONFIGS = [
  // Node fleet (1..5) — Go DVR recorders
  { repo: "node-1",   workflow: "secure-rdp.yml", branch: "main", graceMs: 20 * 60 * 1000, throttleMax: 8 },
  { repo: "node-2",   workflow: "secure-rdp.yml", branch: "main", graceMs: 20 * 60 * 1000, throttleMax: 8 },
  { repo: "node-3",   workflow: "secure-rdp.yml", branch: "main", graceMs: 20 * 60 * 1000, throttleMax: 8 },
  { repo: "node-4",   workflow: "secure-rdp.yml", branch: "main", graceMs: 20 * 60 * 1000, throttleMax: 8 },
  { repo: "node-5",   workflow: "secure-rdp.yml", branch: "main", graceMs: 20 * 60 * 1000, throttleMax: 8 },

  // chuglii-supabase — 24/7 self-hosted Supabase for Chuglii.
  // Sessions run ~5h05m then exit cleanly without internal crons or self-chaining.
  // node-watchman is the primary intelligent autotrigger.
  // It checks every 1 min (fastPoll), automatically purges/cancels duplicate queued runs,
  // and starts the next session 30s after completion with ZERO queue delay.
  {
    repo: "chuglii-supabase",
    workflow: "supabase-host.yml",
    branch: "master",
    graceMs: 30 * 1000,
    maxRunDurationMs: 5.5 * 3600 * 1000,
    throttleMax: 15,
    fastPoll: true,
  },

  // chuglii-scraper — 24/7 Automated Multi-Site Video Scraper Fleet.
  {
    repo: "chuglii-scraper",
    workflow: "scrapers-auto-sync.yml",
    branch: "main",
    graceMs: 60 * 1000,
    maxRunDurationMs: 5.5 * 3600 * 1000,
    throttleMax: 15,
    fastPoll: true,
  },
];

const THROTTLE_WINDOW = 24 * 60 * 60 * 1000; // 24 hours
const HEALTH_CHECK_RETRIES = 6;
const HEALTH_CHECK_INTERVAL = 30 * 1000; // 30 seconds

// ===== Per-repo dispatch/notify guards =======================================
// lastDispatchAt: prevents double-dispatch races when the schedule-queued run
// and our dispatch land in the same cron window. lastErrorAt: caps Discord
// error spam to once per 30 min per repo (a broken config was alerting every 5 min).
//
// NOTE: these live in module state, which is per-isolate in Workers. With the
// 1-min cron, a slow health check (up to 3 min) can overlap the next scheduled
// invocation in a different isolate, where the cooldown isn't visible. This is
// acceptable: the active-run check (queued/pending counts as active) catches a
// just-dispatched run within seconds, a duplicate with cancel-in-progress: false
// only QUEUES (never cancels a live session), and throttleMax bounds the blast
// radius. A KV/cache-backed lock would close the window entirely if ever needed.
const DISPATCH_COOLDOWN_MS = 90 * 1000;
const ERROR_NOTIFY_INTERVAL_MS = 30 * 60 * 1000;
const lastDispatchAt = {};
const lastErrorAt = {};

// ===== Helpers ===============================================================

function ghHeaders(token) {
  return {
    Authorization: `Bearer ${token}`,
    "User-Agent": "workflow-watchman/2.0",
    Accept: "application/vnd.github.v3+json",
  };
}

// GitHub secondary rate limits return HTTP 429 with a Retry-After header.
// Wrap every API call so short 429s back off and retry instead of failing
// the whole repo scan/restart. Primary rate limits (403 + ratelimit headers)
// are not retried — those would need to wait up to an hour.
const GH_MAX_ATTEMPTS = 3;
// If GitHub asks us to wait longer than this, don't hammer the endpoint —
// return the 429 and let the next cron cycle (5 min) pick the repo up.
const GH_BACKOFF_BUDGET_SEC = 90;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// Retry-After is seconds ("60") or an HTTP-date; fall back to 5s.
function retryAfterSeconds(resp) {
  const ra = resp.headers.get("Retry-After");
  if (!ra) return 5;
  const secs = Number(ra);
  if (Number.isFinite(secs)) return Math.max(secs, 1);
  const dateMs = Date.parse(ra);
  if (Number.isFinite(dateMs)) {
    return Math.max(Math.ceil((dateMs - Date.now()) / 1000), 1);
  }
  return 5;
}

async function ghFetch(url, headers, init = {}) {
  for (let attempt = 1; attempt <= GH_MAX_ATTEMPTS; attempt++) {
    const resp = await fetch(url, { ...init, headers: { ...headers, ...(init.headers || {}) } });
    if (resp.status !== 429 || attempt === GH_MAX_ATTEMPTS) return resp;
    const wait = retryAfterSeconds(resp);
    if (wait > GH_BACKOFF_BUDGET_SEC) {
      console.log(
        `[gh] 429 on ${url} — Retry-After ${wait}s exceeds budget ${GH_BACKOFF_BUDGET_SEC}s, deferring to next cycle`
      );
      return resp;
    }
    console.log(`[gh] 429 on ${url} — backing off ${wait}s (attempt ${attempt}/${GH_MAX_ATTEMPTS})`);
    await sleep(wait * 1000);
  }
}

function fmtDuration(ms) {
  const h = Math.floor(ms / 3600000);
  const m = Math.floor((ms % 3600000) / 60000);
  if (h > 0) return `${h}h ${m}m`;
  return `${m}m`;
}

// ===== Discord notifications =================================================

async function sendDiscordAlert(env, repo, summary) {
  const url = env.DISCORD_WEBHOOK_URL;
  if (!url) return;
  const fields = [];
  if (summary.deadDuration) fields.push({ name: "Dead for", value: summary.deadDuration, inline: true });
  if (summary.lastConclusion) fields.push({ name: "Last conclusion", value: summary.lastConclusion, inline: true });
  fields.push({ name: "Restarts today", value: String(summary.restartsToday || 0), inline: true });
  const resp = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      embeds: [{
        title: `🔄 ${repo} restarted`,
        color: 15105570,
        description: summary.reason || "",
        fields,
        footer: { text: "node-watchman" },
        timestamp: new Date().toISOString(),
      }],
    }),
  });
  if (!resp.ok) console.error(`[notify] Discord webhook returned ${resp.status}`);
}

async function sendDiscordError(env, repo, message) {
  const url = env.DISCORD_WEBHOOK_URL;
  if (!url) return;
  await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      embeds: [{
        title: `⚠️ ${repo} error`,
        color: 15158332,
        description: message,
        footer: { text: "node-watchman" },
        timestamp: new Date().toISOString(),
      }],
    }),
  });
}

// ===== Dashboard / Metrics ===================================================

// Result cache for the public dashboard (60s TTL): each page view calls the
// GitHub API for EVERY repo, so a public worker URL without caching would let
// anyone exhaust the token's 5000/hr rate limit (DoS on restarts).
const DASHBOARD_CACHE_TTL = 60 * 1000;
let dashboardCache = null;
let dashboardCacheAt = 0;

async function fetchAllStatusCached(env) {
  const now = Date.now();
  if (dashboardCache && now - dashboardCacheAt < DASHBOARD_CACHE_TTL) {
    return dashboardCache;
  }
  dashboardCache = await fetchAllStatus(env);
  dashboardCacheAt = now;
  return dashboardCache;
}

function isDashboardAuthed(request, env) {
  const secret = env.DASHBOARD_TOKEN;
  if (!secret) return true; // no token configured -> open (cache still protects rate limit)
  const provided = request.headers.get("x-watchman-token") || 
    new URL(request.url).searchParams.get("token") || "";
  return provided === secret;
}

const STATUS_ICON = {
  in_progress: "🟢",
  queued: "🟡",
  pending: "🟡",
  completed: "⚪",
};

function renderDashboard(repos) {
  const rows = repos
    .map((r) => {
      const icon = STATUS_ICON[r.status] || "⚪";
      let age = "—";
      if (r.lastRun) {
        const ms = Date.now() - new Date(r.lastRun).getTime();
        if (ms < 60000) age = "<1m";
        else if (ms < 3600000) age = `${Math.floor(ms / 60000)}m`;
        else age = `${Math.floor(ms / 3600000)}h ${Math.floor((ms % 3600000) / 60000)}m`;
      }
      return `<tr>
        <td><strong>${r.name}</strong></td>
        <td>${icon} ${r.status || "no runs"}</td>
        <td>${r.lastRun ? new Date(r.lastRun).toISOString().replace("T", " ").slice(0, 16) + " UTC" : "—"}</td>
        <td>${age}</td>
        <td>${r.restarts ?? 0}</td>
      </tr>`;
    })
    .join("\n");
  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>workflow-watchman</title>
<style>
* { margin:0; padding:0; box-sizing:border-box; }
body { font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif; background:#0b0d11; color:#cdd0d4; padding:40px 20px; }
h1 { font-size:24px; font-weight:600; margin-bottom:4px; color:#e5ebf0; }
.subtitle { color:#6b7280; font-size:14px; margin-bottom:24px; }
table { width:100%; border-collapse:collapse; background:#13161b; border-radius:8px; overflow:hidden; }
th { text-align:left; padding:12px 16px; font-size:12px; text-transform:uppercase; letter-spacing:0.05em; color:#9ca3af; border-bottom:1px solid #1f2937; }
td { padding:12px 16px; border-bottom:1px solid #1a1f26; font-size:14px; }
tr:last-child td { border-bottom:none; }
tr:hover td { background:#1a1f26; }
.badge { display:inline-block; padding:2px 8px; border-radius:4px; font-size:11px; font-weight:600; }
.badge-ok { background:#065f46; color:#6ee7b7; }
.badge-warn { background:#78350f; color:#fcd34d; }
.badge-err { background:#7f1d1d; color:#fca5a5; }
.meta { margin-top:16px; font-size:12px; color:#6b7280; }
.meta span { margin-right:16px; }
a { color:#3b82f6; }
</style>
</head>
<body>
<h1>🛡️ node-watchman</h1>
<p class="subtitle">Monitoring ${repos.length} repos • cron */1 * * * * (fast-poll supabase-actions)</p>
<table>
<thead><tr><th>Repo</th><th>Status</th><th>Last Run</th><th>Age</th><th>Restarts</th></tr></thead>
<tbody>${rows}</tbody>
</table>
<p class="meta">
<span>Last check: ${new Date().toISOString().replace("T", " ").slice(0, 19)} UTC</span>
<span><a href="/__metrics">JSON metrics</a></span>
</p>
</body>
</html>`;
}

function renderMetrics(repos) {
  return {
    checkedAt: new Date().toISOString(),
    totalRepos: repos.length,
    running: repos.filter((r) => r.status === "in_progress").length,
    idle: repos.filter((r) => !r.status || r.status === "completed").length,
    repos: Object.fromEntries(
      repos.map((r) => [
        r.name,
        {
          status: r.status || "no_runs",
          lastRun: r.lastRun,
          lastConclusion: r.lastConclusion,
          restarts: r.restarts ?? 0,
        },
      ])
    ),
  };
}

// ===== Core logic ============================================================

async function evaluateRepo(config, headers) {
  const { repo, workflow, graceMs, throttleMax, maxRunDurationMs } = config;
  const resp = await ghFetch(
    `https://api.github.com/repos/${OWNER}/${repo}/actions/workflows/${workflow}/runs?per_page=30`,
    headers
  );
  if (!resp.ok) throw new Error(`runs API: ${resp.status}`);

  const { workflow_runs: runs } = await resp.json();
  const state = {
    name: repo,
    needsRestart: false,
    status: null,
    lastRun: null,
    lastConclusion: null,
    deadDuration: null,
    restarts: 0,
  };

  // No runs ever → needs restart
  if (!runs || runs.length === 0) {
    state.needsRestart = true;
    state.reason = "No runs ever";
    return state;
  }

  const inProgressRun = runs.find((r) => r.status === "in_progress");
  const queuedRuns = runs.filter((r) => r.status === "queued" || r.status === "pending");

  // 1. AUTO-SWEEPER: Cancel any duplicate queued runs while an active runner is in progress
  if (inProgressRun && queuedRuns.length > 0) {
    for (const q of queuedRuns) {
      console.log(`[${repo}] Cancelling duplicate queued run ${q.id} while run ${inProgressRun.id} is in progress`);
      try {
        await ghFetch(
          `https://api.github.com/repos/${OWNER}/${repo}/actions/runs/${q.id}/cancel`,
          headers,
          { method: "POST" }
        );
      } catch (err) {
        console.error(`[${repo}] Failed to cancel duplicate queued run ${q.id}: ${err.message}`);
      }
    }
  }

  // 2. ACTIVE RUN: If a runner is actively running, check its duration
  if (inProgressRun) {
    const startedAt = new Date(inProgressRun.run_started_at || inProgressRun.created_at).getTime();
    const runDuration = Date.now() - startedAt;
    const maxAllowed = maxRunDurationMs || 6 * 60 * 60 * 1000;

    // Detect frozen/hung runners
    if (runDuration > maxAllowed) {
      console.log(`[${repo}] Run ${inProgressRun.id} hung for ${fmtDuration(runDuration)} (> ${fmtDuration(maxAllowed)}), cancelling hung run`);
      try {
        await ghFetch(
          `https://api.github.com/repos/${OWNER}/${repo}/actions/runs/${inProgressRun.id}/cancel`,
          headers,
          { method: "POST" }
        );
      } catch (err) {
        console.error(`[${repo}] Error cancelling hung run: ${err.message}`);
      }
    } else {
      state.status = inProgressRun.status;
      state.lastRun = inProgressRun.run_started_at || inProgressRun.created_at;
      state.lastConclusion = null;
      return state;
    }
  }

  // 3. STUCK QUEUE PURGE: If no run is in progress, but a run is stuck in queue > 3 minutes
  if (queuedRuns.length > 0) {
    const oldest = queuedRuns[0];
    const queueAge = Date.now() - new Date(oldest.created_at).getTime();
    if (queueAge > 3 * 60 * 1000) {
      console.log(`[${repo}] Run ${oldest.id} stuck in queue for ${fmtDuration(queueAge)}, cancelling to re-dispatch cleanly`);
      try {
        await ghFetch(
          `https://api.github.com/repos/${OWNER}/${repo}/actions/runs/${oldest.id}/cancel`,
          headers,
          { method: "POST" }
        );
      } catch (err) {}
    } else {
      // Fresh dispatch (< 3 min ago), let GitHub Actions assign a runner
      state.status = oldest.status;
      state.lastRun = oldest.created_at;
      state.lastConclusion = null;
      return state;
    }
  }

  // 4. LATEST COMPLETED: Evaluate time since last completed run
  const latestCompleted = runs.find((r) => r.status === "completed") || runs[0];
  state.status = latestCompleted.status;
  state.lastRun = latestCompleted.run_started_at || latestCompleted.created_at;
  state.lastConclusion = latestCompleted.conclusion;
  const endedAt = new Date(latestCompleted.updated_at || latestCompleted.created_at).getTime();
  const age = Number.isFinite(endedAt) ? Date.now() - endedAt : Infinity;

  // Grace period check
  if (age < graceMs) return state;

  // Throttle check — count non-cancelled completions within 24h window
  const recentCompletions = runs.filter((r) => {
    if (r.status !== "completed") return false;
    if (r.conclusion === "cancelled") return false;
    return new Date(r.created_at).getTime() > Date.now() - THROTTLE_WINDOW;
  });
  state.restarts = recentCompletions.length;
  if (recentCompletions.length >= throttleMax) {
    let isNewCommit = false;
    try {
      const commitResp = await ghFetch(
        `https://api.github.com/repos/${OWNER}/${repo}/commits/${branch}`,
        headers
      );
      if (commitResp && commitResp.ok) {
        const commitData = await commitResp.json();
        if (commitData?.sha && latestCompleted.head_sha && commitData.sha !== latestCompleted.head_sha) {
          isNewCommit = true;
          console.log(`[${repo}] new commit on ${branch} (${commitData.sha.slice(0, 7)} vs ${latestCompleted.head_sha.slice(0, 7)}), bypassing throttle`);
        }
      }
    } catch (e) {
      console.warn(`[${repo}] commit check error: ${e.message}`);
    }

    if (!isNewCommit) {
      state.reason = `Throttled (${recentCompletions.length} runs in 24h)`;
      state.throttled = true;
      return state;
    }
  }

  // Needs restart
  state.needsRestart = true;
  state.deadDuration = fmtDuration(age);
  state.reason = latestCompleted.conclusion
    ? `Last run ${latestCompleted.conclusion} at ${latestCompleted.run_started_at || latestCompleted.created_at}`
    : "No recent activity";
  return state;
}

async function executeRestart(config, state, headers, env) {
  const { repo, workflow, branch } = config;
  const now = Date.now();
  if (now - (lastDispatchAt[repo] || 0) < DISPATCH_COOLDOWN_MS) {
    console.log(`[${repo}] skipping dispatch (cooldown)`);
    return;
  }
  lastDispatchAt[repo] = now;
  console.log(`[${repo}] restarting — ${state.reason}`);

  const body = JSON.stringify({ ref: branch, inputs: { triggered_by: "workflow-watchman" } });

  const dispatchResp = await ghFetch(
    `https://api.github.com/repos/${OWNER}/${repo}/actions/workflows/${workflow}/dispatches`,
    headers,
    { method: "POST", headers: { "Content-Type": "application/json" }, body }
  );
  if (!dispatchResp.ok) throw new Error(`dispatch API: ${dispatchResp.status}`);

  console.log(`[${repo}] dispatched`);
  await sendDiscordAlert(env, repo, {
    reason: state.reason,
    deadDuration: state.deadDuration,
    lastConclusion: state.lastConclusion,
    restartsToday: state.restarts + 1,
  });

  // Health check — poll GitHub until the new run appears
  const healthOk = await healthCheck(config, headers);
  if (!healthOk) {
    await sendDiscordError(env, repo, "Health check failed — new run did not start within 3 min");
  } else {
    console.log(`[${repo}] health check passed`);
  }
}

async function healthCheck(config, headers) {
  const { repo, workflow } = config;
  for (let i = 0; i < HEALTH_CHECK_RETRIES; i++) {
    await new Promise((r) => setTimeout(r, HEALTH_CHECK_INTERVAL));
    const resp = await ghFetch(
      `https://api.github.com/repos/${OWNER}/${repo}/actions/workflows/${workflow}/runs?per_page=1`,
      headers
    );
    if (!resp.ok) continue;
    const { workflow_runs: runs } = await resp.json();
    if (!runs || runs.length === 0) continue;
    const latest = runs[0];
    const runAge = Date.now() - new Date(latest.created_at).getTime();
    if (runAge < HEALTH_CHECK_INTERVAL * (i + 1) + 10000) {
      // A run created since we dispatched proves the dispatch took effect.
      // Accept any status - a run that starts then fails fast is a workflow bug,
      // not a failed dispatch (and the next cycle will see it and re-evaluate).
      if (latest.status === "in_progress" || latest.status === "queued" || latest.status === "pending" || latest.conclusion) {
        console.log(`[${repo}] health check OK — run ${latest.id} ${latest.status}${latest.conclusion ? " (" + latest.conclusion + ")" : ""}`);
        return true;
      }
    }
  }
  return false;
}

async function fetchAllStatus(env) {
  const token = env.GITHUB_TOKEN;
  if (!token) return [];
  const headers = ghHeaders(token);
  const results = new Array(REPO_CONFIGS.length);
  await runWithConcurrency(REPO_CONFIGS, 4, async (config, i) => {
    try {
      results[i] = await evaluateRepo(config, headers);
    } catch {
      results[i] = { name: config.repo, status: "error" };
    }
  });
  return results;
}

// ===== Concurrency =====================================================
// Run configs with at most `limit` in flight. GitHub secondary rate limits
// can 429 a full 15-way burst, so restart work is capped at 4 at a time.
async function runWithConcurrency(configs, limit, fn) {
  let index = 0;
  const workers = Array.from(
    { length: Math.min(limit, configs.length) },
    async () => {
      while (index < configs.length) {
        const i = index++;
        await fn(configs[i], i);
      }
    }
  );
  await Promise.allSettled(workers);
}

// ===== Worker handlers =======================================================

export default {
  async scheduled(event, env, ctx) {
    const token = env.GITHUB_TOKEN;
    if (!token) {
      console.error("GITHUB_TOKEN not set");
      return;
    }
    const headers = ghHeaders(token);
    // Fast-poll gate: the cron fires every minute, but only repos flagged
    // fastPoll (supabase-actions) are checked on EVERY tick. The node repos
    // (20-min grace) only need checking every 5th minute, which keeps GitHub
    // rate-limit and free-plan CPU usage low while the 24/7 chain gets
    // ~1-minute detection of a dead session.
    const isNodeTick = Math.floor(Date.now() / 60000) % 5 === 0;
    await runWithConcurrency(REPO_CONFIGS, 4, async (config) => {
      if (!config.fastPoll && !isNodeTick) return;
      try {
        const state = await evaluateRepo(config, headers);
        if (state.needsRestart) {
          await executeRestart(config, state, headers, env);
        } else if (state.throttled) {
          const now = Date.now();
          if (now - (lastErrorAt[config.repo] || 0) >= ERROR_NOTIFY_INTERVAL_MS) {
            lastErrorAt[config.repo] = now;
            await sendDiscordError(
              env,
              config.repo,
              `🚨 Fleet repo is DEAD & THROTTLED: ${state.reason}. Last run conclusion was ${state.lastConclusion || "unknown"}. Automatic restarts suspended until resolved.`
            );
          }
        }
      } catch (err) {
        console.error(`[${config.repo}] error: ${err.message}`);
        const now = Date.now();
        if (now - (lastErrorAt[config.repo] || 0) >= ERROR_NOTIFY_INTERVAL_MS) {
          lastErrorAt[config.repo] = now;
          await sendDiscordError(env, config.repo, err.message);
        }
      }
    });
  },

  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/__health") return new Response("OK", { status: 200 });
    if (url.pathname === "/__metrics" || url.pathname === "/__diag" || url.pathname === "/" || url.pathname === "") {
      if (!isDashboardAuthed(request, env)) {
        return new Response("Unauthorized", { status: 401 });
      }
    }
    if (url.pathname === "/__metrics") {
      const data = await fetchAllStatusCached(env);
      return new Response(JSON.stringify(renderMetrics(data), null, 2), {
        headers: { "Content-Type": "application/json" },
      });
    }
    // ---- Diagnostics (no cache): why each repo does/doesn't need a restart ----
    if (url.pathname === "/__diag") {
      const token = env.GITHUB_TOKEN;
      if (!token) return new Response(JSON.stringify({ error: "GITHUB_TOKEN not set" }), { status: 500 });
      const headers = ghHeaders(token);
      const out = [];
      for (const cfg of REPO_CONFIGS) {
        try {
          const st = await evaluateRepo(cfg, headers);
          out.push({ repo: cfg.repo, needsRestart: !!st.needsRestart, reason: st.reason || null, status: st.status, lastConclusion: st.lastConclusion, restarts: st.restarts, throttled: !!st.throttled });
        } catch (e) {
          out.push({ repo: cfg.repo, error: e.message });
        }
      }
      return new Response(JSON.stringify({ now: new Date().toISOString(), configs: out }, null, 2), {
        headers: { "Content-Type": "application/json" },
      });
    }
    // ---- Force a single dispatch to see the raw GitHub response ----
    // NOTE: only enabled when DASHBOARD_TOKEN is set (write action, must not be
    // reachable anonymously).
    if (url.pathname === "/__run") {
      if (!env.DASHBOARD_TOKEN) return new Response("__run disabled (set DASHBOARD_TOKEN)", { status: 403 });
      const repo = url.searchParams.get("repo");
      const cfg = REPO_CONFIGS.find((c) => c.repo === repo);
      if (!cfg) return new Response(JSON.stringify({ error: "unknown repo" }), { status: 400 });
      const token = env.GITHUB_TOKEN;
      const headers = ghHeaders(token);
      const skipHealth = url.searchParams.get("health") === "0";
      const st = await evaluateRepo(cfg, headers);
      const body = JSON.stringify({ ref: cfg.branch, inputs: { triggered_by: "workflow-watchman" } });
      const resp = await ghFetch(
        `https://api.github.com/repos/${OWNER}/${cfg.repo}/actions/workflows/${cfg.workflow}/dispatches`,
        headers,
        { method: "POST", headers: { "Content-Type": "application/json" }, body }
      );
      const text = await resp.text();
      let health = null;
      if (resp.ok && !skipHealth) health = await healthCheck(cfg, headers);
      return new Response(
        JSON.stringify({ repo, evaluate: st, dispatchStatus: resp.status, dispatchOk: resp.ok, dispatchBody: text.slice(0, 500), healthCheck: health }, null, 2),
        { headers: { "Content-Type": "application/json" } }
      );
    }
    if (url.pathname === "/" || url.pathname === "") {
      const data = await fetchAllStatusCached(env);
      return new Response(renderDashboard(data), {
        headers: { "Content-Type": "text/html" },
      });
    }
    return new Response("Not found", { status: 404 });
  },
};
