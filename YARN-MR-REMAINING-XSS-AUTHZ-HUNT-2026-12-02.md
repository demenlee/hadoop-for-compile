# YARN/MapReduce remaining surfaces hunt (2026-12-02)

Repository: Apache Hadoop 3.1.3 (`hadoop-for-compile`).  
Scope: remaining MEDIUM+ in YARN + MapReduce surfaces listed in the hunt brief; excludes already-reported items.

## NEW HIGH — RM NodesPage stored XSS via NM registration fields

**Primary file:**  
`hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-resourcemanager/src/main/java/org/apache/hadoop/yarn/server/resourcemanager/webapp/NodesPage.java`

**Sink:** Classic RM UI `/cluster/nodes` builds `nodeTableData` as a JavaScript array of HTML strings inside `<script>`, then DataTables renders cells as HTML. Several NM-supplied fields are concatenated **without** `escapeJavaScript`/`escapeHtml`. Hamlet `SCRIPT.__(...)` uses `_p(false)` (no HTML escaping), so a literal `</script>` in any field closes the script element and executes attacker HTML/JS in the RM origin.

**Attacker-controlled sources (NM → RM):**

| Field | Source | Escaping on NodesPage | Notes |
|---|---|---|---|
| `nodeManagerVersion` | `RegisterNodeManagerRequest.getNMVersion()` | **none** | Free-form string; default `yarn.resourcemanager.nodemanager.minimum.version=NONE` skips version checks |
| `healthReport` | NM heartbeat `NodeHealthStatus.getHealthReport()` | `StringEscapeUtils.escapeJava` only | Does **not** escape `<`/`>`; `</script>` still breaks out |
| `nodeId` / `nodeHTTPAddress` | `hostName + ":" + httpPort` | **none** in JS/HTML link | Host string from `NodeId` is not charset-validated; `httpPort` is int |

**Defaults that make this reachable without Kerberos NM auth:**

- `hadoop.security.authentication=simple` (`core-default.xml`)
- `yarn.resourcemanager.nodes.include-path=""` → empty include list accepts any host (`NodesListManager.isValidNode`)
- `yarn.resourcemanager.nodemanager.minimum.version=NONE`

**Complete attack chain:**

1. Attacker reaches ResourceTracker RPC (default cluster: simple auth, no NM include-list).
2. Registers a NodeManager with e.g. `NMVersion = </script><script>alert(document.domain)</script>` (or heartbeats `isNodeHealthy=true` with the same string in `healthReport`).
3. Victim (often a yarn admin) opens RM UI `/cluster/nodes`.
4. Page emits `var nodeTableData=[... "<payload>" ...]` inside `<script>`; HTML parser terminates the script at the embedded `</script>`; attacker script runs as RM web origin (session/CSRF against RM web actions).

**Related secondary sink (same NM hostname source):**  
`RMAppBlock.java:154-173` embeds `nodeLink` / `logsLink` into `attemptsTableData` with display-text escaped but **raw `href='...'`**. Requires an app attempt whose AM container lands on the malicious NM. NodesPage is enough alone (no app scheduling required).

**Evidence:**

- `NodesPage.java:157-208` — unescaped `nodeId`, `httpAddress` href+text, `healthReport` (escapeJava only), `nodeManagerVersion` into `nodeTableData` + unescaped `SCRIPT.__`
- `Hamlet.java:456-458` — `SCRIPT.__` → `_p(false)`
- `RMNodeImpl.java:370-380` — `httpAddress = hostName + ":" + httpPort`
- `ResourceTrackerService.java:322-365,171-173` — accepts NMVersion; include-list gate only
- `YarnConfiguration.java:1025-1029`, `yarn-default.xml:819-820` — minimum version default `NONE`
- `YarnConfiguration.java:526-528` — include-path default empty
- `core-default.xml:69-70` — authentication default `simple`
- `NodesListManager.java:468-473` — empty includes ⇒ all hosts valid
- `RMAppBlock.java:154-173` — secondary unescaped node/logs href in attempts table

**Not a duplicate of:**

- yarn-ui stored XSS (opt-in `yarn.webapp.ui2.enable`, Ember helpers) — this is **default-on classic RM NodesPage**
- RMAppAttemptBlock `resourceName` XSS — different source (AM ResourceRequest) and page
- unmanaged AM tracking URL XSS — different source (AM register tracking URL) and apps tables

---

## Checked — no additional NEW MEDIUM+

### 1. Remaining stored XSS (RMAppBlock / AppBlock / NM / Timeline / Hs*)

| Surface | Result |
|---|---|
| `AppBlock` diagnostics / name / tags / node-label expressions | Hamlet `InfoBlock.__` escapes; **not** `_r` (unlike already-reported `HsJobBlock` diagnostics) |
| App detail Tracking URL | Hamlet `$href` HTML-escapes attributes. Unmanaged AM still yields clickable `javascript:` / external URLs — residual of already-reported unmanaged AM tracking URL + WebAppProxy redirect class; **not** automatic script-context XSS |
| `RMAppAttemptBlock` `nodeLabelExpression` column | Unescaped in `resourceRequestsTableData`, but label must exist in NLM / match `LABEL_PATTERN` / queue ACL when labels enabled; rejected when labels disabled — **not exploitable** |
| Fair/Capacity scheduler queue names | Hamlet-escaped; admin-configured |
| `HsJobsBlock` / `HsConf` (`ConfBlock`) / counters | Job name/user/queue escaped in jobs table; conf keys/values via Hamlet `td()` |
| `HsTaskPage` / AM `TaskPage` unescaped `nodeHttpAddr` | Same NM host:port source as NodesPage; secondary. History `trackerName` from AM-written JH — forgery class already reported |
| NM `ContainerLogsPage` | Log body via Hamlet `pre.__(...)` (escaped). Filenames via Hamlet `a()`. Remaining `log.type` traversal already reported |
| Timeline v1 entity/domain HTML XSS | No classic webapp HTML tables for entity otherInfo; REST/JSON. Simple HTTP already reported |

### 2. YARN REST IDOR / authz

| Surface | Result |
|---|---|
| RM `getAppAttempts` | Already reported VIEW_APP skip |
| RM `getAppActivities` | Already reported |
| NM `getNodeApp` / `getNodeContainer` | Already reported VIEW_APP skip |
| HS `getJobAttempts` | Already reported |
| AM `getJobAttempts` | Same skip; gated by `mapreduce.cluster.acls.enabled` (default false) — same class as reported JHS finding when MR ACLs on |
| Timeline reads/writes | Already covered (simple HTTP / ACL design) |

### 3–10. Shuffle / log-agg / container-executor / streaming / services / Fair XXE siblings

| Surface | Result |
|---|---|
| ShuffleHandler | `mapId` traversal / MAC already reported; no new path join beyond that |
| container-executor GPU/FPGA/cgroups | `validate_container_id` + `verify_path_safety`; app_id CVE already reported |
| Streaming / Pipes | Commands run as job submitter (no cross-user); prior negative |
| YARN service REST | HttpProbe SSRF already reported; home-scoped APIs |
| Log aggregation | No new path traversal beyond reported NM `log.type` |
| ResourceEstimator / Fair XXE / OIS / FileUtil / FSDownload | Already reported |

---

## Summary

**One NEW HIGH:** RM **NodesPage** stored XSS via unescaped NM `nodeManagerVersion` / `healthReport` / `nodeHTTPAddress`/`nodeId` in `nodeTableData` (default-on classic RM UI; simple-auth NM registration).
