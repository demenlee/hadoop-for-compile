# YARN remaining-focus hunt (Apache Hadoop 3.1.3) — 2026-12-02

**Scope:** Remaining / incomplete YARN surfaces from prior hunts:
AMS `allocate` (updateContainers / ResourceRequest / blacklist / SchedulingRequest / trackingUrl) besides keepContainers release bypass; `finishApplicationMaster` / `registerApplicationMaster`; CMP remaining besides `signalToContainer`; ClientRMService remaining; ResourceTracker besides `registerNodeManager`; NM web/REST besides VIEW_APP skip + log IDOR; Router; Federation besides ZK ACL; AMRMProxy besides tokens; privileged/GPU/FPGA/CSI/cgroups/Docker besides host-net; log aggregation besides `log.type`; AuxServices besides ShuffleHandler `mapId`.

**Excluded (not re-reported):** CVE-2021-33036; WebAppProxy SSRF; ResourceMappings OIS; Timeline simple HTTP; ATSv2 collector; NM log IDOR + log.type; Federation ZK ACL; Registry DNS; AMRMProxy tokens; ClientAM stop/flex; SCM uploader; Docker host-net; archive-logs; ShuffleHandler mapId; AMWebServices live conf; shuffle MAC; RM VIEW_APP when acl=false; /conf /logs /logLevel; ZKConfigurationStore OIS; FairScheduler XXE; LocalizationProtocol localPath; NM REST VIEW_APP skip; HttpProbe SSRF; app-activities VIEW_APP skip; CMP signalToContainer; yarn.admin.acl=*; ResourceTracker registerNodeManager; SharedCache SecretManager=null; FileUtil.unTar/zip slip; HistoryFileManager forgery; JHS downloadConf; getJobAttempts; AMS keepContainers release bypass.

---

## NEW FINDINGS

### 1. HIGH — Stored XSS via unmanaged AM tracking URL in YARN apps table JS (`appsTableData`)

- **Severity:** HIGH
- **Primary location:** `RMAppsBlock.java` (also `AppsBlock.java`, `FairSchedulerAppsBlock.java`, Router `AppsBlock.java`)
- **Description:** RM / FairScheduler / common history / Router apps pages build a JavaScript array `var appsTableData=[...]` inside a `<script>` tag. Neighbouring app-supplied columns (`user`, `name`, `type`, `queue`) are passed through `StringEscapeUtils.escapeJavaScript(escapeHtml(...))`, but the tracking URL is concatenated raw into `href='...'`. For unmanaged AMs, `RMAppAttemptImpl.getTrackingUrl()` returns `originalTrackingUrl` verbatim (only null/empty sanitized). Any cluster user can submit an unmanaged AM and register a tracking URL that breaks out of the JS string / HTML attribute and executes in the browser of anyone who loads the apps list (typically operators/admins).
- **Impact:** Stored cross-site scripting in the ResourceManager (and FairScheduler / Router / AHS AppsBlock) web UI. With SPNEGO-authenticated RM UI, this can hijack admin sessions; even without auth it executes in every viewer of `/cluster/apps`.
- **Attack path:**
  1. Attacker authenticates as any user allowed to submit applications.
  2. Submit an application with `ApplicationSubmissionContext.unmanagedAM=true` (no special ACL; allowed by default).
  3. Obtain the AMRMToken (`YarnClient.getAMRMToken`) and call `registerApplicationMaster` with `trackingUrl` set to a breakout payload, e.g. `x'></a>"];alert(document.domain);//` (or an HTML event-handler breakout inside the `href`).
  4. `DefaultAMSProcessor.registerApplicationMaster` → `RMAppAttemptRegistrationEvent` → `AMRegisteredTransition` stores the URL via `sanitizeTrackingUrl` (null/empty only) into `originalTrackingUrl`.
  5. Because the app is unmanaged, `getTrackingUrl()` returns `originalTrackingUrl` (not the RM proxy URL).
  6. Admin/user opens RM apps page; `RMAppsBlock.renderData` embeds the URL unescaped into `appsTableData`; the payload runs in the viewer’s origin (RM web UI).
- **Evidence:**
  - `RMAppsBlock.java:121-134` (user/name/type/queue escaped)
  - `RMAppsBlock.java:171-186` (tracking URL **not** escaped: `"href='" + trackingURL`)
  - `RMAppsBlock.java:195-196` (`var appsTableData=` emitted into `<script>` via Hamlet `__` without JS escaping of the whole blob)
  - `FairSchedulerAppsBlock.java:161-173` (same raw `trackingURL` concat)
  - `AppsBlock.java:207-229` (common/history AppsBlock same pattern)
  - Router `AppsBlock.java:85-122` (same; other fields use local `escape()`, tracking URL does not)
  - `RMAppAttemptImpl.java:635-640` (unmanaged → `originalTrackingUrl`)
  - `RMAppAttemptImpl.java:1678-1679`, `2244-2246` (`sanitizeTrackingUrl` only replaces null/empty)
  - `DefaultAMSProcessor.java:122-134` (register passes attacker `trackingUrl` through)
- **Why controls fail:** Hamlet HTML-escaping was assumed to cover XSS (prior hunt marked “Hamlet XSS escaped”), but this sink is a hand-built JS literal, not Hamlet attribute content. Managed AMs are proxied (safe); unmanaged AMs intentionally surface the AM-supplied URL and never apply the same escaping used for sibling columns. `sanitizeTrackingUrl` is not a security sanitizer.
- **Remediation:** Escape tracking URLs with the same `escapeJavaScript(escapeHtml(...))` (or equivalent) used for other app-supplied fields before embedding in `appsTableData`; additionally reject non-http(s) schemes and quotes in `sanitizeTrackingUrl`. Apply across RM, FairScheduler, common AppsBlock, and Router AppsBlock.

---

## Surfaces checked — not newly exploitable (MEDIUM+)

| Area | Result |
|------|--------|
| AMS `allocate` updateContainers | `validateAndSplitUpdateResourceRequests` lacks attempt ownership, but `SchedulerApplicationAttempt.getRMContainer` is attempt-scoped; foreign IDs never swap/apply (prior “no durable apply” confirmed). |
| AMS ResourceRequest / labels | `SchedulerUtils.validateResourceRequest` enforces queue accessible labels and max allocation. |
| AMS blacklist | Rejects `ANY`; additions only affect the caller’s scheduling. |
| AMS SchedulingRequest | Normalized against max allocation; no cross-tenant apply found. |
| AMS `finish` / `register` | Bound by AMRMToken → attempt id; tracking URL issue above is the only HIGH from this path. |
| CMP `updateContainer` / increase | Requires NMToken + ContainerToken; `authorizeStartAndResourceIncreaseRequest` checks app id match. |
| CMP `reInitialize` / `localize` / rollback / commit | `preReInitializeOrLocalizeCheck` enforces NMToken app ownership. |
| CMP promote/demote | Via RM update path + container tokens; foreign IDs no durable apply. |
| CMP `getLocalizationStatuses` | Not present in 3.1.3 NM CMP surface. |
| ClientRM `moveApplicationAcrossQueues` | MODIFY_APP + target queue SUBMIT/ADMIN ACL. |
| ClientRM `updateApplicationPriority` / `updateApplicationTimeouts` | MODIFY_APP via `verifyUserAccessForRMApp`. |
| ClientRM reservation CRUD | `checkReservationACLs` (owner or ReservationACL); default-off reservation system. |
| ClientRM `getApplicationAttempts` / `getContainerReport` / `getContainers` | VIEW_APP checked. |
| ClientRM RM `signalToContainer` | MODIFY_APP checked (unlike NM CMP path). |
| ResourceTracker `nodeHeartbeat` / `unRegister` | Same SecretManager=null / no principal↔NodeId binding class as already-reported `registerNodeManager`; not filed separately. |
| NM web remaining | Single-entity VIEW_APP skip already reported; log IDOR/`log.type` already reported; no new endpoints with MEDIUM+ authz gaps found. |
| Router | Proxies to RM with caller UGI; apps table XSS covered above; no additional federation interceptor authz bypass. |
| Federation remaining | ZK ACL already reported; policies/resolver no new client-authz bypass. |
| AMRMProxy remaining | Pipeline requires AMRMToken (`authorizeAndGetInterceptorChain`); token issues already reported. |
| Docker privileged / mounts / pid / caps / ports | Privileged gated by cluster flag + ACL (default deny); mounts validated in `docker-util.c` with `realpath` + trailing `/` prefix match; host-net already reported; ports pattern-validated. |
| GPU/FPGA | Device assignment from NM discovery/config, not raw user paths; no CSI module in 3.1.3 tree. |
| Log aggregation remaining | Beyond `log.type`, TFile/indexed controllers use remote app log dirs under configured root; no new path traversal validated. |
| AuxServices besides ShuffleHandler | Default empty / classload from NM config; APPLICATION_INIT metadata path not a new remote code sink without admin-installed services. |

---

## Verdict

**1 NEW HIGH** — Unmanaged AM tracking URL stored XSS in YARN apps table JavaScript (`RMAppsBlock` / `AppsBlock` / `FairSchedulerAppsBlock` / Router `AppsBlock`).
