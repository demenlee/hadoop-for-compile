# YARN 3.1.3 Remaining Surfaces Hunt (2026-12-02-b)

Branch: `cursor/bc-f669f6e5-7a19-4b82-a303-ca62fe792cf2-d9b9`  
Tree: Apache Hadoop 3.1.3 at `/agent/repos/hadoop-for-compile`

## Verdict

**2 NEW MEDIUM+ findings** (1 HIGH, 1 MEDIUM), with complete attack chains.

---

## Finding 1 — JHS `HsJobBlock` diagnostics stored XSS (HIGH)

### Title
JobHistoryServer job page renders job diagnostics as raw HTML (`ResponseInfo._r` / Hamlet `_p(false)`), allowing a job submitter to store XSS via controlled exception text.

### Severity
**HIGH** (stored XSS against JHS viewers with `VIEW_JOB`, including admins)

### Primary file
`hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-hs/src/main/java/org/apache/hadoop/mapreduce/v2/hs/webapp/HsJobBlock.java`

### Evidence

```110:117:hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-hs/src/main/java/org/apache/hadoop/mapreduce/v2/hs/webapp/HsJobBlock.java
    List<String> diagnostics = j.getDiagnostics();
    if(diagnostics != null && !diagnostics.isEmpty()) {
      StringBuffer b = new StringBuffer();
      for(String diag: diagnostics) {
        b.append(addTaskLinks(diag));
      }
      infoBlock._r("Diagnostics:", b.toString());
    }
```

```220:223:hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-hs/src/main/java/org/apache/hadoop/mapreduce/v2/hs/webapp/HsJobBlock.java
  static String addTaskLinks(String text) {
    return TaskID.taskIdPattern.matcher(text).replaceAll(
        "<a href=\"/jobhistory/task/$0\">$0</a>");
  }
```

`addTaskLinks` only wraps task-id matches; it does **not** HTML-escape the remainder. `_r` marks the value raw:

```92:96:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-common/src/main/java/org/apache/hadoop/yarn/webapp/ResponseInfo.java
  //Value is raw HTML and shouldn't be escaped
  public ResponseInfo _r(String key, Object value) {
    items.add(Item.of(key, value, true));
    return this;
  }
```

```72:74:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-common/src/main/java/org/apache/hadoop/yarn/webapp/view/InfoBlock.java
        } else {
          tr.td()._r(value).__();
        }
```

Hamlet `_r` → `_p(false)` prints without `escapeHtml`:

```224:227:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-common/src/main/java/org/apache/hadoop/yarn/webapp/hamlet2/HamletImpl.java
    public Generic<T> _r(Object... lines) {
      _p(false, lines);
      return this;
    }
```

### Attack path

1. Attacker (normal cluster user) submits a MapReduce job whose `OutputCommitter.setupJob` (or `InputFormat` during job init) throws an exception whose message embeds HTML/JS, e.g. `<img src=x onerror=...>`.
2. `CommitterEventHandler.handleJobSetup` catches and fires `JobSetupFailedEvent` with `StringUtils.stringifyException(e)` (includes the attacker message):

```252:262:hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-app/src/main/java/org/apache/hadoop/mapreduce/v2/app/commit/CommitterEventHandler.java
    protected void handleJobSetup(CommitterJobSetupEvent event) {
      try {
        committer.setupJob(event.getJobContext());
        ...
      } catch (Exception e) {
        ...
        context.getEventHandler().handle(new JobSetupFailedEvent(
            event.getJobID(), StringUtils.stringifyException(e)));
      }
    }
```

3. `JobImpl.SetupFailedTransition` stores `"Job setup failed : " + message` into job diagnostics; abort → `unsuccessfulFinish` writes `JobUnsuccessfulCompletionEvent` with those diagnostics into history.
4. Alternate init path: `JobImpl.InitTransition` also does `addDiagnostic("Job init failed : " + StringUtils.stringifyException(e))` (lines 1517–1521).
5. JHS `CompletedJob.getDiagnostics()` returns `jobInfo.getErrorInfo()` from that history event.
6. Victim opens `/jobhistory/job/job_...` (admins / users with `VIEW_JOB`). `HsJobBlock` emits diagnostics via `_r` → stored XSS in the victim browser (session/CSRF against JHS and any same-site YARN UI cookies).

### Why existing controls fail

- Sibling fields (job name, user, queue) use escaped `ResponseInfo.__(key, value)`.
- Task attempt notes on `HsTaskPage` are double-escaped with `escapeJavaScript(escapeHtml(...))`.
- Job diagnostics intentionally use `_r` so `addTaskLinks` can inject `<a>` tags, but non-task-id content is never escaped first.
- Job ACLs only gate who may view; they do not sanitize content. Submitter-controlled committer/input format code is trusted into the diagnostics string.

### Remediation

1. HTML-escape diagnostics **before** `addTaskLinks`, or escape then insert only safe anchors.
2. Prefer escaped `infoBlock.__("Diagnostics:", ...)` plus a separate safe linkifier that does not require raw HTML.
3. Reject or strip HTML/script from diagnostics at history write time as defense in depth.

---

## Finding 2 — WebAppProxy open redirect on finished apps (MEDIUM)

### Title
WebAppProxy issues HTTP 302 to AM-controlled `originalTrackingUrl` for `FINISHED`/`FAILED`/`KILLED` apps; successful `finishApplicationMaster` preserves the AM’s final tracking URL, so the RM “History” proxy link redirects browsers off-site.

### Severity
**MEDIUM** (open redirect / phishing via trusted RM History / proxy URL; distinct from already-reported WebAppProxy SSRF which is the running-app `proxyLink` path)

### Primary file
`hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-web-proxy/src/main/java/org/apache/hadoop/yarn/server/webproxy/WebAppProxyServlet.java`

### Evidence

Proxy uses **original** tracking URL, then redirects on terminal states:

```415:449:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-web-proxy/src/main/java/org/apache/hadoop/yarn/server/webproxy/WebAppProxyServlet.java
      URI trackingUri = getTrackingUri(req, resp, id,
          applicationReport.getOriginalTrackingUrl(),
          fetchedAppReport.getAppReportSource());
      ...
      switch (applicationReport.getYarnApplicationState()) {
        case KILLED:
        case FINISHED:
        case FAILED:
          ProxyUtils.sendRedirect(req, resp, toFetch.toString());
          return;
```

`sanitizeTrackingUrl` only maps null/empty → `"N/A"` (no allowlist):

```2244:2246:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-resourcemanager/src/main/java/org/apache/hadoop/yarn/server/resourcemanager/rmapp/attempt/RMAppAttemptImpl.java
  private static String sanitizeTrackingUrl(String url) {
    return (url == null || url.trim().isEmpty()) ? "N/A" : url;
  }
```

On AM unregister, state-store path first points tracking at RM/AHS, then **resets** to the AM-supplied final URL:

```1367:1389:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-resourcemanager/src/main/java/org/apache/hadoop/yarn/server/resourcemanager/rmapp/attempt/RMAppAttemptImpl.java
    if (conf.getBoolean(YarnConfiguration.APPLICATION_HISTORY_ENABLED,
            YarnConfiguration.DEFAULT_APPLICATION_HISTORY_ENABLED)) {
      setTrackingUrlToAHSPage(stateToBeStored);
    } else {
      setTrackingUrlToRMAppPage(stateToBeStored);
    }
    String finalTrackingUrl = getOriginalTrackingUrl();
    ...
    case UNREGISTERED:
      ...
      // reset finalTrackingUrl to url sent by am
      finalTrackingUrl = sanitizeTrackingUrl(unregisterEvent.getFinalTrackingUrl());
```

```1914:1919:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-resourcemanager/src/main/java/org/apache/hadoop/yarn/server/resourcemanager/rmapp/attempt/RMAppAttemptImpl.java
  private void updateInfoOnAMUnregister(RMAppAttemptEvent event) {
    ...
    originalTrackingUrl = sanitizeTrackingUrl(unregisterEvent.getFinalTrackingUrl());
```

AM supplies that URL via `FinishApplicationMasterRequest.getTrackingUrl()`:

```401:404:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-resourcemanager/src/main/java/org/apache/hadoop/yarn/server/resourcemanager/DefaultAMSProcessor.java
    getRmContext().getDispatcher().getEventHandler().handle(
        new RMAppAttemptUnregistrationEvent(applicationAttemptId, request
            .getTrackingUrl(), request.getFinalApplicationStatus(), request
            .getDiagnostics()));
```

For managed AMs, RM UI “History” still uses `proxiedTrackingUrl` (proxy path); `proxiedTrackingUrl` is **not** rewritten on successful `FINISHED` unregister (`setTrackingUrlToRMAppPage` only syncs proxy URL for `KILLED`/`FAILED`). So History → proxy → 302 to attacker URL.

### Attack path

1. Attacker submits a YARN app with a custom ApplicationMaster (any submitter).
2. AM calls `finishApplicationMaster` with `trackingUrl=https://evil.example/phish`.
3. Attempt reaches `FINISHED`; `originalTrackingUrl` remains the attacker URL.
4. Victim clicks History / visits `/proxy/application_<id>/` on RM or WebAppProxy.
5. Proxy sees terminal state and `ProxyUtils.sendRedirect` → browser 302 to `https://evil.example/phish` (optional user-approval warn only when security is on and viewer ≠ owner).

### Why existing controls fail

- Running-app path uses `proxyLink` (SSRF class; already reported). Terminal-state path uses client redirect instead, with no host allowlist.
- `sanitizeTrackingUrl` does not validate scheme/host.
- Kerberos warn page still ends in the same redirect after `proxyapproved=true`.
- Distinct from unmanaged-AM apps-table XSS (script `href` injection); this is HTTP Location redirect for managed and unmanaged AMs after successful unregister.

### Remediation

1. Allowlist final tracking URLs (same-origin RM/AHS/JHS only) or always rewrite terminal tracking to RM/AHS pages and never 302 to AM-supplied absolute URLs.
2. For terminal states, prefer in-proxy relative redirect to RM/AHS app pages only.
3. Treat `FinishApplicationMaster` / allocate status tracking URLs as untrusted; do not put them in `Location`.

---

## Surfaces checked — no new MEDIUM+ (or already reported)

| # | Surface | Result |
|---|---------|--------|
| 1 | Other RM/NM/AHS/Router web XSS (app name, queue, labels, logs, notes, reservations) | Names/queue escaped in apps tables; logs HTML-escaped via Hamlet `__(...)`; allocation-tags NodesPage XSS needs non-default `placement-constraints.handler`; already-reported tracking URL + resourceName XSS excluded |
| 2 | Timeline v1 (`TimelineWebServices`, domain ACLs, entity body) | Writes go through `TimelineDataManager` + UGI; default writers ACL; simple-HTTP unauth writes already excluded; entity JSON not HTML-rendered as raw in these UIs |
| 3 | JHS remaining (`HsWebServices`, conf, counters, ACL) | REST `checkAccess` present except already-reported `getJobAttempts`; `downloadConf` / history forgery already reported; **new** diagnostics XSS above |
| 4 | MR AM webapp | Live conf already reported; TaskPage notes escaped; JobBlock diagnostics not shown raw |
| 5 | ShuffleHandler (index/SSL/reduceId/jobToken) | `verifyRequest` + jobToken MAC; mapId path issue already reported; reduceId parsed as int; IndexCache uses resolved usercache paths |
| 6 | CSI / GPU / FPGA / privileged container | CSI absent in 3.1.3 tree; GPU/FPGA admin-enabled; host-pid / privileged require NM allow flags + ACL (defaults deny); host-net already reported |
| 7 | SharedCacheManager | Admin ACL on SCM admin; SecretManager=null / uploader already reported; feature off by default |
| 8 | Registry | DNS already reported; ZK bind uses registry security when configured |
| 9 | YARN Services | ClientAM stop/flex already reported; ApiServer home-scoped |
| 10 | RMAdminProtocol / AdminService | All public mutators call `checkAccess`/`checkAcls` (including `getGroupsForUser`); `yarn.admin.acl=*` already reported |
| 11 | NodeLabels / NodeAttributes | RMWebServices label replace/add checks `nodeLabelManager.checkAccess`; attributes not exposed as unauthenticated mutation in 3.1.3 RM web |
| 12 | FairScheduler | XXE via `DocumentBuilderFactory` without XXE hardening already reported |
| 13 | CapacityScheduler | Queue ACL checks present on mutations; mutable store defaults local |
| 14 | WebAppProxy Host header | Redirect bases built from conf (`getResolvedRMWebAppURLWithScheme`), not `Host`; AmIpFilter redirect uses configured `PROXY_URI_BASES`. **Open redirect via final tracking URL is Finding 2.** |

---

## Not treated as new

Unmanaged AM tracking URL XSS; RMAppAttemptBlock resourceName XSS; WebAppProxy SSRF; Timeline simple HTTP; HistoryFileManager forgery; JHS downloadConf; getJobAttempts; yarn.admin.acl=\*; FairScheduler XXE; and the rest of the user-supplied already-reported list.
