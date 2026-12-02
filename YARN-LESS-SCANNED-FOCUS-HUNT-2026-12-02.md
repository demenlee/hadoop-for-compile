# YARN less-scanned focus hunt (Apache Hadoop 3.1.3) — 2026-12-02

**Verdict: NO NEW FINDINGS** (validated MEDIUM+)

**Scope:** Checklist items 1–18 from the hunt prompt (Timeline v1 remaining, ATSv2 Reader/Collector remaining, Services ApiServer REST, RMWebServices mutations, NM/Router remaining, JavaSandbox/PrivilegedOperation/TrafficController/Numa/device, DistributedShell/UnmanagedAMLauncher, SCM remaining, Federation SQL/Router admin, LeveldbConfigurationStore OIS, log aggregation remaining, GPU/FPGA, RMAppSecurity/tokens, CapacityScheduler queue ACL/placement/reservations, AuxServices remaining, ContainerLaunch cross-user, TimelineClient/NMTimelinePublisher).

**Excluded (do not re-report):** CVE-2021-33036; WebAppProxy SSRF; ResourceMappings OIS; Timeline simple HTTP; ATSv2 NMCollectorService hijack; NM log IDOR + log.type; Federation ZK ACL; Registry DNS; AMRMProxy tokens; ClientAM / Native Services ClientAMProtocol stop/flex; SCM SecretManager=null / uploader; Docker host-net; archive-logs; ShuffleHandler mapId; AMWebServices live conf; shuffle MAC; RM VIEW_APP when acl=false; /conf /logs /logLevel; ZKConfigurationStore OIS; FairScheduler XXE; LocalizationProtocol localPath; NM REST VIEW_APP skip; HttpProbe SSRF; app-activities VIEW_APP skip; CMP signalToContainer; yarn.admin.acl=*; ResourceTracker registerNodeManager; FileUtil unTar/zip slip; HistoryFileManager forgery; JHS downloadConf; getJobAttempts ACL skip; AMS keepContainers release bypass; unmanaged AM tracking URL XSS; Native Services ClientAMProtocol stop/flex.

---

## Surfaces checked — why triage failed

| # | Surface | Result |
|---|---------|--------|
| 1 | **Timeline v1 PUT/POST entities, domain ACLs, DelegationToken** | `postEntities` / `putDomain` require non-null remoteUser (`TimelineWebServices.java:234-271`). Domain ownership enforced when `yarn.acl.enable=true` via `TimelineACLsManager`. DEFAULT domain intentionally `readers=*`/`writers=*`. Anonymous/simple identity spoof already covered by excluded “Timeline simple HTTP”. DT handler is Kerberos-gated for secure clusters; Pseudo+DT under simple is same class. |
| 2 | **ATSv2 TimelineReader** | Entity ACLs incomplete (`TODO … once ACL story is played`). Per-user filter only when `yarn.webapp.filter-entity-list-by-user=true` **and** `yarn.timeline-service.read.authentication.enabled=false`. Defaults leave open reads, but ATSv2 is off by default (`yarn.timeline-service.enabled=false`); same enablement precondition as already-reported collector hijack; prior hunts correctly treated as non-default informational, not a distinct default-chain MEDIUM+. |
| 2b | **ATSv2 TimelineCollector `putEntities`** | No per-app ownership beyond collector existence (`TimelineCollectorWebService.java:145-181`). Collector binds `:0`; address+token only returned to owning AM via allocate (`CollectorInfo`). Cross-tenant write needs address discovery or the already-reported NMCollectorService hijack. Integrity-only; ATSv2 off by default. Not filed separately. |
| 3 | **YARN Services ApiServer REST (create/delete/upgrade/comp)** | Mutations doAs as `getProxyUser` → `ServiceClient` → home-scoped HDFS + ClientAM. Cross-user stop/flex/upgrade/decommission/restart already reported on `ClientAMService` (no owner check). ApiServer HDFS paths are caller-home scoped; Kerberos `createProxyUser` without `ProxyUsers.authorize` collapses to Timeline/simple-HTTP class when HTTP auth is simple. Embed `yarn.webapp.api-service.enable` defaults false. |
| 4 | **RMWebServices mutations** | Kill/priority/move/timeouts go through `ClientRMService` MODIFY_APP. Labels/admin via `NodeLabelManager.checkAccess` (admin.acl=* already excluded). Delegation tokens require Kerberos (`createKerberosUserGroupInformation`). Scheduler-conf requires MutableConfScheduler + ACL mutation policy; store.class defaults to `file` (not API-mutable). `getAppPriority`/`getAppState` skip VIEW_APP but impact is low (not MEDIUM+). |
| 5 | **NMWebServices remaining** | GET-only beyond known logs IDOR; `/apps/{id}` and `/containers/{id}` VIEW_APP skip already reported; `/resources/{name}` returns plugin info only. |
| 6 | **Router web remaining** | AppsBlock tracking-URL XSS already reported. FederationBlock uses Hamlet; interceptor clones caller UGI and proxies to RM — no distinct authz bypass. |
| 7 | **JavaSandbox / PrivilegedOperation / TrafficController / Numa / device** | Sandbox off by default; policy paths NM-local. PrivilegedOperation args from NM resource handlers, not raw user argv. Numa uses admin `numactl` path + allocator node IDs. GPU/FPGA device lists from NM discovery/config; FPGA `aocl` via argv arrays (no shell). TrafficController classId from NM map. |
| 8 | **DistributedShell / UnmanagedAMLauncher** | Shell command/env = submitter self-RCE by design. UnmanagedAMLauncher only returns AMRMToken to submitter; tracking-URL XSS already reported. |
| 9 | **SharedCacheManager remaining** | Feature off by default; Client/Uploader/Admin `SecretManager=null` already reported (YARN-2774). |
| 10 | **Federation SQL / Router admin** | `SQLFederationStateStore` uses `CallableStatement` stored procs (parameterized). Router RMAdmin proxies with caller UGI; membership/ZK ACL already reported. |
| 11 | **LeveldbConfigurationStore OIS** | Same OIS pattern as ZK store, but local path under `hadoop.tmp.dir` with `0700` (`LeveldbConfigurationStore.java:163-177,229-231`). Store.class defaults to `file`; not remotely attacker-writable. |
| 12 | **Log aggregation remaining** | Beyond log.type: remote dirs under configured root with user/appId; TFile/HAR paths not newly traversable. |
| 13 | **GPU/FPGA remaining** | Admin/NM discovery; user `REQUESTED_FPGA_IP_ID` only selects among localized `.aocx` via contains-match; configure via argv array. |
| 14 | **RMAppSecurityManager / AMRMToken / ClientToAMToken** | RMAppSecurity/JWT/TLS AM-RM **not in 3.1.3 tree**. AMRMToken attempt-scoped via `authorizeRequest`. ClientToAMToken bound to caller under security; unmanaged AMRMToken owner-gated. |
| 15 | **CapacityScheduler queue ACL / placement / reservations** | Submit/move/priority check queue ACLs + MODIFY_APP. Placement rules admin-configured. Reservation ACLs in ClientRMService; reservation system + reservation ACLs default off. Mutable queue-admin policy scopes keys under queue path prefix. |
| 16 | **NM AuxServices remaining** | Default empty; services classloaded from NM config only. APPLICATION_INIT metadata not a remote code sink without admin-installed service. |
| 17 | **ContainerLaunch env/command** | `bash -c` of CLC commands runs as container user (= submitter under LCE). Cross-user would require foreign CLC injection; not found beyond already-reported localization path trust. |
| 18 | **TimelineClient / NMTimelinePublisher** | Publisher is NM-local system UGI writing for apps on that NM; no remote attacker input surface beyond collector endpoints already triaged. |

---

## Method notes

- Traced attacker-controlled inputs through REST/RPC to sinks with `yarn.acl.enable`, `ApplicationACLsManager`, queue ACLs, Kerberos, and token SecretManagers in mind.
- Re-validated candidates previously marked “related / informational” (ATSv2 collector PUT ownership, TimelineReader open reads, ApiServer proxyuser, LevelDB OIS) — none produce a **new**, complete, distinct MEDIUM+ chain under realistic defaults or clearly distinct enablement from already-reported issues.
- Cap: internal-only / integrity-only ATSv2 issues kept ≤ informational given feature-off default and overlap with excluded collector hijack.
