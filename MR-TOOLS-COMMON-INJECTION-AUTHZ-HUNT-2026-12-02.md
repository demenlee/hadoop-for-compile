# Hadoop 3.1.3 — MapReduce / tools / Common injection+authz hunt (2026-12-02)

Repo: `demenlee/hadoop-for-compile` @ Apache Hadoop **3.1.3**.

**Scope:** MapReduce (streaming/pipes, JobEndNotifier, ShuffleHandler remaining, MRClientService/JHAdmin remaining), DistCp/HAR/archives, Gridmix/Rumen/SLS, cloud FS connectors (beyond prior TOOLS-CLOUD), hadoop-extras/kafka, Hadoop Common Shell/FileUtil/OIS/XXE/HttpServer2/Token/ProxyUsers/TraceAdmin/Refresh/IPC, LdapGroupsMapping / ShellBasedUnixGroupsMapping.

**Excluded (do not re-report):** FileUtil.unTar/zip slip; HistoryFileManager forgery; JHS downloadConf; getJobAttempts; AMWebServices live conf; ShuffleHandler mapId; shuffle MAC; FairScheduler XXE; HostsFileReader XXE; ZKConfigurationStore OIS; ResourceMappings OIS; ResourceEstimator unauth path; `/conf` `/logs` `/logLevel`; KMS known; HttpFS known; DistCp identity (TOOLS-FS-IDENTITY); S3A/cloud (TOOLS-CLOUD / less-scanned-focus).

---

## Verdict

**NO NEW FINDINGS** (no validated NEW MEDIUM/HIGH/CRITICAL with a complete authenticated-user or unauthenticated-network attacker → impact chain beyond already-reported classes).

---

## Surfaces checked

### MapReduce

| Surface | Result |
|--------|--------|
| **JobEndNotifier** (`mapreduce.job.end-notification.url` / proxy) | AM opens user URL via `HttpURLConnection`; body not returned (blind). Egress equals what task code can already do from the NM host (including link-local metadata). Not a distinct priv boundary. `file:` etc. fail the `HttpURLConnection` cast. |
| **ShuffleHandler remaining** | Beyond mapId traversal + URL-only HMAC: `reduce` bounds-checked in `IndexCache`; `user` from job-token registration map; `SecureIOUtils` owner check on spill; path cache keyed by job/user/attempt. No new sink. |
| **MRClientService** | VIEW/MODIFY ACL checks on reports/kill/fail. `killJob` uses `exceptionThrow=false` but still throws on ACL failure; ACL-off (`mapreduce.cluster.acls.enabled=false`) is the known default-open class. AM does not issue/renew/cancel DTs. |
| **JHAdmin / HistoryClientService** | Refresh* gated by `checkAcls` (default admin ACL `*` — known wildcard class). `getGroupsForUser` has no ACL — group enum only, below MEDIUM. History RPC uses `verifyAndGetJob` + VIEW_JOB. |
| **HsWebServices remaining** | `/jobattempts` ACL skip already flagged; other job endpoints call `checkAccess`. `getJobs` metadata list only. |
| **AMWebServices remaining** | Live `/conf` already reported; `getJobAttempts` already flagged; kill path checks VIEW then MODIFY via MRClientService. |
| **Streaming StreamJob / PipeMapRed** | `ProcessBuilder(argvSplit)` from job conf; `splitArgs` argv-array (no shell). Runs as job user (LCE) / NM user (DCE by design). Intentional submitter task exec — not cross-user. |
| **Pipes Application / Submitter** | `ProcessBuilder` on interpretor + distcache executable; JobToken shared-secret file local to task. Same-user exec model. |

### Tools

| Surface | Result |
|--------|--------|
| **DistCp remaining** | Filters via client-local `FileInputStream`; listings/tokens as DistCp UGI; sync `Path(target, diff)` cannot escape via `..` on HDFS `isValidName`. Identity/preserve already in TOOLS-FS-IDENTITY. |
| **hadoop-archives / HAR** | Creator emits controlled `part-*`; reader escape is HarFileSystem `partName` (already reported). |
| **Gridmix / Rumen / SLS** | Offline / operator tools. Rumen insecure `DocumentBuilder` needs operator-fed XML. SLS Jetty not a production daemon. Gridmix proxy users need operator list + proxyuser ACLs. |
| **hadoop-aws S3A** | URI login warn-only; endpoint/STS/proxy from conf; AssumedRole STS endpoint conf-only (needs keys already present). Covered by TOOLS-CLOUD / less-scanned-focus — **NO NEW**. |
| **hadoop-azure / ADL / aliyun / openstack** | Keys/endpoints/refresh URLs from conf; `ShellDecryptionKeyProvider` uses argv `Shell.execCommand` (admin script path). No new remote chain. |
| **hadoop-kafka** | `KafkaSink` bootstrap from metrics config only. |
| **hadoop-extras DistCh** | `setOwner`/`setPermission` as job UGI; path list from CLI/`-f`. |

### Hadoop Common

| Surface | Result |
|--------|--------|
| **ShellBasedUnixGroupsMapping** | `bash -c` with `Shell.bashQuote` (single-quote escape). Windows winutils argv includes literal quotes (not `cmd` metachar injection). No validated RCE via username. |
| **ShellBasedUnixGroupsNetgroupMapping** | `getent netgroup` argv-array (no shell). |
| **LdapGroupsMapping** | User filter uses JNDI `{0}` args; hierarchy filter concatenates LDAP-returned DNs (needs LDAP write). Not default mapping. |
| **FileUtil remaining** | `unZip` has canonical prefix checks. Production localization uses `unTar(InputStream,…)` (stdin tar); `unTar(File,…)` non-gzip path omits quotes around `inFile` but **only test callers** — not a remote chain. Slip/symlink class already reported. |
| **ObjectInputStream remaining** | ZKConfigurationStore / ResourceMappings already reported. Leveldb local; JavaSerialization not default; S3A PendingSet JSON + private `readObject` hooks. |
| **XXE remaining** | HostsFileReader / FairScheduler already reported. QueueConfigurationParser / rumen / ConfTest are admin-local or offline. Configuration load uses StAX `SUPPORT_DTD=false` when restricted. |
| **HttpServer2 remaining** | `/conf` `/logs` `/logLevel` already reported. `/stacks` `/jmx` read-only instrumentation (`instrumentation.requires.admin=false`) — below MEDIUM vs secret exfil. ReconfigurationServlet not registered in 3.1.3. |
| **Token cancel/renew** | Renew: password + renewer match. Cancel: owner (full) or renewer (short). No cross-user IDOR for normal Kerberos user. |
| **ProxyUsers** | No shipped `hadoop.proxyuser.*=*`. TOKEN auth cannot doAs. Kerberos/simple doAs requires configured ACL+hosts. |
| **TraceAdmin** | NN/DN only in 3.1.3; both `checkSuperuserPrivilege`. `addSpanReceiver` can load class by name but superuser-gated. |
| **Refresh*** | HSAdmin/RMAdmin ACL-gated. NN refresh* without method-level superuser only reloads disk config / empty RefreshRegistry — DoS/reload ≤ bar. |
| **IPC Writable / protobuf** | Modern protocols PB. Remaining Writable (e.g. TaskUmbilical) JobToken-bound; ObjectWritable class load ≠ unauthenticated public RCE. |

---

## Near-misses (not filed)

- JobEndNotifier blind SSRF / cloud-metadata probe — weaker than intentional task-network egress.
- HSAdmin / RMAdmin `getGroupsForUser` unauthenticated-to-admin-ACL — recon only.
- `FileUtil.unTar(File)` unquoted non-gzip `inFile` in bash string — test-only callers.
- Streaming/pipes absolute interpreter paths — submitter self-RCE.
- ACL-off AM kill/view — known `mapreduce.cluster.acls.enabled=false` class.

---

## Summary

Re-traced the listed MapReduce, tools, and Common injection/authz surfaces against source call chains. Nothing new cleared the MEDIUM+ bar with a complete remote/normal-user chain that is not already reported or explicitly excluded.
