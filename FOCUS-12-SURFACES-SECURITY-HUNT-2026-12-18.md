# Apache Hadoop 3.1.3 — Focus surfaces hunt (2026-12-18)

**Verdict: NO NEW MEDIUM / HIGH / CRITICAL findings** with a complete attacker→sink→impact chain that is distinct from already-reported issues.

Repo: `/agent/repos/hadoop-for-compile` (Hadoop 3.1.3). Method: source read of the twelve focus areas; call-graph confirmation; cross-check against prior hunt docs and excluded classes.

---

## Ruled out (by focus area)

### 1. FileUtil.unTar / unZip / unTarUsingJava — CVE-2022-25168 / CVE-2022-26612

**Primary:** `hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/FileUtil.java`

| CVE / class | Status in this tree | Production callers |
|---|---|---|
| CVE-2022-25168 (bash `-c` path injection) | `makeSecureShellPath` quotes/`'\''`-escapes paths used inside single quotes for `unTarUsingTar` (`FileUtil.java:556-562`, `869-884`). Production YARN localization uses **`unTar(InputStream,…)`** only (`FSDownload.java:339,365`) — shell command embeds NM-controlled `untarDir`, archive bytes on stdin (not attacker file path). Residual: `unTar(File)` non-gzip appends `makeSecureShellPath(inFile)` **without** surrounding quotes (`887-904`); **no production callers** outside tests. | YARN `FSDownload.unpack` ARCHIVE/PATTERN |
| CVE-2022-26612 (symlink / path escape in Java untar) | **Still present:** `unpackEntries` creates symlinks from `entry.getLinkName()` with no destination validation (`984-989`). Windows `getCanonicalPath` does not resolve symlinks → write-outside. Unix production path uses shell `tar -x` (symlink/absolute-name class already reported). | Windows → `unTarUsingJava`; Unix → shell tar |

`unZip` / `RunJar.unJar` have canonical-prefix checks (`622-635`, `RunJar.java:122-126`).

**Not re-reported:** same already-flagged FileUtil.unTar / zip-slip / FSDownload archive class.

### 2. ImageServlet `/imagetransfer` and GetJournalEditServlet `/getJournal`

**Confirmed still vulnerable on default simple auth** — already documented as CRITICAL/HIGH in `HDFS-3.1.3-SECURITY-FINDINGS.md`.

- `ImageServlet.validateRequest` requestor allow-list only when `UserGroupInformation.isSecurityEnabled()` (`ImageServlet.java:185-196`); GET+PUT both use it (`92-102`, `474-485`).
- `GetJournalEditServlet.checkRequestorOrSendError` same Kerberos-only gate (`140-151`, `202-205`).

**Not re-reported.**

### 3. Hadoop NFS gateway (UID spoofing / auth bypass)

- Default exports: `nfs.exports.allowed.hosts=* rw` (`core-default.xml:2447-2449`).
- AUTH_SYS accepted; UID/GID from client credentials → mapped user for DFSClient (`RpcProgramNfs3.java:2173+`).
- ShellBasedIdMapping bash injection already reported.

**Not re-reported:** AUTH_SYS spoof + `* rw` + ShellBasedIdMapping class.

### 4. HttpFS / KMS remaining authz/injection (non-TLS)

- HttpFS: server-side `FileSystemAccessService` conf; `validateNamenode`; `ConfigurationUtils.load` XXE-capable `DocumentBuilderFactory` (`ConfigurationUtils.java:100-106`) only parses **server local** site/default XML (`Server.java:455-485`) — not request body.
- KMS: `assertAccess` + `KeyAuthorizationKeyProvider`; shipped `*` ACLs already reported; no default proxyuser `*`.

**No new complete chain.**

### 5. YARN Docker / LinuxContainerExecutor

- Privileged containers: cluster flag + ACL; defaults deny (`DockerLinuxContainerRuntime.java:663-716`).
- Host-network default when Docker enabled: **already reported**.
- Mounts: allow-lists + `docker-util.c` `realpath` validation.
- `popen("%s network inspect %s")` (`docker-util.c:917-918`): network name must be in `docker.allowed.networks` (default `host,none,bridge`) — no attacker-chosen metacharacters.
- Localization ARCHIVE still routes through FileUtil (item 1) — already covered.

**No new MEDIUM+ distinct from host-net / FileUtil / CVE-2021-33036.**

### 6. WebAppProxyServlet open redirect / XSS

- AM-controlled `originalTrackingUrl` → `new URI` / redirect / `proxyLink` (`WebAppProxyServlet.java:415-457`, `505-534`, `191-254`).
- Finished apps: `sendRedirect` to attacker URL (open redirect).
- Running apps: server-side fetch (SSRF) + response header/body pass-through.
- `warnUserPage` Hamlet-escapes link/user text (`164-178`).

**Already reported** as WebAppProxy open proxy / SSRF (includes redirect). No distinct stored XSS beyond that class / appsTableData tracking-URL XSS.

### 7. Streaming PipeMapRed / StreamJob

- `ProcessBuilder(argvSplit)` from job conf (`PipeMapRed.java:173-206`); argv-array, no shell.
- Executes as job user (LCE) / NM user under DCE by design.
- **No cross-user** privileged execution path.

**Ruled out** (intentional submitter task RCE model).

### 8. SwiftRestClient SSL / HTTP passwords

- Auth URL + password/apiKey from conf (`SwiftRestClient.java:463-488`).
- `HttpClientBuilder.create()` default SSL hostname verification for HTTPS (`1394-1411`).
- `http://` auth URLs accepted if operator configures them (test fixtures use `http://localhost:8080/auth`) — cleartext password footgun, **operator conf**, same class as already-reported FTP cleartext / client-conf secrets — not a new remote unauth chain.

**Below bar / not distinct.**

### 9. AdlFileSystem TLS / hostname verification

- `getTransportScheme()` hardcoded to `SECURE_TRANSPORT_SCHEME` (`https`) (`AdlFileSystem.java:830-832`).
- `setInsecureTransport()` only if scheme were `http` (`179-181`) — unreachable in base class without subclass override.
- OAuth material from conf (`fs.adl.oauth2.*`); listed in `hadoop.security.sensitive-config-keys`.

**No vulnerability in stock AdlFileSystem.**

### 10. ZK client (RMStateStore / ZKFC) SSL

- `ZKCuratorManager.start` builds Curator with `connectString` only — **no TLS/SSL client options** (`ZKCuratorManager.java:149-155`).
- Plaintext ZK is a deployment limitation of this era’s client wiring; ZKFC world ACL / open ACL issues already reported.
- Lack of client TLS API ≠ new exploitable authz bypass by itself.

**Not filed as NEW product HIGH** (no attacker-triggered bypass beyond prior ZK ACL findings).

### 11. Remaining stored XSS (JHS / Timeline / NM / MR AM / UI2)

Re-checked against already-reported set:

- RM appsTableData / FairScheduler / Router tracking URL XSS
- RMAppAttemptBlock `resourceName` XSS
- NodesPage NM fields XSS
- HsTaskPage/TaskPage username logs href; HsJobBlock diagnostics `_r`
- yarn-ui `log-files-comma` / `node-link` / `timeline-view` / `em-table-html-cell`
- explorer.js / RM NodesPage (excluded by prompt)

HsJobsBlock / ConfBlock / NM Hamlet pages escape attacker strings; UI2 Ember `{{ }}` escapes resourceName. **No additional NEW HIGH XSS chain.**

### 12. DistCp / job.xml credential leak (`fs.s3a.secret.key`)

- DistCp puts cloud keys only via client `Configuration` + job `Credentials`/`TokenCache` — no DistCp-specific secret serializer.
- `JobSubmitter.writeConf` writes full unredacted XML (`JobSubmitter.java:283-293`) under staging dir `0700` with file mode `0644` (`JobSubmissionFiles.java:46-50`) — directory ACL blocks other users; HDFS superuser / JHS-AM web paths already covered.
- `mapreduce.job.redacted-properties` **defaults empty** (`mapred-default.xml:2066-2068`); `MRJobConfUtil.redact` does **not** consult `hadoop.security.sensitive-config-keys` (which *does* list `fs.s3a.secret.key`).
- JHS `/downloadconf` and live AM `/conf` unredacted exposure **already reported**.

**No DistCp-unique NEW chain** beyond the known job.xml secret class.

---

## Near-misses (intentionally not filed)

1. `unTar(File)` non-gzip unquoted path after `makeSecureShellPath` — test-only callers.
2. HttpFS `ConfigurationUtils` XXE factory — server-local files only.
3. GpuDeviceInformationParser — nvidia-smi admin script output; external DTD disabled.
4. Swift `http://` auth URL — operator misconfiguration, parallel to FTP cleartext.
5. ZK Curator without SSL — no new ACL bypass beyond prior ZKFC/world-ACL reports.

---

## Summary

All twelve requested surfaces were re-validated in source. Every complete exploitable chain either matches an **already-reported** class (ImageServlet, getJournal, NFS AUTH_SYS, FileUtil archives, WebAppProxy SSRF/redirect, Docker host-net, job.xml secrets, known XSS) or fails the bar (same-user streaming exec, ADL forces HTTPS, Swift/ZK are conf/deployment).

**NEW MEDIUM+ count: 0.**
