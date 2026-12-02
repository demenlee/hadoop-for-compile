# Hadoop 3.1.3 — HttpFS / KMS / NFS / SNN / JN / ZKFC / DX / IDP remaining hunt

**Result: NO NEW MEDIUM+ findings** with complete attacker→sink→impact chains on the listed less-scanned surfaces, after excluding already-reported issues.

Repo: `hadoop-for-compile` @ 3.1.3. Date: 2026-12-02.

## Scope

1. HttpFS (`hadoop-hdfs-httpfs`) — authz, proxy user, path traversal, injection, unauthenticated ops, SSRF, XXE  
2. KMS (`hadoop-kms`) — key ACL bypass, generateEEK, REST without auth, key material leak  
3. NFS gateway (`hadoop-hdfs-nfs` / `hadoop-nfs`) — beyond AUTH_SYS+`*rw` + ShellBasedIdMapping bash  
4. SecondaryNameNode / BackupNode / ImageServlet remaining besides imagetransfer  
5. JournalNode HTTP remaining besides `/getJournal`  
6. ZKFC remaining besides world ACL and HAServiceProtocol RequestSource  
7. DataXceiver remaining besides tokens-off  
8. InterDatanodeProtocol remaining besides recovery  

## Already excluded (do not re-report)

- HttpFS simple auth + cookie / prior HttpFS scans  
- NFS AUTH_SYS + `nfs.exports.allowed.hosts=* rw` + ShellBasedIdMapping bash RCE  
- JN `/getJournal` + QJM `acceptRecovery` SSRF  
- ZKFC ZK world ACL, HAServiceProtocol client-chosen `RequestSource`  
- Block tokens off → DataXceiver  
- ImageServlet / Secondary / Backup imagetransfer  
- QJournalProtocol `discardSegments`/`format`, `newEpoch`/`prepareRecovery`, `getJournaledEdits`  
- DN WebHDFS client-controlled `namenoderpcaddress` (already HIGH)  
- KMS shipped `*` ACLs + simple auth; KMS HA ZKSignerSecretProvider open ACL  

## Checked — negatives / below bar

### 1. HttpFS
- Ops run under `HttpUserGroupInformation` → `FileSystemAccessService.execute` with server-side `serviceHadoopConf` (not client conf).  
- `validateNamenode` gates authority against whitelist; empty whitelist / `*` only when admin configures it (no shipped proxyuser `*`).  
- CREATE/APPEND `temporaryRedirect` uses `uriInfo.getRequestUriBuilder()` (Host-influenced Location). HttpFS client follows Location without host pin — same class as known client redirect / CVE-2020-9492; Host-header self-redirect needs MITM/proxy cache, not a clean remote default chain.  
- `ConfigurationUtils.load` DocumentBuilder has no XXE hardening but is only used for local server conf files at startup (`Server.java`), not request bodies.  
- CONCAT/RENAME/SETOWNER params feed HDFS path/metadata under caller's UGI; no FS jail escape.  
- INSTRUMENTATION gated by `httpfs.admin.group` (default `admin`).

### 2. KMS
- Every REST op calls `assertAccess` (global ACL) then `user.doAs` into provider.  
- `KeyAuthorizationKeyProvider` wraps by default (`KEY_AUTHORIZATION_ENABLE_DEFAULT=true`); GET/DECRYPT/GENERATE_EEK re-check key-level ACLs.  
- `getKeyVersion` checks READ after fetch; no material return without ACL.  
- Shipped `kms-acls.xml` `*` already reported. No additional bypass when ACLs are tightened.  
- `generateEncryptedKeys` / EEK paths require GENERATE_EEK / DECRYPT_EEK; Eager cache sits under KeyAuthorization wrapper.  
- No default `hadoop.kms.proxyuser.*`.

### 3. NFS (beyond known)
- Mount `mnt` requires exact export path match; no `..` escape of export table.  
- Ops use `/.reserved/.inodes/<id>` via DFSClient as mapped user — HDFS path ACL still applies for non-spoofed identity.  
- RPCSEC_GSS flavor accepted at gate but `getSecurityHandler` returns null for non-AUTH_SYS → NPE/fault, not auth bypass.  
- Dump dir from config only. No new command injection beyond ShellBasedIdMapping (already reported).

### 4. SecondaryNameNode / BackupNode / ImageServlet
- SNN HTTP only adds `/imagetransfer` beyond shared HttpServer2 stack.  
- ImageServlet Kerberos path uses `isValidRequestor` (NN/SNN principals + admin ACL); simple-auth unauth already reported.  
- BackupNode `JournalProtocol.journal`/`startLogSegment` verify namespace/cluster only (no epoch fence); under `hadoop.security.authorization=false` same Kerberos-any-principal edit-inject class as already-reported QJM — not filed as distinct. BN rarely deployed.

### 5. JournalNode HTTP
- Only `/getJournal` servlet beyond shared stack (`JournalNodeHttpServer`).  
- Kerberos short-name allow for peer JN is intentional design inside `/getJournal` (already excluded surface).  
- InterQJournal `getEditLogManifestFromJournal` is manifest metadata only (same class / below bar vs `getJournaledEdits`).

### 6. ZKFC
- `checkRpcAdminAccess` gates `cedeActive`/`gracefulFailover` (admin ACL or ZKFC login short name).  
- Simple-auth spoof of that name already covered by HAServiceProtocol RequestSource finding.  
- `getLocalNNThreadDump` URL built from local NN config only (no attacker SSRF).  
- Fencers: no new remote hostname→argv injection (prior hunts).

### 7. DataXceiver (tokens on)
- All block ops (`READ`/`WRITE`/`COPY`/`REPLACE`/`TRANSFER`/`CHECKSUM`/`REQUEST_SHORT_CIRCUIT_FDS`) call `checkAccess` when `isBlockTokenEnabled`.  
- `requestShortCircuitShm` has no token but requires UNIX domain socket (local only) — below remote MEDIUM.  
- `replaceBlock` `proxySource` SSRF needs REPLACE-mode block token (balancer/NN-issued), not normal user.

### 8. InterDatanodeProtocol
- Only `initReplicaRecovery` / `updateReplicaUnderRecovery` — recovery already reported. No other methods.

## Near-misses (not reported)

| Item | Why skipped |
|------|-------------|
| HttpFS Host→Location open redirect | Needs MITM/cache; client redirect class already known |
| BN JournalProtocol authz=false inject | Same class as reported QJM edit-inject |
| JN `/getJournal` short-name Kerberos peer allow | Inside excluded `/getJournal` surface |
| DN `checkSuperuserPrivilege` skip when `dfs.permissions.enabled=false` | Non-default admin config |
| KMS/HttpFS simple+`user.name` | Excluded default-simple-auth spoof |
| InterQJournal manifest disclosure | Metadata-only; internal ≤ MEDIUM without edits body |
