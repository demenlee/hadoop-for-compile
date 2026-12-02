# Apache Hadoop 3.1.3 — HDFS less-scanned surfaces hunt (2026-12-02)

Source audit of `/agent/repos/hadoop-for-compile`. Scope: RBF Router remaining admin/ClientProtocol, JournalNode QJournalProtocol beyond getJournal/acceptRecovery, ZKFC remaining, WebHDFS remaining ops, ClientDatanodeProtocol/InterDatanodeProtocol remaining, EZ remaining, provided/alias maps remaining, libhdfs/fuse-dfs (CVE-2021-37404).

Skipped as already reported: WebHDFS user.name, ImageServlet, /fsck blockIdCK, reportBadBlocks, commitBlockSynchronization, DN WebHDFS namenoderpcaddress, JN /getJournal + QJM acceptRecovery SSRF, ZKFC world ACL, HAServiceProtocol RequestSource, InMemory AliasMap, RBF add/updateMountTableEntry self-owner, Router safemode, Router HTTP Pseudo, Secondary/Backup imagetransfer, fencing argv, SCR off, EZ re-encrypt superuser, DiskBalancer, EC local conf, Observer stale reads, ConfServlet/logs/logLevel, HttpFS, NFS AUTH_SYS+*rw + ShellBasedIdMapping bash, block tokens off DataXceiver, registerDatanode, FileUtil.unTar/zip slip, HostsFileReader XXE.

Only **NEW** MEDIUM+ issues with a complete attacker-input → impact chain.

---

## 1. HIGH — QJournalProtocol `discardSegments` / `format` / `doRollback` ignore NN-only Kerberos clientPrincipal when service authorization is off (default)

**Severity:** HIGH  
**Location:** `hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/qjournal/server/JournalNodeRpcServer.java` (also `Journal.java`, `JournalNode.java`)  
**Works on shipped defaults for Kerberos HA/QJM:** Yes when operators enable Kerberos (`hadoop.security.authentication=kerberos`) but leave `hadoop.security.authorization=false` (core-default). JN RPC binds `0.0.0.0:8485`.

### Description
`QJournalProtocol` is annotated `@KerberosInfo(clientPrincipal = DFS_NAMENODE_KERBEROS_PRINCIPAL_KEY)`, which is intended to restrict JournalNode RPC to the NameNode principal. That restriction is enforced only inside `ServiceAuthorizationManager.authorize` — and IPC skips that path entirely when `hadoop.security.authorization` is false (the shipped default).

`JournalNodeRpcServer` installs the policy ACL only when authorization is true. The implementation methods themselves never call `getRemoteUser` / compare to the NN principal.

Worse, several **destructive** RPCs take **no** `RequestInfo` and therefore perform **no** epoch fencing check (unlike `journal` / `prepareRecovery` / `acceptRecovery`):

- `discardSegments(journalId, nameServiceId, startTxId)` → trashes all edit segments with `firstTxId >= startTxId` and rewinds `committedTxnId`
- `format(journalId, nameServiceId, nsInfo)` → `sd.clearDirectory()` wipes the journal storage
- `doRollback` / `doFinalize` / `doPreUpgrade` / `doUpgrade` — upgrade/rollback mutations with no epoch gate

Distinct from already-reported **JN `/getJournal`** (HTTP edit download when security is off) and **QJM `acceptRecovery` SSRF** (`fromUrl` fetch after epoch fencing): this is a Kerberos-authenticated **normal user** deleting or reformatting HA edit logs without holding an epoch, because the NN-only `clientPrincipal` gate is dead under default authorization=false.

### Impact
On Kerberos QJM/HA clusters that leave service authorization at the default `false`, any principal that can reach JournalNode RPC `:8485` can destroy shared edit history (quorum data loss / NameNode inability to roll forward) or fence writers via related epoch-less/upgrade paths → HA metadata takeover / cluster outage. Does not require simple-auth identity spoof.

### Attack path
1. Cluster uses QJM HA with Kerberos authentication; `hadoop.security.authorization` left false.
2. Attacker authenticates as normal principal `alice@REALM` (valid TGT).
3. Open QJournalProtocol IPC to JN `0.0.0.0:8485` (SASL succeeds; no ACL check).
4. Discover or guess `journalId` (nameservice id from `/conf`, JMX, or convention).
5. Call `discardSegments(jid, nsId, 1)` — all segments trashed — and/or `format(jid, nsInfo)` — storage cleared.
6. Active/standby NameNodes lose recoverable edits / fail subsequent journal ops.

### Evidence
- `QJournalProtocol.java:46-48` — `@KerberosInfo(..., clientPrincipal = DFS_NAMENODE_KERBEROS_PRINCIPAL_KEY)`
- `Server.java:3059-3061` — `authorize` flag from `hadoop.security.authorization` (default false)
- `Server.java:3440-3454` — `authorize()` no-ops when flag false; `clientPrincipal` never consulted
- `ServiceAuthorizationManager.java:101-119` — `clientPrincipal` equality only inside authorize path
- `JournalNodeRpcServer.java:116-120` — `refreshServiceAcl` only if authorization true
- `JournalNodeRpcServer.java:177-183` — `format` → no identity/epoch check
- `JournalNodeRpcServer.java:291-295` / `JournalNode.java:450-453` / `Journal.java:1183-1186` — `discardSegments` no `checkRequest`/epoch
- `FileJournalManager.java:272-291` — moves matching edit logs to `.trash`
- `JNStorage.java:212-230` — `format` → `sd.clearDirectory()`
- `core-default.xml:54-56` — `hadoop.security.authorization=false`
- `hadoop-policy.xml:120-123` — `security.qjournal.service.protocol.acl=*` (even when authz later enabled, ACL is open unless tightened)
- `hdfs-default.xml:2233-2234` — JN RPC `0.0.0.0:8485`

### Why existing controls fail
Kerberos authenticates the caller but does not authorize JournalNode methods unless service-level authorization is enabled. The protocol’s `clientPrincipal` annotation is not enforced at SASL bind time. Epoch checks protect writer RPCs that carry `RequestInfo`, not `discardSegments`/`format`/`doRollback`.

### Remediation
Set `hadoop.security.authorization=true` on JournalNodes and replace `security.qjournal.service.protocol.acl` / `security.interqjournal.service.protocol.acl` with the NameNode principals only (do not leave `*`). Prefer enforcing NN-principal checks in `JournalNodeRpcServer` even when authorization is off. Bind JN RPC to private interfaces / NN-only firewall rules. Treat exposed Kerberos+authz-off JN RPC as journal-integrity compromised; restore edits from backups before restarting HA.

---

## Checked — no NEW MEDIUM+ complete chain

| Surface | Result |
|---------|--------|
| **RBF RouterAdmin** enable/disable nameservice | `checkSuperuserPrivilege` (`RouterAdminServer.java:344-386`). |
| **RBF getMountTableEntries** empty `srcPath` skips READ filter | Authz bypass for listing; default mount mode `0755` already allows other READ; restricted-mode info leak below MEDIUM bar used here. ADD/UPDATE self-owner already reported. |
| **RBF getDisabledNameservices / getSafeMode** | No ACL; status-only — below MEDIUM. |
| **RBF ClientProtocol** metaSave/restoreFailedStorage/refreshNodes/setQuota/getDatanodeReport/getEdits/rollingUpgrade/getBlockKeys/EZ/cache/snapshot | Forwarded with client UGI; NN enforces superuser/path ACL. |
| **RBF ZK state store `hadoop.zk.acl=world:anyone:rwcda`** | Same class as already-skipped “Router admin + ZK store”. |
| **JN** newEpoch/journal/prepareRecovery/heartbeat/startLogSegment/finalize/purge/getEditLogManifest/getJournaledEdits | Epoch-gated writer ops or read-manifest; same QJM trust model once RPC is open — covered by finding #1’s authorization gap rather than separate chains. `getJournaledEdits` needs `dfs.ha.tail-edits.in-progress=true` (default false). |
| **ZKFC** cedeActive/gracefulFailover | `checkRpcAdminAccess`; Kerberos OK (ZKFC login or `dfs.cluster.administrators`). Simple-auth claim covered by HAServiceProtocol finding. World ZK ACL already reported. |
| **WebHDFS** GETFILECHECKSUM/GET_BLOCK_LOCATIONS/CREATE redirect/SETOWNER/SETACL/XATTR/snapshot/EZ/concat/truncate | Run as authenticated UGI with NN path/owner checks; Pseudo `user.name` already reported. X-Forwarded-For only if peer is trusted proxy. FEFINFO EDEK only after path READ. |
| **ClientDatanodeProtocol** getReplicaVisibleLength | Block-token READ when tokens on; tokens-off subsumed by known DataXceiver class. |
| **CDP** refreshNamenodes/deleteBlockPool/shutdown/evictWriters/triggerBlockReport/getVolumeReport/reconfig/DiskBalancer | `checkSuperuserPrivilege`. getDatanodeInfo no ACL — version/uptime only. |
| **InterDatanodeProtocol** | Recovery already reported. |
| **EZ** create/list/reencrypt | Superuser. getEZForPath path READ — key **name** only, not key material. |
| **Provided / Text / LevelDB file alias maps** | Config-local paths; InMemory RPC already reported. |
| **libhdfs CVE-2021-37404** | Still present (`hdfsStreamBuilderAlloc` `int path_len` + no overflow check; fix is size_t + SIZE_MAX guard). Known public CVE; client-library / no default remote Hadoop daemon chain meeting this hunt’s bar. |
| **fuse-dfs** | Local FUSE uid→UGI trust model; no new remote chain. |
