# Apache Hadoop 3.1.3 — HDFS less-scanned surfaces hunt (QJM writer / DataXceiver / remaining)

Source audit of `/agent/repos/hadoop-for-compile`. Scope: InterQJournalProtocol; QJM `getJournaledEdits` / `prepareRecovery` / `newEpoch` (distinct from already-reported `discardSegments`/`format`/`doRollback` and `acceptRecovery` SSRF); DataXceiver remaining ops with block tokens ON; ClientDatanodeProtocol remaining; WebHDFS remaining ops; NN/DN HTTP remaining servlets; Observer/EditLogTailer; Provided/alias maps remaining; Balancer/Mover; EZ remaining; Snapshot/XAttr/ACL/Quota/Cache; Secondary/Backup remaining; libhdfs/fuse-dfs.

Skipped as already reported: WebHDFS `user.name`; ImageServlet; `/fsck` blockIdCK; `reportBadBlocks` / `commitBlockSynchronization` / `registerDatanode`; DatanodeProtocol `errorReport(FATAL)` / `blockReceivedAndDeleted`; DN WebHDFS `namenoderpcaddress`; JN `/getJournal` + QJM `acceptRecovery` SSRF; QJournalProtocol `discardSegments`/`format`/`doRollback` when `hadoop.security.authorization=false`; ZKFC world ACL; HAServiceProtocol `RequestSource`; InMemory AliasMap; RBF add/updateMountTableEntry self-owner; Router safemode; Router HTTP Pseudo; Secondary/Backup imagetransfer; fencing argv; SCR off; EZ re-encrypt superuser; DiskBalancer; EC local conf; Observer stale reads; ConfServlet/logs/logLevel; HttpFS; NFS AUTH_SYS+`*rw` + ShellBasedIdMapping bash; block tokens off DataXceiver; FileUtil.unTar/zip slip; HostsFileReader XXE; InterDatanodeProtocol recovery.

Only **NEW** MEDIUM+ issues with a complete attacker-input → impact chain.

---

## 1. CRITICAL — QJournalProtocol `newEpoch` / `prepareRecovery` fence the active writer and enable quorum edit injection when service authorization is off (default)

**Severity:** CRITICAL  
**Primary file:** `hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/qjournal/server/Journal.java`  
**Also:** `JournalNodeRpcServer.java`, `QJournalProtocol.java`, `NameNodeRpcServer.java` (`versionRequest`), `Server.java`, `ServiceAuthorizationManager.java`  
**Works on shipped defaults for Kerberos HA/QJM:** Yes when operators enable Kerberos (`hadoop.security.authentication=kerberos`) but leave `hadoop.security.authorization=false` (core-default). JN RPC binds `0.0.0.0:8485`. No non-default feature flag required (unlike `getJournaledEdits`).

### Description
`QJournalProtocol` is annotated `@KerberosInfo(clientPrincipal = DFS_NAMENODE_KERBEROS_PRINCIPAL_KEY)`, which is intended to restrict JournalNode RPC to the NameNode principal. That restriction is enforced only inside `ServiceAuthorizationManager.authorize`, and IPC skips that path entirely when `hadoop.security.authorization` is false (shipped default). `JournalNodeRpcServer` installs the policy ACL only when authorization is true.

Already-reported `discardSegments` / `format` / `doRollback` wipe journal storage **without** holding an epoch. This finding is a **distinct** chain that abuses the **writer/recovery RPCs** to:

1. **Fence** the legitimate active NameNode (raise `lastPromisedEpoch`, `abortCurSegment`), and  
2. Optionally **assume the writer role** (`startLogSegment` sets `lastWriterEpoch`) and **inject arbitrary edit records** into the quorum (`journal` + `finalizeLogSegment` + attacker-chosen `committedTxId` in `RequestInfo`).

Key RPCs:

- `newEpoch(journalId, nsInfo, epoch)` — no `RequestInfo`; only checks `NamespaceInfo` consistency, then `updateLastPromisedEpoch(epoch)` + `abortCurSegment()`.
- `prepareRecovery(RequestInfo, segmentTxId)` — `checkRequest` accepts any `epoch >= lastPromisedEpoch` (and **raises** the promise on higher epoch), then `abortCurSegment()`. No NN principal check.
- After fencing: `startLogSegment` / `journal` / `finalizeLogSegment` / `purgeLogsOlderThan` with the attacker epoch become legal writer ops; `RequestInfo.hasCommittedTxId()` lets the caller advance `committedTxnId` so standbys/`EditLogTailer` treat the forged segment as committed.

`NamespaceInfo` (needed for `newEpoch`) is returned by `NameNodeRpcServer.versionRequest()` with **no** `checkSuperuserPrivilege`, and `NamenodeProtocolPB` is mounted on the **client** RPC server. `prepareRecovery` fencing does not even need `NamespaceInfo`—only a reachable `journalId` (from shared-edits URI / nameservice id / `/conf`).

Distinct from already-reported **`discardSegments`/`format`/`doRollback`** (epoch-less wipe) and **`acceptRecovery` SSRF** (`fromUrl` fetch after epoch fencing).

### Impact
On Kerberos QJM/HA clusters that leave service authorization at the default `false`, any principal that can reach JournalNode RPC `:8485` can:

- Continuously fence the active NameNode’s journal writer → cluster write outage / forced failovers.
- On a write quorum of JournalNodes, inject forged edit log transactions (mkdir/delete/setOwner/setAcl/etc.) and advance `committedTxId` so standby/observer tailers apply attacker metadata → **namespace integrity compromise** without holding the NameNode principal.

Does not require simple-auth identity spoof.

### Attack path
1. Cluster uses QJM HA with Kerberos; `hadoop.security.authorization` left false.
2. Attacker authenticates as normal principal `alice@REALM`.
3. Call `NamenodeProtocol.versionRequest()` on the NameNode **client** RPC port → `namespaceID`, `clusterID`, `cTime`, block pool id (`NamespaceInfo`).
4. Discover `journalId` (shared-edits URI path, nameservice id, or ConfServlet).
5. Call `getJournalState` / `getEditLogManifest` on each JN (`0.0.0.0:8485`) → current epoch and next txid (no epoch gate; comment in `Journal.getEditLogManifest`: “anyone may ask”).
6. **Fence:** `newEpoch(jid, nsInfo, epoch+1)` and/or `prepareRecovery(RequestInfo(jid, epoch+1, ipcSerial, …), segmentTxId)` on a majority of JNs → active NN subsequent `journal` calls fail; current segment aborted.
7. **Takeover (optional but complete):** `startLogSegment(RequestInfo(epoch=E,…), nextTxId, layoutVersion)` → sets `lastWriterEpoch`; `journal(...)` with crafted edit bytes; `finalizeLogSegment`; pass rising `committedTxId` in later `RequestInfo` so the segment is treated as committed.
8. Standby/`EditLogTailer` selects committed streams from QJM and applies the forged edits; or recovery after failover reconciles attacker-finalized segments.

### Evidence
- `QJournalProtocol.java:46-48` — `@KerberosInfo(..., clientPrincipal = DFS_NAMENODE_KERBEROS_PRINCIPAL_KEY)`
- `Server.java:3058-3060` — `authorize` flag from `hadoop.security.authorization` (default false)
- `Server.java:3440-3454` — `authorize()` no-ops when flag false; `clientPrincipal` never consulted
- `ServiceAuthorizationManager.java:101-119` — `clientPrincipal` equality only inside authorize path
- `JournalNodeRpcServer.java:116-120` — `refreshServiceAcl` only if authorization true
- `JournalNodeRpcServer.java:169-175` / `Journal.java:340-365` — `newEpoch` → `updateLastPromisedEpoch` + `abortCurSegment`, no caller identity check
- `Journal.java:815-818` — `prepareRecovery` → `checkRequest` + `abortCurSegment`
- `Journal.java:485-512` — `checkRequest` raises `lastPromisedEpoch` on higher client epoch; honors client `committedTxId`
- `Journal.java:569-624` — `startLogSegment` after `checkRequest` sets `lastWriterEpoch` to client epoch
- `Journal.java:394-398` — `journal` only `checkWriteRequest` (epoch == `lastWriterEpoch`)
- `Journal.java:718-721` — `getEditLogManifest` intentionally skips `checkRequest`
- `NameNodeRpcServer.java:467-468` — `NamenodeProtocolPB` on `clientRpcServer`
- `NameNodeRpcServer.java:1660-1662` — `versionRequest` returns `NamespaceInfo` with no privilege check
- `core-default.xml:54-56` — `hadoop.security.authorization=false`
- `hadoop-policy.xml:120-128` — `security.qjournal.service.protocol.acl` / `security.interqjournal.service.protocol.acl` default open (`*`) even when authz later enabled unless tightened
- `hdfs-default.xml` — JN RPC `0.0.0.0:8485`

### Why existing controls fail
Kerberos authenticates the IPC user but does not authorize JournalNode methods unless service-level authorization is enabled. The protocol’s NN-only `clientPrincipal` annotation is not enforced at SASL bind time. Epoch/`RequestInfo` checks prove possession of a **number**, not of the NameNode identity—so any caller who can speak the RPC can mint a higher epoch and become the writer. `versionRequest` publishes the `NamespaceInfo` needed for `newEpoch` to any authenticated client-RPC caller.

### Remediation
Set `hadoop.security.authorization=true` on JournalNodes and replace `security.qjournal.service.protocol.acl` with the NameNode principals only (do not leave `*`). Prefer enforcing NN-principal checks inside `JournalNodeRpcServer` for `newEpoch` / `prepareRecovery` / `startLogSegment` / `journal` / `finalizeLogSegment` / `purgeLogsOlderThan` even when authorization is off. Bind JN RPC to private interfaces / NN-only firewall rules. After exposure, treat edit history as untrusted: stop writers, compare JN segment digests, restore from known-good checkpoints before re-enabling HA.

---

## 2. HIGH — QJournalProtocol `getJournaledEdits` returns raw edit bytes to any Kerberos user when in-progress tailing is enabled (RPC bypass of `/getJournal` NN/JN gate)

**Severity:** HIGH  
**Primary file:** `hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/qjournal/server/Journal.java`  
**Also:** `JournalNodeRpcServer.java`, `QJournalProtocol.java`, `GetJournalEditServlet.java`, `DFSConfigKeys.java`  
**Works on shipped defaults:** No — requires `dfs.ha.tail-edits.in-progress=true` (default `false`) so the JN `JournaledEditsCache` is created. When that supported HA feature is on, the chain works under the same default `hadoop.security.authorization=false`.

### Description
`getJournaledEdits(jid, nameServiceId, sinceTxId, maxTxns)` serves serialized edit-log transactions from the in-memory `JournaledEditsCache`. There is **no** `checkRequest` / epoch gate and **no** method-level principal check—only the dead `@KerberosInfo(clientPrincipal=NN)` annotation when authorization is off.

This is distinct from the already-reported **JN HTTP `/getJournal`** path: when Kerberos is enabled, `GetJournalEditServlet.checkRequestorOrSendError` **rejects** non-NN/JN principals. The RPC path has no equivalent gate, so enabling in-progress edit tailing creates a Kerberos-authenticated **edit-content disclosure** channel that the HTTP servlet would refuse.

Distinct from finding #1 (fencing/injection) and from `discardSegments` wipe / `acceptRecovery` SSRF.

### Impact
Any Kerberos principal who can reach JN RPC can download recent in-progress and cached edit transactions (path create/delete/rename, ACL/XAttr/owner changes, and other namespace mutations) whenever operators enable `dfs.ha.tail-edits.in-progress`—bypassing the HTTP servlet’s NN/JN-only allowlist.

### Attack path
1. Cluster: Kerberos + QJM; `hadoop.security.authorization=false`; `dfs.ha.tail-edits.in-progress=true`.
2. Attacker authenticates as `alice@REALM`.
3. Open QJournalProtocol IPC to JN `:8485`.
4. Call `getJournaledEdits(journalId, nsId, sinceTxId, maxTxns)` (probe `sinceTxId` via `getEditLogManifest` / `getJournalState`).
5. Parse returned `editLog` bytes as HDFS edit records → confidential namespace activity / path layout.

### Evidence
- `Journal.java:747-775` — `getJournaledEdits` returns `editLog` ByteString; no `checkRequest`
- `Journal.java:181-187` — cache only if `DFS_HA_TAILEDITS_INPROGRESS_KEY` true
- `JournalNodeRpcServer.java:238-241` — RPC forwards with no identity check
- `QJournalProtocol.java:46-48` — NN `clientPrincipal` annotation (authorization-gated only)
- `GetJournalEditServlet.java:140-151` — HTTP path **does** enforce NN/JN requestor when security enabled
- `DFSConfigKeys.java:947-949` — `DFS_HA_TAILEDITS_INPROGRESS_DEFAULT = false`
- Same authorization-gap evidence as finding #1 (`Server.java` / `ServiceAuthorizationManager.java` / `core-default.xml`)

### Why existing controls fail
HTTP `/getJournal` correctly limits downloaders under Kerberos; the newer RPC edit-serving API was added without an equivalent requestor check and relies solely on service authorization (off by default) to honor `clientPrincipal`.

### Remediation
Enable `hadoop.security.authorization=true` and restrict `security.qjournal.service.protocol.acl` to NameNode principals. Additionally reject `getJournaledEdits` inside `JournalNodeRpcServer` unless the authenticated user matches the configured NN principal (independent of the ACL flag). Treat exposure with in-progress tailing enabled as edit-content compromise for the cache window.

---

## Checked — no NEW MEDIUM+ complete chain

| Surface | Result |
|---------|--------|
| **InterQJournalProtocol** | Only `getEditLogManifestFromJournal`; same manifest as QJM `getEditLogManifest`; `@KerberosInfo` JN↔JN. Syncer uses peer `fromURL` scheme/port but host from configured JN addr — needs MITM/peer position; no standalone remote MEDIUM+ beyond finding #1’s open RPC. |
| **DataXceiver tokens ON** | `readBlock`/`writeBlock`/`transferBlock`/`copyBlock`/`replaceBlock`/`blockChecksum`/`requestShortCircuitFds` all `checkAccess` with mode; COPY/REPLACE tokens only from Balancer `KeyManager` via superuser `getBlocks`. `releaseShortCircuitFds`/`requestShortCircuitShm` are domain-socket local. Tokens-off class already reported. |
| **ClientDatanodeProtocol** | `getReplicaVisibleLength` token-gated when tokens on; admin ops `checkSuperuserPrivilege`; `getBlockLocalPathInfo` allowlist + Kerberos; `getDatanodeInfo` version/uptime only (below MEDIUM). DiskBalancer already reported. |
| **WebHDFS remaining** | CREATE/APPEND redirect / noredirect / GETFILECHECKSUM / SETOWNER / snapshot / EZ / concat / truncate / XATTR / ACL run as authenticated UGI with NN path/owner checks; SETOWNER blocks non-superuser owner changes (`FSDirAttrOp`). Pseudo `user.name` already reported. |
| **NN HTTP remaining** | Only `startupProgress`, `/fsck`, `imagetransfer` beyond shared `/conf`/`/logs`/`/logLevel` (already reported). StartupProgress below MEDIUM. |
| **DN HTTP remaining** | `/blockScannerReport` scanner stats only; WebHDFS `namenoderpcaddress` already reported. |
| **Observer / EditLogTailer** | Observer uses `StandbyState(isObserver)` — WRITE rejected; stale-read class already reported. Tailer reads QJM/streams as NN login — no extra remote input surface beyond finding #1 injection. |
| **Provided / Text / LevelDB alias maps** | Config-local paths only; InMemory RPC already reported. |
| **Balancer / Mover** | Admin tools; COPY/REPLACE via superuser `getBlocks`. No `StoragePolicySatisfier` class in this 3.1.3 tree. DiskBalancer already reported. |
| **EZ remaining** | `create`/`list`/`reencrypt` superuser; `getEZForPath` path READ returns key **name** only; FEInfo/EDEK material after path READ + KMS unwrap under client UGI. |
| **Snapshot / XAttr / ACL / Quota / Cache** | Owner/path/`checkSuperuserPrivilege` / cache-pool WRITE gated under Kerberos. |
| **Secondary / Backup** | HTTP only adds `imagetransfer` (already reported) beyond shared servlets. |
| **libhdfs / fuse-dfs** | CVE-2021-37404 still present in native client; local/client trust; no new remote daemon chain. |
| **QJM `getEditLogManifest` / `getJournalState` / `isFormatted` / `getJournalCTime`** | Metadata only; useful reconnaissance for findings #1–#2 but below standalone MEDIUM. |
| **`purgeLogsOlderThan`** | Epoch-gated; folded into finding #1 takeover once attacker holds a high epoch (not a separate root cause). |
