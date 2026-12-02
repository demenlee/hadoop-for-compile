# Apache Hadoop 3.1.3 — HDFS DatanodeProtocol / remaining surfaces hunt (2026-12-02)

Source audit of `/agent/repos/hadoop-for-compile`. Scope: NameNode ClientProtocol remaining, DataXceiver remaining, NamenodeProtocol, DatanodeProtocol remaining besides `registerDatanode`, InterDatanodeProtocol remaining, GetImageServlet/TransferFsImage remaining, SPS/Mover/Balancer/DiskBalancer remaining, EC/snapshots/cache/observer/SCR/fencing/native/HttpFS/NFS/KMS remaining.

Skipped as already reported: WebHDFS `user.name`; ImageServlet; `/fsck` blockIdCK; `reportBadBlocks`; `commitBlockSynchronization`; DN WebHDFS `namenoderpcaddress`; JN `/getJournal` + QJM `acceptRecovery` SSRF; ZKFC world ACL; HAServiceProtocol `RequestSource`; InMemory AliasMap; RBF add/updateMountTableEntry self-owner; Router safemode; Router HTTP Pseudo; Secondary/Backup imagetransfer; fencing argv; SCR off; EZ re-encrypt superuser; DiskBalancer; EC local conf; Observer stale reads; ConfServlet/logs/logLevel; HttpFS; NFS AUTH_SYS+`*rw` + ShellBasedIdMapping bash; block tokens off DataXceiver; `registerDatanode`; FileUtil.unTar/zip slip; HostsFileReader XXE; JN `discardSegments`/`format`/`doRollback` when authorization defaults off.

Only **NEW** MEDIUM+ issues with a complete attacker-input → impact chain.

---

## 1. HIGH — DatanodeProtocol `errorReport(FATAL)` / `blockReceivedAndDeleted` trust client-forged DN identity after registration-ID-only `verifyRequest`

**Severity:** HIGH  
**Primary location:** `hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/server/namenode/NameNodeRpcServer.java`  
**Also:** `DatanodeManager.java`, `BlockManager.java`, `DatanodeProtocol.java`, `Storage.java`  
**Works on shipped defaults:** Yes — `hadoop.security.authorization=false`; `DatanodeProtocolPB` is mounted on the **client** RPC server; `versionRequest` and readable `getBlockLocations` need no DN principal. Under Kerberos with authorization left false, any valid principal works (same authorization-gap class as the already-reported JN `discardSegments` finding, but a different protocol/impact).

### Description
`DatanodeProtocol` is registered on the NameNode **client** RPC port (`NameNodeRpcServer` adds `DatanodeProtocolPB` to `clientRpcServer`). Method-level authorization for the annotated `@KerberosInfo(clientPrincipal = DFS_DATANODE_KERBEROS_PRINCIPAL_KEY)` runs only inside `ServiceAuthorizationManager.authorize`, and IPC skips that path entirely when `hadoop.security.authorization` is false (core-default).

For post-registration DN RPCs, `NameNodeRpcServer.verifyRequest` only compares `nodeReg.getRegistrationID()` to `namesystem.getRegistrationID()`. The registration ID is `NS-{namespaceID}-{clusterID}-{cTime}` derived from **client-supplied** `StorageInfo` on the `DatanodeRegistration`. Those three fields are returned verbatim by unauthenticated (no ACL) `versionRequest()` → `NamespaceInfo`.

There is **no** check that the RPC caller is the DataNode principal, holds a DN certificate, or owns the UUID being asserted. `getDatanode` only requires the forged registration’s UUID + `ip:xferPort` to match an already-registered DN.

Two high-impact methods abuse this:

1. **`errorReport(..., FATAL_DISK_ERROR)`** — after `verifyRequest`, calls `DatanodeManager.removeDatanode`, which removes the DN from the topology and runs `BlockManager.removeBlocksAssociatedTo` (drops every replica location for that DN from the blocks map). The real DN’s next heartbeat receives `RegisterCommand.REGISTER` and re-registers; until its block report lands, those replicas are missing from the NameNode.

2. **`blockReceivedAndDeleted` with `DELETED_BLOCK`** — after the same weak `verifyRequest`, `processIncrementalBlockReport` accepts forged delete notifications for the victim DN’s storage IDs. Replica entries are removed via `removeStoredBlock`. Unlike FATAL remove (which forces immediate re-register / initial block report), a surgical IBR delete is **not** automatically repaired until the real DN’s next **full** block report (`dfs.blockreport.intervalMsec` default **21600000** ms = 6 hours). Deleting all replica locations for a block (all DNs from `getBlockLocations`) makes the block **missing** with no reconstruction source for that window.

Distinct from already-reported **`registerDatanode`** (adds an attacker-controlled DN): this impersonates **existing** DNs to delete their NN-side replica metadata / remove them from the cluster view.

### Impact
Any client that can speak NameNode RPC (simple-auth claimed user, or any Kerberos principal when service authorization is at the default `false`) can:

- Force NameNode to drop live DataNodes and erase their block-location map entries → under-replication storms, safemode pressure, temporary unavailability.
- Forge incremental block-delete reports so chosen files become **missing** on the NameNode for up to the full block-report interval even though bytes remain on disk → durable read failures / apparent data loss until DNs re-report.

Block/DN coordinates come from ordinary `ClientProtocol.getBlockLocations` on any readable path (includes `datanodeUuid`, IP, xfer port, and `storageIDs`).

### Attack path
1. Open ClientProtocol/DatanodeProtocol IPC to the NameNode RPC port (default client RPC; `DatanodeProtocolPB` is on `clientRpcServer`).
2. Call `versionRequest()` → read `namespaceID`, `clusterID`, `cTime` (and block pool id).
3. Call `getBlockLocations` on any path the attacker can read (world-readable data, or the attacker’s own file) → collect victim `DatanodeInfo` (`datanodeUuid`, IP, xferPort) and `storageIDs` / block ids.
4. Build a forged `DatanodeRegistration` whose `StorageInfo` uses the NamespaceInfo fields (so `getRegistrationID()` matches) and whose `DatanodeID` matches a victim DN.
5. **Availability / cluster disruption:** `errorReport(reg, FATAL_DISK_ERROR, "x")` → NN removes that DN and all its replica locations. Repeat for every DN hosting target blocks; loop to re-remove after re-registration.
6. **Longer missing-block window:** `blockReceivedAndDeleted(reg, poolId, [{storage, [DELETED_BLOCK(block)]}])` for each replica location of a target file → NN marks the block missing until those DNs’ next full block report (default 6h).

### Evidence
- `NameNodeRpcServer.java:469-470` — `DatanodeProtocolPB` added to `clientRpcServer`
- `NameNodeRpcServer.java:1637-1656` — `errorReport`: NOTIFY returns early; else `verifyRequest` then `FATAL_DISK_ERROR` → `removeDatanode`
- `NameNodeRpcServer.java:1606-1633` — `blockReceivedAndDeleted`: only `verifyRequest` then enqueue IBR
- `NameNodeRpcServer.java:1682-1691` — `verifyRequest` checks **only** registration ID equality
- `NameNodeRpcServer.java:1660-1662` — `versionRequest` has no authz; returns `NamespaceInfo`
- `Storage.java:1377-1380` — registration ID = `NS-{namespaceID}-{clusterID}-{cTime}`
- `DatanodeRegistration.java:91-93` — registration ID computed from **client** `storageInfo`
- `FSNamesystem.java:1688-1691` — `NamespaceInfo` exposes namespaceID/clusterID/cTime
- `DatanodeManager.java:634-646` — `getDatanode` matches UUID + xferAddr only
- `DatanodeManager.java:726-736` / `705-720` — `removeDatanode` → `removeBlocksAssociatedTo`
- `BlockManager.java:1604-1617` — removes all replica locations for the DN
- `BlockManager.java:4117-4121` — IBR `DELETED_BLOCK` → `removeStoredBlock`
- `DatanodeProtocol.java:42-44` — `@KerberosInfo(..., clientPrincipal = DFS_DATANODE_...)`
- `Server.java:3058-3060` / `3440-3454` — authorize flag from `hadoop.security.authorization` (default false); `authorize()` no-ops when false
- `ServiceAuthorizationManager.java:101-119` — `clientPrincipal` enforced only inside authorize path
- `core-default.xml:54-56` — `hadoop.security.authorization=false`
- `hadoop-policy.xml:47-53` — even when authz is enabled, `security.datanode.protocol.acl=*` unless tightened
- `hdfs-default.xml:725-727` — full block report interval default 6 hours
- `LocatedBlock.java:74,169-170` — clients receive `storageIDs` with locations
- `PBHelperClient.java:379-386` — wire `DatanodeID` includes `datanodeUuid`

### Why existing controls fail
Kerberos (when used) authenticates the IPC user but does not bind the call to a DataNode identity unless service authorization is enabled. The protocol’s DN `clientPrincipal` annotation is not applied at SASL bind time. `verifyRequest` treats knowledge of cluster format identifiers (public via `versionRequest`) as proof of DN membership. Path ACLs on `getBlockLocations` only gate which block maps a user can read; they do not gate DatanodeProtocol mutations. Block tokens (when on) protect DataXceiver data-plane access, not these NameNode control-plane reports.

### Remediation
Enable `hadoop.security.authorization=true` and set `security.datanode.protocol.acl` to DataNode principals only (not `*`). Prefer enforcing DN principal (or mutual TLS / DN certificate) inside `NameNodeRpcServer` even when authorization is off. Strengthen `verifyRequest` beyond registration ID (e.g. per-DN secret issued at `registerDatanode`, or compare RPC authenticated ID to the DN UUID mapping). Consider moving `DatanodeProtocol` off the client RPC port onto a DN-only service bind. Treat clusters that exposed client RPC with authorization left false as having had DN inventory / block-location integrity potentially corrupted; force full block reports and verify under-replicated/missing block counts.

---

## Checked — no NEW MEDIUM+ complete chain

| Surface | Result |
|---------|--------|
| **NamenodeProtocol** (`getBlocks`/`getBlockKeys`/`rollEditLog`/`getEditLogManifest`/`registerSubordinateNamenode`/`startCheckpoint`/`endCheckpoint`/tx ids) | All call `namesystem.checkSuperuserPrivilege()` in `NameNodeRpcServer`. |
| **DatanodeProtocol** `sendHeartbeat` / `blockReport` / `cacheReport` / `sendLifeline` | Same weak `verifyRequest`, but heartbeat/BR mainly update stats or require the DN to still be registered; FATAL/IBR-delete are the complete high-impact mutation chains reported above. Heartbeat spoof returns commands to the attacker, not the real DN. |
| **InterDatanodeProtocol** | Only recovery methods; already reported. |
| **DataXceiver** (tokens on) | Ops still go through `checkAccess` → block token; tokens-off already reported. SCR FDs/SHM require domain socket + token when tokens on. |
| **ImageServlet / TransferFsImage** | Unauth image GET/PUT already reported; `TransferFsImage` is NN/2NN-local HTTP client to configured peers, not a new client-controlled SSRF. |
| **StoragePolicySatisfier** | Not present as a separate service in this 3.1.3 tree (no `StoragePolicySatisfier*.java`). |
| **Mover / Balancer** | Admin CLI tools via `NameNodeConnector` + superuser `getBlocks`; no extra network daemon ACL bypass. |
| **DiskBalancer** | Already reported (CDP superuser / simple-auth class). |
| **Erasure coding** | `FSDirErasureCodingOp.setErasureCodingPolicy` requires path `WRITE`; codec from local conf (already reported). |
| **Snapshots** | `allow`/`disallow` superuser; create/delete/rename `checkOwner`. |
| **CacheAdmin** | Pool add/modify/remove superuser; directives use pool ACL via `CacheManager`. |
| **Observer reads** | Stale reads already reported; no new ACL bypass on Observer RPC. |
| **Short-circuit / domain socket** | SCR off / tokens-off class already reported; `getBlockLocalPathInfo` Kerberos + allow-list. |
| **HA fencing** | Shell/ssh argv/env from config + target fencing params; remote hostname→argv injection already reported; no new chain beyond that. |
| **hdfs-native-client** | CVE-2021-37404 still present (`hdfsStreamBuilderAlloc` `int path_len`); known public CVE, client-local. |
| **HttpFS** | `validateNamenode` whitelist path previously verified; no new bypass in this pass. |
| **NFS** | AUTH_SYS+`*rw` and ShellBasedIdMapping bash already reported. |
| **KMS** | Wildcard ACL / simple auth already reported; `KeyAuthorizationKeyProvider` wraps key ops when ACLs configured. |
| **ClientProtocol remaining** (`metaSave` path join, `renewLease`, `refreshUserToGroupsMappings`, `getDataEncryptionKey`, concat/truncate/lease ops) | Superuser / lease / path ACL gated, or below MEDIUM without a separate oracle (same triage as ClientProtocol authz hunt). |
