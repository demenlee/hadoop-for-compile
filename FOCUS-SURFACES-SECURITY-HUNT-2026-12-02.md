# Hadoop 3.1.3 focus-surfaces security hunt (2026-12-02)

**Result: NO NEW FINDINGS** (MEDIUM+)

Repo: `/agent/repos/hadoop-for-compile` (Apache Hadoop **3.1.3**).

Skipped already-flagged issues from the hunt prompt (YARN Services / JobImpl XInclude, DistCache symlink, XSS set, WebAppProxy, QJM/DN impersonation, RBF, ClientAM/Registry DNS/AMRMProxy/SCM, NM log traversal/FsckServlet/logLevel/NMCollector, NFS AUTH_SYS, KMS `*` ACL, FileUtil unTar, LCE CVE-2021-33036).

---

## Surfaces checked (all negative / gated / already reported / known CVE)

| # | Surface | Verdict |
|---|---------|---------|
| 1 | **Hadoop Streaming `Environment.exec`** | Fixed `env` / `cmd /C set` only (`Environment.java:45-66`). No user-controlled command. `PipeMapRed` uses `ProcessBuilder(argvSplit)` as job-user task RCE (expected). |
| 2 | **ShellCommandFencer** | `bash -e -c` with admin `dfs.ha.fencing.methods` only (`ShellCommandFencer.java:76-83`). Non-admin cannot set fencer. SshFenceByTcpPort similarly admin-only. |
| 3 | **Timeline v1/v2 remaining** | v1 PUT/domain: UGI + `TimelineACLsManager`; DEFAULT domain writers=`*` is intentional open domain. EntityGroupFS: sticky `01777` active dir + JSON ingest needs non-default `EntityGroupFSTimelineStore`. ATSv2 collector incomplete ACL already covered / feature off. Plugins via admin classpath only. |
| 4 | **HAR** | `HarFileSystem` `partName` URI.resolve escape already reported (`COMMON-TOOLS-KMS-3.1.3-SECURITY-FINDINGS.md`). Creator path writes controlled `part-*` only. |
| 5 | **DistCp** | Credentials via job `TokenCache` only; filter file is client-local; preserve ACL/owner follows DistCp UGI. No new cross-user chain. |
| 6 | **S3A / Azure remaining** | AssumedRole STS endpoint from conf (client/operator); ShellDecryptionKeyProvider script admin-conf only; PendingSet JSON not Java deser gadgets on default path. No new key-exfil chain. |
| 7 | **HttpFS remaining** | Server FS conf from `FileSystemAccessService`; `validateNamenode` whitelist; SETOWNER/ops under caller UGI. No whitelist bypass. Client redirect class already CVE-2020-9492. |
| 8 | **ZKFC remaining** | Fence methods admin-conf; ActiveStandbyElector uses configured ZK ACLs; HAServiceProtocol RequestSource / ZKFC world ACL already reported. No new complete chain. |
| 9 | **ApplicationClassLoader** | Job classloader off by default; empty system.classes falls back to `SYSTEM_CLASSES_DEFAULT`. User override can child-first-load Hadoop classes in task/AM JVM only (submitter identity / DefaultContainerExecutor yarn-OS already). No daemon RCE. EntityGroupFS plugin CL admin-conf. |
| 10 | **JavaSerialization RPC** | Not in default `io.serializations`. WritableRpcEngine/ObjectWritable on JobToken-bound umbilical ≠ public unauth RCE gadget chain. |
| 11 | **FairScheduler XML remote** | Insecure `DocumentBuilder` + `hdfs\|file\|s3a\|viewfs` schemes (`AllocationFileLoaderService.java:77-78,233-237`). Default scheduler is **CapacityScheduler**; allocation path admin-conf. Needs Fair + attacker-writable allocation file. |
| 12 | **Capacity scheduler** | Default mutation store `file` (immutable API); default ACL policy is YARN admin only. `QueueAdminConfigurationMutationACLPolicy` not default. FileBasedCS load from local provider. |
| 13 | **Log aggregation** | Off by default (`yarn.log-aggregation-enable=false`). User dir via `new Path(root, user)` can URI-resolve `../` but writes are `userUgi.doAs` (attacker HDFS ACL). Include patterns confined to container log dir. Policy class from `LogAggregationContext` must implement interface + exist on NM CP. |
| 14 | **Docker LCE** | Not default (`DefaultContainerExecutor`). Skipped per prompt. |
| 15 | **CredentialProvider** | JCEKS/UserProvider path from conf; KeyMetadata custom `readObject` parses Metadata bytes only. LocalJavaKeyStoreProvider winutils path is local file path. No daemon forced-load of attacker jceks. |
| 16 | **ViewFs** | Mount table from Configuration only; client/job-local view. |
| 17 | **Trash** | `moveToTrash` / emptier under caller FS UGI; checkpoint loops own trash roots. |
| 18 | **Snapshots** | `createSnapshot` / rename / delete require owner when permissions enabled (`FSDirSnapshotOp`). |
| 19 | **Erasure coding** | Policy XML loader insecure DBF but local admin path only; `setErasureCodingPolicy` needs path WRITE. |
| 20 | **Provided storage** | AliasMap unauth RPC already reported; flags default false. Text/LevelDB maps are config paths. |
| 21 | **Fuse-dfs** | Optional native mount; ticket cache from `/proc/<pid>/environ` is same-UID/root fuse helper behavior, not multi-tenant cluster RPC. |
| 22 | **libhdfs** | CVE-2021-37404 class (heap overflow on open path) present on 3.1.3 per Apache CVE list — **known CVE, not re-reported**. |
| 23 | **inotify** | `getEditsFromTxid` gated by `checkSuperuserPrivilege`. |

---

## Near-misses (not filed)

- Log-agg `Path(root, user)` URI.resolve escape — needs aggregation enabled + write ACL at escaped location under attacker UGI.
- FairScheduler XXE — non-default scheduler + writable allocation path.
- Capacity `FileBasedCSConfigurationProvider.addResource(InputStream)` unrestricted parser — local/admin provider path.
- ATSv1.5 sticky active-dir race — EntityGroupFS not default store.
- ApplicationClassLoader system.classes override — task/AM only; Kerberos tokens still bind identity.

---

## Conclusion

No new complete authenticated-attacker → MEDIUM+ impact chain was validated on these surfaces beyond issues already flagged or published CVEs.
