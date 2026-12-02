# Hadoop 3.1.3 common/tools remaining hunt (cloud FS / KMS / HttpFS / IPC)

**Date:** 2026-12-02  
**Tree:** `/agent/repos/hadoop-for-compile` (Apache Hadoop 3.1.3)  
**Verdict: NO NEW FINDINGS** (no NEW complete MEDIUM+ attack chains vs already-reported / prior-audit exclusions)

## Scope

Re-hunt of surfaces explicitly requested and not already filed:

1. Hadoop AWS S3A (credential provider, magic committer, AssumedRole, DT, endpoint SSRF)
2. Azure WASB / ADLS (SAS, shared key, leakage, SSRF)
3. Aliyun OSS / OpenStack Swift
4. KMS REST beyond shipped wildcard ACL
5. HttpFS beyond simple+cookie/`user.name`
6. `Configuration` XXE beyond JobImpl XInclude
7. Shell command injection (unreported)
8. SLS / gridmix / rumen HTTP servers
9. HAR beyond `partName`
10. SaslRpcClient / IPC Server impersonation beyond simple-superuser class
11. LdapGroupsMapping (LDAP injection, startTLS)
12. winutils / NativeIO
13. Token / DelegationToken / proxyuser
14. Erasure coding codecs
15. metrics2 / JMX beyond known HttpServer2 `/jmx`

## Already excluded (do not re-report)

FileUtil.unTar/unZip; ZK deser; HostsFileReader/FairScheduler XXE; ArchiveLogs/ShellBasedIdMapping/fencing; ResourceEstimator LFI; HttpProbe SSRF; DistCp/cloud-FS identity (prior no new); KMS wildcard ACL; HttpFS simple+cookie; NFS AUTH_SYS; `/logLevel` `/conf` `/logs`; Auth/Azure/LCE/HttpServer2/LDAP prior NO NEW; DistCache symlink (already flagged); JobImpl XInclude LFI.

---

## Triage notes by surface

### 1. S3A (AWS)

| Candidate | Evidence | Why not NEW MEDIUM+ |
|-----------|----------|---------------------|
| Default credential chain includes `InstanceProfileCredentialsProvider` | `S3AUtils.createAWSCredentialProviderSet` ~552–563 | By design of AWS SDK chain. Same keys/IMDS usable from task JVMs that inherit site conf; no distinct daemon confused-deputy beyond env hardening. |
| Job-conf `fs.s3a.endpoint` / `fs.s3a.proxy.host` SSRF | `DefaultS3ClientFactory` ~199–207, ~121–147 | Signed requests to attacker host leak AccessKeyId (+ session token header) but **not** SecretKey; signature is host-bound (no replay to AWS). Prior audits: signing-oracle only. |
| AssumedRole STS endpoint override | `AssumedRoleCredentialProvider` ~125–129 | Same signing-oracle class; ARN/base providers from conf; self-use in task. No S3A DelegationToken provider in this 3.1.3 tree. |
| Magic committer JSON | `SinglePendingCommit` + `JsonSerialization` (no default typing); `CommitOperations.innerCommit` uses FS bucket + `destinationKey`/`uploadId` | Typed Jackson; cannot retarget other buckets; MPU complete requires attacker already initiated upload with same creds. |
| Per-bucket / URI userinfo secrets | `getAWSAccessKeys` / `lookupPassword` | URI login overrides; does not exfil site keys to attacker endpoint as usable secret. |
| PublicLocalizer + S3A fake POSIX 0666/0777 | `S3AFileStatus` null perm → `FsPermission.getFileDefault()` 0666 / dir 0777; `FSDownload.isPublic` passes; PublicLocalizer UGI=null | Timestamp must match for localization; client that can `getFileStatus` already has equivalent read path when site keys/IMDS shared. Env-only IMDS asymmetry not a portable complete chain. |

### 2. Azure WASB / ADLS

| Candidate | Why not NEW MEDIUM+ |
|-----------|---------------------|
| Account key / SAS lookup by account from URI | Keys keyed per account in conf; URI swap does not apply account-A key to account-B (`AzureNativeFileSystemStore` ~1065–1087). |
| `ShellDecryptionKeyProvider` | `Shell.execCommand(argv)` — script from admin conf; envelope is separate argv element (no shell metachar injection). |
| Secure mode remote SAS / DT service URLs | `fs.azure.secure.mode` default **false**; URLs admin conf. Prior Azure hunt: no HIGH. |
| ADL `fs.adl.oauth2.refresh.url` | Conf-only OAuth; job-user self-SSRF / credential use; no ABFS in 3.1.3. |

### 3. Aliyun OSS / Swift

- OSS: endpoint + access keys required from conf (`AliyunOSSFileSystemStore` ~150–155); same conf-SSRF / shared-cred class as S3A.
- Swift: auth URL/password from service-specific conf properties (`SwiftRestClient`); no daemon-forced use of attacker auth URL with cluster secrets beyond site conf inheritance.

### 4. KMS REST (beyond `*`)

- All EEK/GET/CREATE paths call `assertAccess` then `KeyAuthorizationKeyProvider` (wired in `KMSWebApp`).
- Shipped `kms-acls.xml` `*` already reported; no separate unauthenticated generateEEK/decryptEEK bypass when ACLs tightened.
- No RestCsrf/CORS filter in KMS tree; CSRF under Kerberos cookie auth is defense-in-depth gap but needs authenticated browser session + non-`*` ACL deployment — not a new complete unauth/cluster-user chain beyond reported simple+`*`.
- No default `kms.proxyuser.*` enabling doAs bypass.

### 5. HttpFS (beyond simple auth)

- FS conf is **server** `getFileSystemConfiguration()` only (`HttpFSServer` ~120–124, ~143–148) — client cannot point HttpFS at attacker NN per request.
- `validateNamenode` allow-all when whitelist empty/`*` is server admin config, not request-controlled.
- Proxyuser via `httpfs.proxyuser.*` — no shipped `*`; deny-by-default.
- CREATE `Location` Host-influenced: prior triage not distinct HIGH browser exploit.
- No CSRF filter; folds into already-reported simple auth cookie/`user.name` class.

### 6. Configuration XXE

- Restricted parser disables DTD (`Configuration.parse` ~2956–2957); XInclude blocked when restricted (`handleInclude` ~3189–3191).
- Unrestricted XInclude can open `http:`/`file:` — **already reported** via live AM `JobImpl.loadConfFile`.
- No additional daemon entrypoint found that parses **attacker** XML with unrestricted parser beyond that class / offline rumen (`JobConfigurationParser` / `ParsedConfigFile` — offline tools, HostsFileReader already reported).

### 7. Shell injection (remaining)

- `Shell.bashQuote` used for `id`/kill paths; `FileUtil.unTar` already CVE; ArchiveLogs/fencing/ShellBasedIdMapping already reported.
- Azure shell key provider argv-safe (above).
- No new `bash -c` concatenation with attacker-controlled substrings in common/tools daemons.

### 8. SLS / gridmix / rumen HTTP

- SLS `SLSWebApp` binds Jetty for **offline** simulator metrics UI (`Server(port)`), not a production cluster daemon.
- Gridmix: no HTTP server.
- Rumen XXE: offline parsers only.

### 9. HAR beyond partName

- `HarFileSystem.open` / block locations `new Path(archivePath, partName)` absolute/`..` escape **already reported**.
- Index parsing / archives writer: no additional path-escape or injection chain found.

### 10. SaslRpcClient / IPC Server

- TOKEN auth explicitly forbids doAs (`Server` ~2422–2423, ~2741–2746).
- SIMPLE doAs + `ProxyUsers` deny-by-default (no default `hadoop.proxyuser.*.*=*`).
- DIGEST/TOKEN impersonation beyond reported simple-superuser class: none new.

### 11. LdapGroupsMapping

- User search uses JNDI `{0}` args (`search` with `Object[]{user}`); not string-concat filter injection for usernames.
- Hierarchy filter builds from LDAP-returned DNs only; default hierarchy levels 0.
- SSL optional via conf; no startTLS downgrade bypass of authenticated bind — bind still needs configured credentials.
- Not default group mapping.

### 12. winutils / NativeIO

- winutils path from `HADOOP_HOME` / `hadoop.home.dir` (admin/env); commands use argv arrays.
- NativeIO chmod/fadvise wrappers — no new attacker-controlled path to root RCE in Linux daemon default path (LCE app-id `../` is CVE-2021-33036, already in scope elsewhere).

### 13. Token / DelegationToken / proxyuser

- Renew/cancel require password + renewer/owner checks (standard DT manager).
- ZKDelegationTokenSecretManager open ACL only when `authType=none` (non-default; adjacent to reported KMS ZKSigner).
- ProxyUsers: no default wildcard.

### 14. Erasure coding

- Java raw coders operate on caller-supplied `ByteBuffer`s with position restore; native ISA-L gated on native load.
- No remote unauthenticated codec surface; DN/EC reconstruction already authenticated in HDFS protocol layer (out of this common/tools focus; prior HDFS hunts covered protocol authz).

### 15. metrics2 / JMX

- `/jmx` via HttpServer2 with default `hadoop.security.instrumentation.requires.admin=false` — read-only metrics; prior focus hunts rated below MEDIUM vs `/conf` secret disclosure (already reported).
- No write/mutate JMX ops exposed on that servlet.

---

## Near-misses (explicitly not filed)

1. **S3A/OSS/WASB endpoint or proxy from job conf** → SigV4/SharedKey traffic to attacker (no secret recovery / host-bound sig).
2. **S3A PublicLocalizer + synthetic 0666/0777** → needs matching mtime and overlapping creds with client submit path.
3. **KMS/HttpFS missing CSRF** under Kerberos cookies without shipped open ACLs / simple auth (latter already reported).
4. **Configuration unrestricted XInclude** outside JobImpl — only offline or admin-controlled resources.
5. **ADL/WASB secure-mode remote URL** SSRF when non-default secure mode enabled.

## Conclusion

No NEW exploitable MEDIUM/HIGH/CRITICAL findings with complete cluster-user or unauthenticated→daemon attack chains on the requested hadoop-common + hadoop-tools surfaces beyond items already reported or previously triaged as NO NEW.
