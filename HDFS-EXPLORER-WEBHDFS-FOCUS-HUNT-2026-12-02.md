# Apache Hadoop 3.1.3 — HDFS explorer/WebHDFS/less-scanned focus hunt (2026-12-02)

Source audit of `/agent/repos/hadoop-for-compile`. Scope: HDFS explorer.js / dfshealth.js / dn.js XSS; WebHDFS remaining beyond CVE-2020-9492; ClientProtocol remaining authz; DN HTTP remaining; JN/ZKFC; EZ/KMS client; inotify/XAttr/ACL/snapshot; diskbalancer/mover/balancer; provided/AliasMap; ViewFs.

Skipped as already reported: CVE-2020-9492 WebHDFS client Location/SPNEGO; DatanodeProtocol forged DN FATAL/IBR-delete; QJM newEpoch/prepareRecovery/getJournaledEdits/discardSegments/format; RBF updateMountTableEntry/mount ADD/Router safemode; reportBadBlocks; commitBlockSynchronization; DN WebHDFS namenoderpcaddress SSRF; HAServiceProtocol; provided AliasMap; /fsck blockIdCK; Secondary NN imagetransfer; HttpFS/KMS/NFS remaining; HostsFileReader XXE; WebHDFS user.name Pseudo; ImageServlet; registerDatanode; JN /getJournal + acceptRecovery SSRF; ZKFC world ACL.

Only **NEW** MEDIUM+ issues with a complete attacker-input → impact chain.

---

## 1. HIGH — NameNode `explorer.js` stored/reflected XSS via unescaped WebHDFS `RemoteException.message` (and paste filename)

**Severity:** HIGH  
**Location:** `hadoop-hdfs-project/hadoop-hdfs/src/main/webapps/hdfs/explorer.js`  
**Also:** `FSPermissionChecker.java`, `DFSUtilClient.isValidName`, `JsonUtil.toJsonString(Exception)`, `ExceptionHandler`  
**Works on shipped defaults:** Yes (`dfs.permissions.enabled=true`; HDFS path validation allows `<>`; WebHDFS + explorer on NN HTTP `0.0.0.0:9870`)

### Description
The NameNode file browser (`explorer.html` / `explorer.js`) is a same-origin WebHDFS client. Error paths inject attacker-controlled strings into the DOM with jQuery `.html()` and **no** HTML encoding:

1. `show_err_msg(msg)` → `$('#alert-panel-body').html(msg)`
2. On HTTP 403, `network_error_handler` builds `'<p>' + jqxhr.responseJSON.RemoteException.message + '</p>'`
3. Paste failures build `"Couldn't move file " + value + ...` where `value` is the raw inode pathSuffix

WebHDFS serializes exceptions as JSON with the raw Java exception message (`JsonUtil.toJsonString`). `AccessControlException` / sticky-bit denials embed the **full HDFS path** (and ownership metadata) in that message.

`DFSUtilClient.isValidName` rejects `.`, `:`, `/`, `..` only — **not** `<`, `>`, `"`, or spaces. A normal user can therefore create a path component such as `<img src=x onerror=…>` (or a full script payload). Dust templates auto-escape listings, so merely viewing the directory is safe; any WebHDFS **403** (or paste failure) that reflects the name executes script in the NameNode UI origin.

404 uses a static string (no XSS). Prior triage noted the 403 path as “weak/incomplete” and did not close an end-to-end chain; this completes it.

Distinct from **CVE-2020-9492** (WebHDFS **client** following `Location` and sending SPNEGO to an unverified host — privilege escalation / credential capture, not UI XSS).

### Impact
Any authenticated principal who can create a file/dir in a shared/listable location (e.g. `/tmp`) can store an XSS payload that runs in the browser of NameNode UI users (typically operators/admins). Same-origin WebHDFS then runs as the victim: LISTSTATUS/OPEN/DELETE/SETOWNER/SETPERMISSION/MKDIRS/CREATE, etc. With Kerberos SPNEGO, the browser’s authenticated session is abused without stealing a cookie. `dfs.webhdfs.rest-csrf.enabled` defaults off; even when on, same-page XSS can attach the CSRF header via the loaded `rest-csrf.js` helpers.

### Attack path (stored)
1. As user `alice`, create `/tmp/<img src=x onerror="/* steal session / call WebHDFS as viewer */">` (world-listable parent; sticky bit on `/tmp` is fine).
2. Victim admin opens `http://<nn>:9870/explorer.html`, browses `/tmp`, selects the file and clicks trash (or Cut → Paste into a failing destination).
3. DELETE/RENAME returns 403; sticky-bit / ACE message includes the raw path with `<img …>`.
4. `explorer.js` injects `RemoteException.message` (or the paste filename) via `.html()` → script runs as the admin on the NN origin.
5. Payload issues WebHDFS calls (e.g. DELETE `/user`, SETOWNER, read sensitive paths) under the victim’s identity.

### Attack path (reflected)
1. Attacker creates a 000-permission directory whose name is the XSS payload (or relies on any existing ACE that embeds the path).
2. Send `http://<nn>:9870/explorer.html#/tmp/<img%20src=x%20onerror=…>` to an admin.
3. Hash → `browse_directory` → LISTSTATUS 403 → same `.html()` sink.

### Evidence
- `explorer.js:28-30` — `show_err_msg` uses `.html(msg)`
- `explorer.js:51-54` — 403 concatenates `RemoteException.message` into HTML
- `explorer.js:78-79` — `get_response_err_msg` returns raw message (also fed to `show_err_msg` on some success-body errors)
- `explorer.js:522-523` — paste failure concatenates raw `inode-path` into `.html()`
- `explorer.js:33-42` — hashchange decodes attacker-controlled path and browses it
- `DFSUtilClient.java:561-592` — `isValidName` allows `<` / `>` / `"` in components
- `FSPermissionChecker.java:65-72` — ACE message embeds `path` verbatim
- `FSPermissionChecker.java:545-552` — sticky-bit denial embeds `inodePath` / `parentPath`
- `JsonUtil.java:76-81` — exception `message` field is unescaped application text
- `ExceptionHandler.java:105-117` — `IOException` (incl. ACE) → HTTP 403 + JSON body
- `explorer.html:255-291` — dust `{pathSuffix}` / `{owner}` are escaped on **list** (display-safe); XSS is on the error path, not the table render
- `dfshealth.js` / `dn.js` — no equivalent RemoteException→`.html()` filename chain (CorruptFiles/snapshots go through dust escaping; `helper_dir_status` only reflects local NameDirStatuses)

### Why existing controls fail
Dust HTML escaping protects directory listings only. Error handling trusts server exception text and inode names as safe HTML. Path validation is not an HTML/XSS allow-list. CSRF defaults off and would not stop same-origin XSS anyway.

### Remediation
HTML-encode all dynamic strings before `.html()`, or use `.text()` / createTextNode. Prefer a single escaped error renderer for `RemoteException.message`, URLs, and inode names. Optionally reject HTML-significant characters in HDFS path components. Treat NN UI sessions that viewed attacker-controlled names as potentially compromised; rotate credentials / review WebHDFS audit logs.

---

## Checked — no NEW MEDIUM+ complete chain

| Surface | Result |
|---------|--------|
| **dfshealth.js / dn.js XSS** | Dust auto-escapes CorruptFiles, snapshot path/owner, DN fields. `helper_dir_status` writes NameDirStatuses keys without escape — those come from NN local storage config, not remote users. Error URLs are fixed JMX/conf paths. |
| **WebHDFS OPEN/CREATE Location / noredirect** | `redirectURI` builds host from cluster `DatanodeInfo.getHostName()` + scheme from request; not Host-header injection. Malicious DN hostname + delegation token in Location is a downstream effect of already-reported **`registerDatanode`**, not a new root cause. Client follow/SPNEGO is **CVE-2020-9492**. |
| **WebHDFS CREATE overwrite** | `OverwriteParam.DEFAULT=false`; overwrite requires WRITE on existing path (UGI/path ACL). |
| **CHECKACCESS / GETFILECHECKSUM** | Path ACL via `checkAccess` / open redirect path; no authz bypass. |
| **ClientProtocol concat / setStoragePolicy / unset / setXAttr / checkAccess** | Path owner/WRITE/XAttr filters (`FSDirConcatOp`, `FSDirAttrOp`, `FSDirXAttrOp`). |
| **setQuota / allowSnapshot / metaSave / saveNamespace / rollingUpgrade / setBalancerBandwidth** | `checkSuperuserPrivilege`. |
| **satisfyStoragePolicy** | Path permission gated in SPS path (superuser/admin tooling class already noted). |
| **create/delete/rename snapshot; ACL ops** | Owner checks in `FSDirSnapshotOp` / `FSDirAclOp`. |
| **inotify `getEditsFromTxid`** | Superuser only (`NameNodeRpcServer`). |
| **DN `/blockScannerReport`** | Unauth text stats only — below MEDIUM. Directory scanner not HTTP-exposed. DN WebHDFS remaining = already-reported namenoderpcaddress. |
| **DiskBalancer / queryPlan / submitPlan** | `DataNode.checkSuperuserPrivilege`. Balancer/Mover: no extra HTTP surface beyond existing tooling. |
| **JN HTTP** | Only `/getJournal` beyond shared stack — already reported when security off / requestor gap. |
| **ZKFC** | `checkRpcAdminAccess` for cede/failover; world ZK ACL already reported. |
| **EZ / KMS client** | create/list/reencrypt superuser; getEZForPath needs path READ (key **name** only). |
| **Provided / Text / LevelDB alias maps** | Config-local; InMemory AliasMap RPC already reported. |
| **ViewFs / ViewFsOverloadScheme** | Client mount table from configuration; default rename `SAME_MOUNTPOINT`; no new remote daemon authz chain. |
