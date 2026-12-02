# Hadoop 3.1.3 — Common / tools / MapReduce less-scanned hunt (2026-12-02)

Repo: `demenlee/hadoop-for-compile` @ Apache Hadoop **3.1.3**.

**Scope:** FTP/SFTP/Http/Har FS remaining; cloud connectors remaining; fs2img; SLS; ResourceEstimator remaining; KMS remaining (beyond COMMON-TOOLS-KMS findings); IPC/SASL/Token/ProxyUsers; CredentialProvider/SSLFactory/LDAP; JavaSerialization; LeveldbConfigurationStore OIS; ECPolicyLoader/QueueConfigurationParser XXE; JHS remaining; Streaming remaining; TraceAdmin; Refresh*; HA admin remaining; Metrics2 sinks; JMX write; Winutils/NativeIO.

**Do not re-report:** FileUtil.unTar/zip slip; HostsFileReader XXE; FairScheduler XXE; ZKConfigurationStore OIS; ResourceMappings OIS; ResourceEstimator unauth path; `/conf` `/logs` `/logLevel`; KMS known (simple+`*` ACL, ZKSigner open ACL); HttpFS known; DistCp identity; S3A/cloud conf-only secrets; ShellBasedIdMapping; HistoryFileManager forgery; JHS downloadConf; getJobAttempts; AMWebServices live conf (weak ACL + opt-in redact of *already-present* job secrets); ShuffleHandler mapId; shuffle MAC; NFS AUTH_SYS; fencing argv; EC local conf.

---

## NEW validated MEDIUM+ findings

### 1. HIGH — Live MR AM `JobImpl.loadConfFile` parses HDFS `job.xml` without `restrictedParser` → XInclude LFI/SSRF into `/conf`

- **Severity:** HIGH
- **Primary file:** `hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-app/src/main/java/org/apache/hadoop/mapreduce/v2/app/job/impl/JobImpl.java`
- **Title:** Live ApplicationMaster loads attacker-writable `job.xml` with Configuration XInclude enabled (unlike JobHistory)
- **Description:** `ConfInfo` / `AppController.writeJobConf` call `Job.loadConfFile()`. On the live AM, `JobImpl.loadConfFile` does:

  ```java
  jobConf.addResource(fc.open(confPath), confPath.toString());
  ```

  That overload builds `Resource(in, name)` → `getRestrictParserDefault(resource)`, which returns **false** unless the current UGI is a proxy (`getRealUser() != null`). Non-proxy job AMs therefore parse `job.xml` with XInclude allowed (`Configuration.Parser.handleInclude`).

  By contrast, JobHistory already passes `restrictedParser=true` (`HistoryFileManager.loadConfFile`), which rejects `<include>` / XInclude.

  The staging `job.xml` lives on HDFS under the submitter’s job dir. After submit, the owner can overwrite it with Configuration XML containing `<include href="file:///..."/>` or `<include href="http://..."/>` (local-name `include` is enough; namespace optional). On the next `/conf` or download-conf hit, the AM process opens that href and merges included Configuration XML into the response.

  With default `DefaultContainerExecutor`, the AM runs as the NodeManager user (typically `yarn`), which can read host Hadoop conf / `ssl-server.xml` and reach internal HTTP endpoints.

- **Impact:** Cross-user / host-local secret disclosure and SSRF from the AM container identity: pull NM-local Hadoop SSL keystore passwords and site XML into the world-readable (ACL-off default) AM `/conf` JSON/XML, or coerce the AM to fetch internal `http(s)` Configuration XML. Distinct from the already-reported “secrets already present in submitted job.xml + weak ACL/redact” finding — this **adds new material** from the AM host/network via XML includes.

- **Attack path:**
  1. Cluster uses default DCE (`yarn.nodemanager.container-executor.class=DefaultContainerExecutor`) and default `mapreduce.cluster.acls.enabled=false`.
  2. Attacker submits a long-running MapReduce job; notes staging path / AM web UI (or YARN proxy URL).
  3. Attacker overwrites HDFS `$staging/job.xml` with e.g.
     ```xml
     <configuration>
       <include href="file:///etc/hadoop/conf/ssl-server.xml"/>
     </configuration>
     ```
     or `<include href="ssl-server.xml"/>` if that resource is on the AM classpath (`HADOOP_CONF_DIR`), or an internal `http://nn:9870/conf`-style URL.
  4. Attacker (or any client, under ACL-off) calls `GET .../ws/v1/mapreduce/jobs/{jobid}/conf` or the AM `downloadConf` UI action.
  5. `JobImpl.loadConfFile` → unrestricted `addResource` → `handleInclude` opens the href as the AM OS user; included properties appear in `ConfInfo` / downloaded XML (only opt-in `mapreduce.job.redacted-properties` applies; empty by default).

- **Evidence:**
  - `JobImpl.java:2280-2285` — `addResource(stream, name)` **without** restricted flag
  - `Configuration.java:257-258,284-295` — two-arg `Resource` uses `getRestrictParserDefault` (false unless proxy `realUser`)
  - `Configuration.java:3133-3134,3175-3242` — `<include href>` → classpath / `file:` / `http(s):` fetch when unrestricted
  - `Configuration.java:2956-2958` — DTD disable only when `restricted`
  - `ConfInfo.java:42-51` — `/conf` loads via `loadConfFile` then weak redact
  - `AppController.java:349-353` — downloadConf same loader + raw `writeXml`
  - `HistoryFileManager.java:520-524` — JHS correctly uses `addResource(..., true)` (contrast)
  - `yarn-default.xml:1068-1069` — DCE default
  - `AMWebServices.java:306-323` — REST `/conf` entry

- **Why controls fail:** JHS closed XInclude on history `job.xml`; the live AM path never passed `restrictedParser=true`. Proxy-only auto-restrict does not cover normal submitters. Weak job ACLs / empty redact list (already known for *embedded* secrets) mean the freshly included host secrets are also returned to callers.

- **Defaults?** Yes for the dangerous combo: DCE default, ACLs off, unrestricted AM `loadConfFile`. Exploit needs an attacker who can submit a job and rewrite their staging `job.xml` (always true for the job owner on HDFS).

- **Remediation:** Change `JobImpl.loadConfFile` to `addResource(fc.open(confPath), confPath.toString(), true)` matching `HistoryFileManager`. Reject non-`http(s)` includes even for unrestricted admin conf loads. Keep `/conf` behind real ACLs and apply `hadoop.security.sensitive-config-keys` redaction.

---

## Surfaces checked — failed triage / already covered

| Surface | Result |
|--------|--------|
| **FTPFileSystem / SFTPFileSystem** | URI userinfo written into `Configuration`; SFTP `StrictHostKeyChecking=no`. No daemon opens attacker FTP/SFTP URIs with a higher privilege than the submitter; credential-in-conf overlaps already-reported job.xml/`/conf` exposure. |
| **HttpFileSystem** | Client `URLConnection` open of `http(s)` paths; no daemon sink for user URIs. |
| **HarFileSystem remaining** | `partName` escape already reported; no second escape. |
| **S3A / Azure / ADL / Aliyun / OpenStack** | Endpoints/keys/SAS/authorizer URLs from operator/job conf; Wasb remote paths go in query params on admin-configured base URLs; no new remote URI→daemon chain. |
| **fs2img** | Offline CLI `Tool`; no network bind. |
| **hadoop-sls** | Simulator Jetty only when SLS runner started; not a production daemon path. |
| **ResourceEstimator remaining** | Unauth LFI already reported; no additional RCE gadget in parsers. |
| **KMS remaining** | KeyAuthorizationKeyProvider wraps ops; shipped `*` ACL / ZKSigner open ACL already reported; proxyuser only if configured; no new REST/DT bypass on defaults. |
| **IPC SASL / Token / ProxyUsers / UGI** | TOKEN cannot doAs; ProxyUsers needs configured ACL; no wildcard proxyuser defaults. |
| **CredentialProvider / SSLFactory** | JCEKS password default `none` + `600`; hostname verifier default `DEFAULT` (not ALLOW_ALL). |
| **LdapGroupsMapping** | User filter uses JNDI `{0}`; hierarchy filter concatenates LDAP DNs (needs LDAP write); not default mapping. |
| **JavaSerialization** | Not in default `io.serializations` (Writable only). |
| **LeveldbConfigurationStore OIS** | Local DB mode `0700`; mutations via `/scheduler-conf` only when mutable store enabled; ACL gated by `yarn.admin.acl=*` class already known; store default is `file` (immutable). |
| **ECPolicyLoader XXE** | Insecure `DocumentBuilder`; only `ECAdmin` CLI / local policy file — operator-local, excluded “EC local conf”. |
| **QueueConfigurationParser XXE / XInclude** | Parses admin `mapred-queues.xml` from local conf — not attacker-fed to a daemon. |
| **JHS remaining** | downloadConf / getJobAttempts / HistoryFileManager forgery already reported; `loadConfFile` uses restricted parser; HsJobsBlock escapes user/name. |
| **Streaming** | `ProcessBuilder` argv as job user — submitter self-RCE model. |
| **TraceAdmin** | NN/DN only; both `checkSuperuserPrivilege` before `addSpanReceiver` class load. |
| **RefreshCallQueue / RefreshUserMappings / RefreshAuthorization** | NN methods lack method-level superuser but only reload disk conf / empty RefreshRegistry — ≤ DoS; RM/HSAdmin ACL-gated. |
| **HA admin remaining** | Fencing argv + RequestSource already reported; NN `transition*` checks superuser; ZKFC admin ACL checked. |
| **Metrics2 sinks** | Graphite/StatsD/Ganglia/Kafka from static metrics config; no attacker runtime sink reconfig API. |
| **JMX** | `JMXJsonServlet` read-only; no remote MBean invoke. |
| **Winutils / NativeIO** | No Linux remote attacker→daemon chain. |

---

## Verdict

**1 NEW HIGH** — Live MR AM `JobImpl.loadConfFile` omits `restrictedParser`, enabling Configuration `<include>` XInclude LFI/SSRF into AM `/conf` / downloadConf as the container OS user (yarn under default DCE).
