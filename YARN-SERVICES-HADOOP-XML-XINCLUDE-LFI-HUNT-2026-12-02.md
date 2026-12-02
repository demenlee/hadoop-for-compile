# Hadoop 3.1.3 — YARN Services HADOOP_XML XInclude LFI/SSRF hunt (2026-12-02)

## NEW validated finding

### HIGH — YARN Services `HADOOP_XML` config loads unrestricted Configuration includes (LFI/SSRF)

**Severity:** HIGH  
**Primary location:**  
`hadoop-yarn-project/hadoop-yarn/hadoop-yarn-applications/hadoop-yarn-services/hadoop-yarn-services-core/src/main/java/org/apache/hadoop/yarn/service/ServiceScheduler.java`  
`.../provider/ProviderUtils.java`  
`hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/conf/Configuration.java`

**Description:**  
When a Native YARN Service declares a `ConfigFile` of type `HADOOP_XML` with a `src_file`, the Service AM loads that HDFS XML via `Configuration.addResource(InputStream)` **without** `restrictedParser=true`.

`Configuration.Resource.getRestrictParserDefault` only enables the restricted parser when the current UGI is a proxy user (`realUser != null`). A normal Service AM (DefaultContainerExecutor → process as `yarn`, or LCE as the submitter) is not a proxy UGI, so `<include href="..."/>` is honored.

`Configuration.handleInclude` then:
- resolves classpath resources,
- or opens `href` as a URL (`file:///…`, `http://…`),
- or opens a local filesystem path,

and merges included properties into the map. `ProviderUtils.resolveHadoopXmlTemplateAndSaveOnHdfs` writes that merged XML (including stolen secrets) into the service’s HDFS component directory and localizes it into containers.

Distinct from already-reported **JobImpl.loadConfFile** XInclude (MR job.xml / AM `/conf`): different submit path (YARN Services `HADOOP_XML` `src_file`), different sink (`ServiceScheduler` config cache → HDFS write).

**Impact:**  
On default insecure clusters (`DefaultContainerExecutor`), the Service AM OS user is `yarn` and can read yarn-group-readable host files (e.g. `ssl-server.xml`, credential provider paths). Stolen properties are written under the attacker-owned service HDFS tree and readable by the submitter. `http://` / `https://` hrefs yield AM-host SSRF (metadata services, internal admin ports).

**Attack path:**
1. Attacker uploads HDFS XML containing  
   `<configuration><include href="file:///etc/hadoop/ssl-server.xml"/></configuration>`  
   (or an internal `http://` URL).
2. Attacker submits a YARN Service (`yarn app -launch` / ServiceClient) with a component `configuration.files[]` entry `type=HADOOP_XML`, `src_file=<evil HDFS path>`, `dest_file=…`.
3. Service AM starts; `ServiceScheduler.createConfigFileCache` opens `src_file` and calls `confRead.addResource(input)`.
4. Iteration/`getProps` parses includes; host file or URL content becomes configuration properties.
5. `ProviderUtils.resolveHadoopXmlTemplateAndSaveOnHdfs` writes the merged XML to the service instance HDFS dir; attacker reads it back.

**Evidence (file:line):**
- `ServiceScheduler.java:526-536` — `HADOOP_XML` → `Configuration(false)` + `addResource(input)` (unrestricted for non-proxy UGI)
- `Configuration.java:284-295` — `getRestrictParserDefault` restricts only proxy UGIs
- `Configuration.java:3175-3240` — `handleInclude` loads classpath / URL / local file
- `ProviderUtils.java:228-235`, `356-392` — merge + `writeXml` to attacker-reachable HDFS path
- `ServiceClient.java:530`, `937-1000` — any authenticated user can submit a service application

**Remediation:**  
Always load service `HADOOP_XML` templates with `addResource(in, name, true)` (restricted parser). Reject `include` in untrusted service configs. Prefer not running Service AMs as the shared `yarn` OS user without LinuxContainerExecutor + Kerberos.

## Surfaces checked (no additional NEW HIGH/CRITICAL)

1. **FileUtil.unTar/unZip** — Linux `unTarUsingTar` path traversal / cmd-injection class is CVE-2022-25168/26612 (excluded). `unZip`/`RunJar.unJar` have canonical checks. Windows `unTarUsingJava` symlink follow is same excluded class.
2. **Streaming / pipes / DistShell** — `ProcessBuilder` argv; executes as job/service submitter (or yarn under DCE by design). Beyond ArchiveLogs bash (already reported), no cross-user RCE.
3. **HDFS RBF authz** — mount ADD/UPDATE self-owner and safemode already reported; enable/disable NS gated by superuser.
4. **YARN Router FederationInterceptor** — proxies to StateStore membership; ZK world-ACL poison → SSRF already reported. No distinct interceptor ACL bypass.
5. **container-executor / LCE** — `nonsecure-mode.local-user` / app-id `../` is CVE-2021-33036 (excluded). Docker module off in shipped cfg; remaining native patterns gated.
6. **SNN / JournalNode / ZKFC** — imagetransfer, `/getJournal`, QJM RPC wipe, ZKFC world ACL / RequestSource already reported.
7. **HttpFS doAs / KMS CSRF / NFS** — HttpFS proxyuser from `httpfs.proxyuser.*` (no shipped `*`); KMS no CORS so CSRF cannot read EEK; NFS AUTH_SYS+`*rw` already reported.
8. **Other XInclude/XXE** — `QueueConfigurationParser` / `ECPolicyLoader` / Fair `AllocationFileLoaderService` are admin-local or non-default scheduler; JHS uses restricted parser; HostsFileReader XXE already reported.
9. **LdapGroupsMapping** — user/group lookups use JNDI `{0}` args. `goUpGroupHierarchy` string-builds DNs from LDAP results only (needs LDAP write; hierarchy levels default 0). Not default group mapping.
10. **Azure WASB / S3A SSRF** — WASB remote SAS URLs require `fs.azure.secure.mode` (default false). S3A `fs.s3a.assumed.role.sts.endpoint` is conf-driven signing-oracle without a default complete key-exfil chain for a normal user beyond already-reported job.xml/`/conf` secret classes.
