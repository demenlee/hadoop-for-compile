# Hadoop 3.1.3 — Common / tools / MapReduce remaining-surfaces hunt (2026-12-02)

Repo: `demenlee/hadoop-for-compile` @ Apache Hadoop **3.1.3**.

**Scope:** hadoop-aws/azure/adl/aliyun/openstack/kafka; streaming; distcp remaining; archives/gridmix/rumen/sls/datajoin/extras/fs2img; ResourceEstimator remaining; Hadoop Common Shell/ProxyUsers/DT/RPC/HttpServer2/JMX/Stack/CredProvider/UGI/LDAP/Groups; MapReduce JobSubmitter/DistributedCache/TaskLog/pipes/uber/speculative/shuffle remaining; RBF remaining; WebHDFS remaining; NameNode ClientProtocol remaining; Federation Router REST.

**Excluded (do not re-report):** ResourceEstimator LFI; FileUtil.unTar/zip slip; JobImpl.loadConfFile XInclude; HostsFileReader/FairScheduler XXE; ConfServlet/logs/logLevel; DistCp/cloud-FS identity; HttpFS; fencing argv; SCR off; WebHDFS user.name; ImageServlet; /fsck; RBF add/updateMountTableEntry self-owner; Router safemode; Router HTTP Pseudo; HistoryFileManager forgery; JHS downloadConf; getJobAttempts; AMWebServices live conf; ShuffleHandler mapId/MAC; commitBlockSynchronization; reportBadBlocks.

---

## Verdict

**1 NEW HIGH** finding with a complete authenticated-user → impact chain on shipped defaults.

---

## Finding

### HIGH — YARN/MapReduce LocalResource / DistributedCache symlink destination allows `../` escape from container workdir (default DCE → yarn)

**Severity:** HIGH  
**Primary files:**
- `hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-nodemanager/src/main/java/org/apache/hadoop/yarn/server/nodemanager/containermanager/launcher/ContainerLaunch.java`
- `hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-nodemanager/src/main/java/org/apache/hadoop/yarn/server/nodemanager/ContainerExecutor.java`
- `hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-common/src/main/java/org/apache/hadoop/mapreduce/v2/util/LocalResourceBuilder.java`
- Also: `ContainerImpl.ResourceLocalizedWhileRunningTransition`, `ContainerManagerImpl` (no link-name validation)

**Description:**  
NodeManager creates per-resource symlinks in the container working directory from application-supplied link names. Validation only rejects **absolute** destinations; **relative paths containing `..` are accepted**. The launch script then runs `ln -sf -- <localized> "<dst>"` (and may `mkdir -p` parents) with that relative destination. Under the shipped default `DefaultContainerExecutor`, the script runs as the **yarn** OS user, so the symlink (and parent mkdir) can escape the container workdir into sibling application dirs, other users’ `usercache`, and `nmPrivate` under the same NM local-dir root.

MapReduce DistributedCache URI fragments are copied into LocalResource map keys with the same absolute-only check (`LocalResourceBuilder`), so a normal MR submitter can trigger the bug without a custom AM. Unmanaged / custom AMs can set LocalResource keys directly; `ContainerManagerImpl` only null-checks resource URL/type/visibility.

**Evidence:**

```1212:1222:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-nodemanager/src/main/java/org/apache/hadoop/yarn/server/nodemanager/containermanager/launcher/ContainerLaunch.java
    public final void symlink(Path src, Path dst) throws IOException {
      if (!src.isAbsolute()) {
        throw new IOException("Source must be absolute");
      }
      if (dst.isAbsolute()) {
        throw new IOException("Destination must be relative");
      }
      if (dst.toUri().getPath().indexOf('/') != -1) {
        mkdir(dst.getParent());
      }
      link(src, dst);
    }
```

```1406:1408:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-nodemanager/src/main/java/org/apache/hadoop/yarn/server/nodemanager/containermanager/launcher/ContainerLaunch.java
    protected void link(Path src, Path dst) throws IOException {
      line("ln -sf -- \"", src.toUri().getPath(), "\" \"", dst.toString(), "\"");
    }
```

```875:890:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-nodemanager/src/main/java/org/apache/hadoop/yarn/server/nodemanager/ContainerExecutor.java
  private Map<Path, Path> resolveSymLinks(Map<Path,
      List<String>> resources, String user) {
    ...
          symLinks.put(resourceEntry.getKey(), new Path(linkName));
```

```118:132:hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-common/src/main/java/org/apache/hadoop/mapreduce/v2/util/LocalResourceBuilder.java
        if (linkName == null) {
          linkName = u.getFragment();
          if (linkName != null) {
            Path linkPath = new Path(linkName);
            if (linkPath.isAbsolute()) {
              throw new IllegalArgumentException("Resource name must be "
                  + "relative");
            }
            linkName = linkPath.toUri().getPath();
          }
        }
```

```1068:1069:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-common/src/main/resources/yarn-default.xml
    <name>yarn.nodemanager.container-executor.class</name>
    <value>org.apache.hadoop.yarn.server.nodemanager.DefaultContainerExecutor</value>
```

While-running localization uses `new Path(container.workDir, link)` then `ContainerExecutor.symLink` and **skips** the relative-only Shell check entirely (`ContainerImpl` ~1422–1429), so the same `../` link names resolve outside the workdir via `URI.normalize()`.

**Attack path (shipped defaults, DCE):**

1. Authenticate to YARN as any normal cluster user (Kerberos or simple).
2. Stage a payload file on HDFS readable by the job.
3. Submit a MapReduce job with DistributedCache URI fragment traversal, e.g.  
   `hdfs://<nn>/user/attacker/payload#../../../../nmPrivate/pwned`  
   (or a custom AM CLC LocalResource key `../../../../usercache/<victim>/...`).
4. NM localizes the payload, then writes launch script lines roughly:  
   `mkdir -p ../../../../nmPrivate`  
   `ln -sf -- "<localized-payload>" "../../../../nmPrivate/pwned"`  
   executed as **yarn** from  
   `$local-dirs/usercache/<user>/appcache/<appId>/<containerId>/`.
5. Four `..` components reach the NM local-dir root; attacker can plant/replace symlinks under `nmPrivate/` or `usercache/<other-user>/` (both yarn-owned under DCE). `ln -sf` replaces an existing file with a symlink to attacker content (token files, launch scripts, localized resources of other apps).

**Why existing controls fail:**
- Absolute-path rejection does not constrain relative traversal.
- No canonicalization / “must stay under workdir” check before `ln`/`mkdir`.
- `ContainerManagerImpl` does not validate LocalResource map keys for `..`.
- Default executor is DCE (all containers share the yarn UID), so escape is cross-application / cross-submitter, not same-user only.
- LinuxContainerExecutor reduces cross-UID impact but still breaks per-container isolation within the submitter’s tree.

**Remediation:**
- Reject LocalResource / DistributedCache link names whose path has a `..` element (and preferably require a single path segment).
- After resolving `workdir + link`, require `canonical(link).startsWith(canonical(workdir) + sep)`.
- Apply the same check in `ContainerManagerImpl.startContainer`, `ContainerLaunch.Shell.symlink`, and `ResourceLocalizedWhileRunningTransition`.
- Prefer LCE in production; do not treat DCE as a security boundary.

**Works on shipped defaults:** Yes (`DefaultContainerExecutor`).

---

## Surfaces checked (no NEW MEDIUM+ beyond the finding above)

| Area | Result |
|------|--------|
| **S3A** | URI login warn-only; endpoint/STS/proxy/signer from conf; AssumedRole STS conf-only signing-oracle without raw key exfil; PendingSet JSON. No new remote chain. |
| **WASB / ABFS / ADL** | Keys/SAS/OAuth/refresh URLs from conf; `ShellDecryptionKeyProvider` argv-array (admin script). Job-conf override under DCE ≡ intentional task RCE class. |
| **Aliyun / Swift / Kafka** | Conf-bound endpoints/creds; KafkaSink metrics bootstrap only. |
| **Streaming** | `StreamXmlRecordReader` is tag delimiter scanner (not XML parser → no XXE). `PipeMapRed` ProcessBuilder argv = submitter task exec. |
| **DistCp remaining** | Filters client-local; sync `Path(target,diff)` cannot `..`-escape HDFS `isValidName`; identity already excluded. |
| **archives / gridmix / rumen / sls / datajoin / extras / fs2img** | Offline/operator tools or already-reported HAR `partName`. |
| **ResourceEstimator remaining** | Unauth POST LFI already excluded; DELETE/GET are unauth store ops (DoS/recon ≤ bar beside LFI). |
| **Shell / Groups / LDAP** | `bashQuote` on groups; LDAP user filter uses `{0}`; hierarchy DN concat needs LDAP write. |
| **ProxyUsers / DT / RPC SASL** | TOKEN cannot doAs; renew password+renewer; cancel owner/renewer; no new IDOR. |
| **HttpServer2 / JMX / Stack** | `/stacks`/`/jmx` instrumentation (`requires.admin=false`) read-only; `/conf`/`/logs`/`/logLevel` excluded. `metaSave` `..` write is superuser-gated (prior near-miss). |
| **CredProvider / JCEKS / UGI.doAs / SSLFactory** | Provider path admin; SSL ALLOW_ALL conf-only; no new remote chain. |
| **JobSubmitter / pipes / uber / speculative / shuffle remaining** | Token JSON client-local; pipes = submitter exec; shuffle mapId/MAC excluded. |
| **RBF / Router REST** | add/update self-owner + safemode + HTTP Pseudo excluded. `getMountTableEntries` empty `srcPath` skips per-entry READ filter (topology leak for mode `700` entries) — recon ≤ MEDIUM bar beside already-reported mount write bypass. `getDisabledNameservices` ungated — recon only. |
| **WebHDFS remaining** | Redirects to cluster DNs; `namenoderpcaddress` SSRF / `user.name` excluded. |
| **NN ClientProtocol remaining** | Lease-gated pipeline/UC ops; admin ops superuser; `commitBlockSynchronization` / `reportBadBlocks` excluded. |

---

## Near-misses (not filed)

- RBF `getMountTableEntries` with null/empty path returns all cached mounts without READ ACL filtering (default mode `755` already world-readable; impact mainly non-default `700` entries).
- `metaSave(filename)` absolute/`..` write under `hadoop.log.dir` — superuser only; tied to simple-auth superuser spoof class already covered.
- JobEndNotifier blind SSRF — task-equivalent egress.
- ResourceEstimator unauth DELETE — DoS of in-memory store only once LFI is excluded.
