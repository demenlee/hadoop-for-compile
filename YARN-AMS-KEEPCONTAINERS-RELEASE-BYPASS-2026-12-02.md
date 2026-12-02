# YARN AMS allocate release ownership bypass (2026-12-02)

**Repo:** Apache Hadoop **3.1.3** (`hadoop-for-compile`)  
**Verdict:** **1 NEW HIGH** with complete cross-tenant attack chain  
**Also checked:** CMP remaining (besides signal), AMS ResourceRequest/node-label, reservations ACL, node attributes (not in 3.1.3 scheduling), Timeline/SCM/AMRMProxy/Hs/AHS/Fed/NM/LCE remnants — no additional NEW MEDIUM+

**Excluded (not re-reported):** CVE-2021-33036; WebAppProxy SSRF; ResourceMappings OIS; Timeline simple HTTP; ATSv2 collector; NM log IDOR + log.type; Federation ZK ACL; Registry DNS; AMRMProxy tokens; ClientAM stop/flex; SCM uploader; Docker host-net; archive-logs; ShuffleHandler mapId; AMWebServices live conf; shuffle MAC; RM VIEW_APP when acl=false; /conf /logs /logLevel; ZKConfigurationStore OIS; FairScheduler XXE; LocalizationProtocol localPath; NM REST VIEW_APP skip; HttpProbe SSRF; app-activities VIEW_APP skip; CMP signalToContainer; yarn.admin.acl=*; ResourceTracker registerNodeManager; SharedCache SecretManager=null; FileUtil.unTar/zip slip; HistoryFileManager forgery; JHS downloadConf; getJobAttempts.

---

## NEW HIGH — AMS skips container-release ownership check when `keepContainersAcrossApplicationAttempts=true`

### Severity
**HIGH**

### Location
- `hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-resourcemanager/src/main/java/org/apache/hadoop/yarn/server/resourcemanager/DefaultAMSProcessor.java` (allocate)
- `hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-resourcemanager/src/main/java/org/apache/hadoop/yarn/server/resourcemanager/RMServerUtils.java` (`validateContainerReleaseRequest`)
- `hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-resourcemanager/src/main/java/org/apache/hadoop/yarn/server/resourcemanager/scheduler/AbstractYarnScheduler.java` (`releaseContainers`)

### Title
ApplicationMaster `allocate` release list can kill other tenants' containers when work-preserving AM restart flag is set

### Description
YARN-948 added `RMServerUtils.validateContainerReleaseRequest` so an AM cannot put foreign `ContainerId`s on the allocate release list. For work-preserving AM restart, `DefaultAMSProcessor.allocate` **skips that validation entirely** whenever the submitter set `ApplicationSubmissionContext.keepContainersAcrossApplicationAttempts=true`.

The intent was to allow an AM to release containers from a **previous attempt of the same application**. The implementation instead disables all ownership checks, so any `ContainerId` (any application / attempt) is forwarded to `AbstractYarnScheduler.releaseContainers`, which looks up the live `RMContainer` cluster-wide via `getRMContainer(containerId)` and calls `completedContainer` → scheduler `completedContainerInternal` → NM kill/release.

Any authenticated YARN user can set the flag on submit (`@Public` API; DistributedShell / YARN Services do). No admin ACL is required. Works with Kerberos and `yarn.acl.enable=true` (AMRMToken still authenticates the caller; the missing check is application ownership of the released id).

Still present on current Apache Hadoop trunk `DefaultAMSProcessor` (same skip).

### Impact
Cross-tenant **availability**: any AM with the flag can release/kill arbitrary running containers cluster-wide after learning their ids (RM/NM entity lists, known `getAppAttempts`/`getNodeContainer` metadata leaks, or id enumeration). Same impact class as the pre-YARN-948 bug and CMP `signalToContainer` ownership skip.

### Attack path
1. Attacker submits a normal application with `keepContainersAcrossApplicationAttempts=true` (Kerberos user; queue SUBMIT ACL as usual).
2. AM registers and receives a valid AMRMToken.
3. Attacker obtains victim `ContainerId`s (RM apps/containers UI/REST, NM `/ws/v1/node/containers`, etc.).
4. Attacker calls `ApplicationMasterProtocol.allocate` with those ids in `releaseList` (empty asks OK).
5. Because the flag is true, `validateContainerReleaseRequest` is not called.
6. `CapacityScheduler`/`FairScheduler` `releaseContainers` completes the victim `RMContainer` and the NM stops the victim process.

### Evidence
```249:260:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-resourcemanager/src/main/java/org/apache/hadoop/yarn/server/resourcemanager/DefaultAMSProcessor.java
    // In the case of work-preserving AM restart, it's possible for the
    // AM to release containers from the earlier attempt.
    if (!app.getApplicationSubmissionContext()
        .getKeepContainersAcrossApplicationAttempts()) {
      try {
        RMServerUtils.validateContainerReleaseRequest(release, appAttemptId);
      } catch (InvalidContainerReleaseException e) {
        ...
      }
    }
```

```363:375:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-resourcemanager/src/main/java/org/apache/hadoop/yarn/server/resourcemanager/RMServerUtils.java
  public static void
      validateContainerReleaseRequest(List<ContainerId> containerReleaseList,
      ApplicationAttemptId appAttemptId)
      throws InvalidContainerReleaseException {
    for (ContainerId cId : containerReleaseList) {
      if (!appAttemptId.equals(cId.getApplicationAttemptId())) {
        throw new InvalidContainerReleaseException(...);
      }
    }
  }
```

```745:766:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-resourcemanager/src/main/java/org/apache/hadoop/yarn/server/resourcemanager/scheduler/AbstractYarnScheduler.java
  protected void releaseContainers(List<ContainerId> containers,
      SchedulerApplicationAttempt attempt) {
    for (ContainerId containerId : containers) {
      RMContainer rmContainer = getRMContainer(containerId);
      ...
      completedContainer(rmContainer,
        SchedulerUtils.createAbnormalContainerStatus(containerId,
          SchedulerUtils.RELEASED_CONTAINER), RMContainerEventType.RELEASED);
    }
  }
```

```394:414:hadoop-yarn-project/hadoop-yarn/hadoop-yarn-api/src/main/java/org/apache/hadoop/yarn/api/records/ApplicationSubmissionContext.java
  // @Public setter — any submitter may enable the flag
  public abstract void setKeepContainersAcrossApplicationAttempts(
      boolean keepContainers);
```

Contrast: `validateContainerReleaseRequest` always enforces attempt-id match when the flag is false; with the flag true there is **no** ApplicationId check either.

### Remediation
Never skip ownership validation. When `keepContainersAcrossApplicationAttempts` is true, still require `containerId.getApplicationAttemptId().getApplicationId()` equals the caller's `ApplicationId` (allow only prior attempts of the **same** app). Optionally also verify the container is in the scheduler attempt's transferred/live set. Apply the same rule in any AMS interceptor chain.

---

## Other surfaces (this pass) — no additional NEW MEDIUM+

| Surface | Result |
|---|---|
| CMP increase/update/localize/reInit/rollback/commit/status/stop | NMToken↔app ownership OK; only `signalToContainer` gap (excluded). |
| AMS ResourceRequest node labels / capability | `SchedulerUtils.validateResourceRequest` + queue accessible labels. |
| AMS updateContainers (promote/demote/resize) foreign ids | No attempt check in split, but pull/swap uses attempt-local `getRMContainer` → no durable cross-app apply. |
| Reservations REST/RPC | `checkReservationACLs` + creator-or-ADMINISTER path. |
| Node attributes | No NM-reported attribute scheduling path in 3.1.3 beyond labels. |
| Timeline v1 putEntities/domain | Domain ACL + owner checks when ACLs on. |
| SharedCache client beyond SecretManager=null | Feature-off / known unauth class. |
| AMRMProxy FederationInterceptor | Beyond registry tokens (excluded). |
| HsWebServices remaining | getJobAttempts/downloadConf excluded; getJobs metadata-only. |
| AHS / Federation Router / NM web / LCE mount-cgroup | Negative or already excluded. |
