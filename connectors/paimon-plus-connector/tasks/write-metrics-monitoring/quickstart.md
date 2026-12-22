# Quickstart & Validation Guide: Paimon Write Metrics Monitoring (V1.7)

> **Feature**: `write-metrics-monitoring`
> **Source Spec**: [`SPEC-paimon-write-metrics-monitoring.md`](../../src/doc/specs/SPEC-paimon-write-metrics-monitoring.md)（V1.7）
> **Contracts**: [`contracts/metrics-spi.md`](contracts/metrics-spi.md) · **Data Model**: [`data-model.md`](data-model.md) · **Plan**: [`plan.md`](plan.md)

本指南提供兼容父 POM `maven-surefire-plugin:2.22.1`、免疫 Python `-O` 优化模式且防假绿的构建、定向验证、全套 27 项强制反例（M01–M27）、既有 DDL/STOP/Compaction 回归及干净 `develop` 基线双向依赖差异校验步骤。

---

## 1. Environment Prerequisites & Surefire 2.22.1 Verified Test Harness

```bash
set -euo pipefail
export JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home
MVN=/Users/conradjam/software/apache-maven-3.9.16/bin/mvn

"$JAVA_HOME/bin/java" -version
"$MVN" -version | head -n 4
```

### 1.1 Surefire 2.22.1 唯一 `reportNameSuffix` 校验函数（兼容父 POM 2.22.1，杜绝历史 XML、全 skipped、子串误匹配）
父 POM `connectors/pom.xml:279–283` 固定 `maven-surefire-plugin:2.22.1`（其插件描述符支持 `${surefire.reportNameSuffix}`，不支持 `${surefire.reportsDirectory}`；`StatelessXmlReporter` / `WrappedReportEntry#getReportName(String)` 生成 `TEST-{fqn}-{suffix}.xml` 与 `testsuite/@name="{fqn}({suffix})"`）。每轮运行生成随机唯一 `run_suffix`，显式校验 Maven 退出码为 `0`、本轮专属 XML 存在、`testsuite/@name == f"{fqn}({run_suffix})"`、`executed = tests - skipped > 0`、`skipped == 0`、`failures == 0`、`errors == 0`（不使用 `assert`，并在结束时清理本轮后缀产物）：

```bash
run_verified_tests() {
  local test_selector="$1"
  shift
  local report_dir="connectors/paimon-plus-connector/target/surefire-reports"
  local run_suffix
  run_suffix=$(python3 -c 'import uuid; print("run-" + uuid.uuid4().hex[:12])')
  local rc=0

  if ! "$MVN" -o -B -pl connectors/paimon-plus-connector -am -DskipTests=false \
    -Dtest="$test_selector" \
    -Dsurefire.reportNameSuffix="$run_suffix" \
    -Dsurefire.failIfNoSpecifiedTests=false -DfailIfNoTests=false test; then
    rm -f "${report_dir}"/*"${run_suffix}"* 2>/dev/null || true
    return 1
  fi

  python3 - "$report_dir" "$run_suffix" "$@" <<'PY' || rc=$?
import os, sys, xml.etree.ElementTree as ET
report_dir, run_suffix = sys.argv[1], sys.argv[2]
fqns = sys.argv[3:]
if not fqns:
    sys.exit("SUREFIRE VERIFY FAILED: empty expected class list")
problems = []
for fqn in fqns:
    path = os.path.join(report_dir, f"TEST-{fqn}-{run_suffix}.xml")
    if not os.path.isfile(path):
        problems.append(f"{fqn}: missing run-specific report {path}")
        continue
    root = ET.parse(path).getroot()
    expected_suite = f"{fqn}({run_suffix})"
    suite_name = root.attrib.get("name", "")
    if suite_name != expected_suite:
        problems.append(f"{fqn}: suite name mismatch (got={suite_name!r}, expected={expected_suite!r})")
        continue
    tests = int(root.attrib.get("tests", "0"))
    skipped = int(root.attrib.get("skipped", "0"))
    failures = int(root.attrib.get("failures", "0"))
    errors = int(root.attrib.get("errors", "0"))
    executed = tests - skipped
    if executed <= 0 or skipped > 0 or failures > 0 or errors > 0:
        problems.append(
            f"{fqn}: tests={tests}, executed={executed}, skipped={skipped}, failures={failures}, errors={errors}"
        )
if problems:
    print("SUREFIRE VERIFY FAILED:\n  " + "\n  ".join(problems))
    sys.exit(1)
print(f"SUREFIRE VERIFY PASSED ({len(fqns)} suites for suffix={run_suffix}, 0 stale/skipped/failed)")
PY
  rm -f "${report_dir}"/*"${run_suffix}"* 2>/dev/null || true
  return "$rc"
}
```

---

## 2. Targeted Verification Scenarios

### Scenario 1: 配置加载链与 `spec.json` 契约（Phase 1）
```bash
run_verified_tests 'PaimonMetricsConfigTest' \
  io.tapdata.connector.paimon.metrics.PaimonMetricsConfigTest
```

### Scenario 2: 基础原语、双模直方图、异步分发与 Registry 单测（Phase 2 / Checkpoint A：覆盖 `M05`, `M17`, `M22`, `M23`, `M24` 单元部分）
```bash
run_verified_tests 'PaimonDualHistogramTest,PaimonMetricsRegistryUnitTest,LogMetricsSinkTest,PaimonMetricsDispatcherTest' \
  io.tapdata.connector.paimon.metrics.PaimonDualHistogramTest \
  io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryUnitTest \
  io.tapdata.connector.paimon.metrics.LogMetricsSinkTest \
  io.tapdata.connector.paimon.metrics.PaimonMetricsDispatcherTest
```

### Scenario 3: US1–US4 核心场景与生命周期测试（Checkpoint B–D：覆盖 `M01–M04`, `M08–M13`, `M15–M16`, `M19–M20`, `M25–M27`）
```bash
run_verified_tests 'PaimonMetricsRegistryTest,PaimonWriteHeartbeatTest,CommitMetricsPolicyTest,CompactionMetricsPolicyTest,AlertMetricsPolicyTest,PaimonMetricsLifecycleTest' \
  io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest \
  io.tapdata.connector.paimon.metrics.PaimonWriteHeartbeatTest \
  io.tapdata.connector.paimon.metrics.CommitMetricsPolicyTest \
  io.tapdata.connector.paimon.metrics.CompactionMetricsPolicyTest \
  io.tapdata.connector.paimon.metrics.AlertMetricsPolicyTest \
  io.tapdata.connector.paimon.metrics.PaimonMetricsLifecycleTest
```

### Scenario 4: 全量 M01–M27 验收、6 类表形态、全通道故障/STOP/DDL 回归与开销基准（Checkpoint E：22 个测试套件）
```bash
run_verified_tests \
  'PaimonMetricsConfigTest,PaimonDualHistogramTest,PaimonMetricsRegistryUnitTest,LogMetricsSinkTest,PaimonMetricsDispatcherTest,PaimonMetricsRegistryTest,PaimonWriteHeartbeatTest,CommitMetricsPolicyTest,CompactionMetricsPolicyTest,AlertMetricsPolicyTest,PaimonMetricsLifecycleTest,PaimonMetricsBucketModeIntegrationTest,PaimonMetricsIsolationTest,PaimonMetricsOverheadBenchmarkTest,PaimonCompactionExecutorTest,PaimonFinalCompactionTest,PaimonBoundedStopTest,PaimonRetainedRecoveryTest,PaimonConstructionRecoveryIntegrationTest,PaimonTableWriteContextFactoryTest,PaimonServiceDdlCompactionFailureTest,PaimonServiceTableDdlCacheInvalidationTest' \
  io.tapdata.connector.paimon.metrics.PaimonMetricsConfigTest \
  io.tapdata.connector.paimon.metrics.PaimonDualHistogramTest \
  io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryUnitTest \
  io.tapdata.connector.paimon.metrics.LogMetricsSinkTest \
  io.tapdata.connector.paimon.metrics.PaimonMetricsDispatcherTest \
  io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest \
  io.tapdata.connector.paimon.metrics.PaimonWriteHeartbeatTest \
  io.tapdata.connector.paimon.metrics.CommitMetricsPolicyTest \
  io.tapdata.connector.paimon.metrics.CompactionMetricsPolicyTest \
  io.tapdata.connector.paimon.metrics.AlertMetricsPolicyTest \
  io.tapdata.connector.paimon.metrics.PaimonMetricsLifecycleTest \
  io.tapdata.connector.paimon.metrics.PaimonMetricsBucketModeIntegrationTest \
  io.tapdata.connector.paimon.metrics.PaimonMetricsIsolationTest \
  io.tapdata.connector.paimon.metrics.PaimonMetricsOverheadBenchmarkTest \
  io.tapdata.connector.paimon.write.PaimonCompactionExecutorTest \
  io.tapdata.connector.paimon.write.PaimonFinalCompactionTest \
  io.tapdata.connector.paimon.service.PaimonBoundedStopTest \
  io.tapdata.connector.paimon.service.PaimonRetainedRecoveryTest \
  io.tapdata.connector.paimon.service.PaimonConstructionRecoveryIntegrationTest \
  io.tapdata.connector.paimon.write.PaimonTableWriteContextFactoryTest \
  io.tapdata.connector.paimon.service.PaimonServiceDdlCompactionFailureTest \
  io.tapdata.connector.paimon.service.PaimonServiceTableDdlCacheInvalidationTest
```

---

## 3. Full Module Regression, Exact Shade Jar & Baseline Compile-Dependency Diff

### 3.1 清理构建并执行模块全量回归
```bash
"$MVN" -o -B -pl connectors/paimon-plus-connector -am clean package -DskipTests=false
```
实测总测试数、失败、错误、跳过以本次构建输出为准并回填至 SPEC。

### 3.2 精确校验唯一 Shade Fat Jar（禁用 `assert`，免疫 `python3 -O`）
```bash
python3 - <<'PY'
import glob, re, sys, zipfile
def fail(msg):
    print(f"SHADE VERIFY FAILED: {msg}", file=sys.stderr)
    sys.exit(1)

jars = [
    p for p in glob.glob("connectors/paimon-plus-connector/target/paimon-plus-connector-v*.jar")
    if not p.endswith("-sources.jar") and not p.endswith("-tests.jar")
]
if len(jars) != 1:
    fail(f"Expected exactly 1 shade jar, found {len(jars)}: {jars}")
jar_path = jars[0]
with zipfile.ZipFile(jar_path, "r") as zf:
    names = zf.namelist()
forbidden = [n for n in names if re.match(r"^(io/prometheus|org/prometheus|io/micrometer|io/opentelemetry)/", n)]
slf4j = [n for n in names if n.startswith("org/slf4j/")]
metrics_classes = [n for n in names if n.startswith("io/tapdata/connector/paimon/metrics/") and n.endswith(".class")]
if forbidden:
    fail(f"Forbidden third-party metrics SDK entries: {forbidden[:10]}")
if slf4j:
    fail(f"SLF4J classes must stay excluded by shade filter: {slf4j[:10]}")
if not metrics_classes:
    fail("Connector metrics classes missing from shade jar")
print(f"SHADE OK: {jar_path} ({len(metrics_classes)} metrics classes, 0 forbidden SDK, 0 org/slf4j)")
PY
```

### 3.3 干净 `develop` 临时 Worktree 双向编译依赖全量比对（无 `assert`、防截断、防篡改基线、防 POM 变更）
直接从本地 `develop` 提交创建临时只读 detached `git worktree` 现场生成权威基线编译依赖树（彻底杜绝人工传入错误/含新增依赖的基线文件），强制校验两次 Maven 退出码为 `0`、双向集合完全一致（`curr == base`，防止截断至根节点假绿）、至少包含 `paimon-core`、全仓 `*pom.xml` 相对 `develop` 零变更与零未追踪改动，且全程使用显式 `sys.exit(1)`（免疫 `python3 -O`）：

```bash
set -euo pipefail
CURR_TREE=$(mktemp "${TMPDIR:-/tmp}/paimon-curr-deps.XXXXXX")
BASE_TREE=$(mktemp "${TMPDIR:-/tmp}/paimon-base-deps.XXXXXX")
BASE_WT=$(mktemp -d "${TMPDIR:-/tmp}/paimon-develop-wt.XXXXXX")
cleanup() {
  git worktree remove --force "$BASE_WT" 2>/dev/null || rm -rf "$BASE_WT"
  rm -f "$CURR_TREE" "$BASE_TREE"
}
trap cleanup EXIT

DEVELOP_SHA=$(git rev-parse --verify develop)
git worktree add --detach --quiet "$BASE_WT" "$DEVELOP_SHA"

# 1. 在干净 develop 基线生成权威编译依赖树（失败立即中止）
(cd "$BASE_WT" && "$MVN" -o -B -pl connectors/paimon-plus-connector dependency:tree -Dscope=compile -DoutputFile="$BASE_TREE")
# 2. 在当前工作区生成编译依赖树（失败立即中止）
"$MVN" -o -B -pl connectors/paimon-plus-connector dependency:tree -Dscope=compile -DoutputFile="$CURR_TREE"

python3 - "$CURR_TREE" "$BASE_TREE" "$DEVELOP_SHA" <<'PY'
import hashlib, re, subprocess, sys
curr_path, base_path, develop_sha = sys.argv[1], sys.argv[2], sys.argv[3]

def fail(msg):
    print(f"DEPENDENCY VERIFY FAILED: {msg}", file=sys.stderr)
    sys.exit(1)

def parse_artifacts(path, label):
    text = open(path, encoding="utf-8").read()
    lines = [l for l in text.splitlines() if l.strip()]
    if not lines:
        fail(f"{label}: empty dependency tree output")
    root_line = lines[0].strip()
    if not re.match(r"^io\.tapdata:paimon-plus-connector:[^:\s]+:[^:\s]+$", root_line):
        fail(f"{label}: invalid module root coordinate: {root_line!r}")
    arts = {root_line}
    # 精确匹配 Maven dependency:tree 树形前缀（保留 -foo 等合法 groupId 前导 '-'）
    tree_prefix_re = re.compile(r"^(?:(?:\|  |   ))*(?:\+- |\\- )(.+)$")
    valid_scopes = {"compile", "provided", "runtime", "test", "system", "import"}
    for lineno, raw in enumerate(lines[1:], 2):
        m_tree = tree_prefix_re.match(raw)
        if not m_tree:
            fail(f"{label}: unrecognized dependency tree prefix at line {lineno}: {raw!r}")
        coord_raw = m_tree.group(1).strip()
        optional_suffix = ""
        if coord_raw.endswith(" (optional)"):
            optional_suffix = " (optional)"
            coord_body = coord_raw[:-len(" (optional)")]
        else:
            coord_body = coord_raw
        parts = coord_body.split(":")
        if len(parts) not in (5, 6) or any((not p or any(ch.isspace() for ch in p)) for p in parts):
            fail(f"{label}: invalid Maven coordinate at line {lineno}: {raw!r}")
        scope = parts[-1]
        if scope not in valid_scopes:
            fail(f"{label}: invalid Maven scope {scope!r} at line {lineno}: {raw!r}")
        arts.add(coord_body + optional_suffix)
    if len(arts) < 2 or not any(a.startswith("org.apache.paimon:paimon-core:") for a in arts):
        fail(f"{label}: truncated or invalid dependency tree (count={len(arts)})")
    digest = hashlib.sha256("\n".join(sorted(arts)).encode("utf-8")).hexdigest()[:12]
    return arts, digest

curr, curr_sha = parse_artifacts(curr_path, "current")
base, base_sha = parse_artifacts(base_path, "develop-baseline")

forbidden = sorted(a for a in curr if re.search(r"(prometheus|micrometer|opentelemetry)", a, re.I))
if forbidden:
    fail(f"Forbidden SDK artifacts present: {forbidden}")

# 校验全仓所有 pom.xml（含父 POM 与模块 POM，含工作区/暂存区/已提交改动）相对 develop 零变更
pom_diff = subprocess.check_output(["git", "diff", develop_sha, "--", "*pom.xml"], text=True)
if pom_diff.strip():
    fail(f"V1 must not modify any pom.xml vs develop ({develop_sha[:10]}):\n{pom_diff}")
pom_untracked = subprocess.check_output(["git", "status", "--porcelain", "--", "*pom.xml"], text=True)
if pom_untracked.strip():
    fail(f"Untracked or dirty pom.xml detected:\n{pom_untracked}")

added = sorted(curr - base)
removed = sorted(base - curr)
if added or removed:
    fail(f"Compile dependency drift vs develop ({develop_sha[:10]}): added={added}, removed={removed}")

print(f"COMPILE DEPENDENCY DIFF OK (develop={develop_sha[:10]}, count={len(curr)}, sha256={curr_sha} == {base_sha}, 0 drift)")
PY
```
