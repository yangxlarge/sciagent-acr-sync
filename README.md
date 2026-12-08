# SciAgent 免费阿里云上海 ACR 个人版 + GitHub Actions 百兆级镜像同步套件

本套件用于把 A/B 档 5 大高难科学 SWE 题池的官方 Docker Hub 镜像，通过 **零费用海外 GitHub Actions (`crane copy` 流式直传，不解压不占盘)** 搬运到你的 **免费阿里云上海 ACR 个人版**（实例 `crpi-me4h0ledv7sgyo29`，公网 `crpi-me4h0ledv7sgyo29.cn-shanghai.personal.cr.aliyuncs.com`），再由 `dsw1` 走上海 VPC 内网 **`crpi-me4h0ledv7sgyo29-vpc.cn-shanghai.personal.cr.aliyuncs.com`**（实测延迟 21 ms，免费内网带宽）高速拉入本地去重 `oci_store/`。

## 套件文件清单
- `sciagent_top300_hard_science_balanced.jsonl`：去偏科精选 **Top 300 HARD 净科学题**（严格零泄漏，均匀覆盖全部 60+ 科学仓；索引 0–4 固定为 5 池冒烟目标）
- `sciagent_top300_sync_manifest.tsv`：Top 300 同步映射表（仅占 **5 个** ACR 仓库名：`sciagent-swerebenchv2 / scaleswe / swerebenchv1 / r2egym / swegym`，远低于个人版 300 仓库限额）
- `sciagent_all_hard_sync_manifest.tsv`：全量 3,235 道 HARD 净科学题同步映射表（扩量时直接切换）
- `sync_sciagent_images.yml`：GitHub Actions 工作流（支持分批 `start_idx` / `batch_size`、已同步自动跳过）
- `sciagent_pull_from_acr.py`：`dsw1` 侧内网拉取脚本（拉入后自动映射回原始 `docker.io/...` 键，所有验证/自推脚本零改动复用）

---

## 5 分钟上手步骤

### 第 1 步：免费开通阿里云上海 ACR 个人版（约 1 分钟）
1. 打开 [阿里云容器镜像服务（上海）](https://cr.console.aliyun.com/cn-shanghai) → 开通免费 **个人版实例**。
2. 在「访问凭证」设置固定登录密码，记下你的登录用户名（`ACR_USERNAME`）和固定密码（`ACR_PASSWORD`）。
3. 在「命名空间」新建 1 个命名空间（如 `sciagent-rollout`，记为 `ACR_NAMESPACE`），推荐将默认仓库类型设为 **私有**（并开启自动创建仓库）。

### 第 2 步：在 GitHub 建一个空仓库（私有即可）放同步工作流（约 2 分钟）
1. 在 GitHub 新建一个私有仓库（例如 `sciagent-acr-sync`）。
2. 将以下两个文件提交进去：
   - `.github/workflows/sync_sciagent_images.yml`（即本目录的 `sync_sciagent_images.yml`）
   - `sciagent_top300_sync_manifest.tsv`（扩量时也可一并放 `sciagent_all_hard_sync_manifest.tsv`）
3. 在仓库 `Settings → Secrets and variables → Actions` 新增 3 个 Secret：
   - `ACR_USERNAME`：阿里云 ACR 用户名
   - `ACR_PASSWORD`：阿里云 ACR 固定密码
   - `ACR_NAMESPACE`：你建的上海命名空间名称
   - *(可选，但批量 >50 镜像推荐)*：`DOCKERHUB_USERNAME` 和 `DOCKERHUB_TOKEN`（免费 Docker Hub 账号即可，可将匿名每 6 小时 100 次 pull 上限翻倍到 200 次）。

### 第 3 步：点击运行同步 1 批镜像（例如 0..49 共 50 个）
1. 打开仓库 `Actions → Sync SciAgent Docker Images to Aliyun ACR (Shanghai) → Run workflow`。
2. 填入 `start_idx=0`、`batch_size=50`、`acr_region=cn-shanghai`，点击运行（海外 Runner 约 5–10 分钟流式同步完 50 个镜像）。

### 第 4 步：在 `dsw1` 上走 VPC 内网高速拉回 `oci_store/`（约 2–3 分钟）
```bash
export SCIAGENT_DOCKER_USER='<你的 ACR_USERNAME>'
export SCIAGENT_DOCKER_PASS='<你的 ACR_PASSWORD>'
PY=/mnt/workspace/yangxiaomeng/Code/Science-Agent/data/trajectories_ext/sciagent_self_rollout_envs/.venv/bin/python

"$PY" /mnt/workspace/yangxiaomeng/Code/Science-Agent/data/trajectories_ext/sciagent_self_rollout_envs/acr_sync_kit/sciagent_pull_from_acr.py \
  --namespace '<你的 ACR_NAMESPACE>' --start 0 --limit 50 --workers 6
```
> 提示：每拉完 50–100 个镜像并在 `dsw1` 校验落盘后，可在阿里云 ACR 个人版控制台删掉已落盘的旧 Tag 释放云端空间，再继续同步下一批（`start_idx=50, 100, 150...`），全程 0 费用且 `dsw1` 本地 `oci_store/` 自动按 SHA-256 跨镜像层去重。
