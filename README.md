# OpenStack 跨云 RBD BFV 迁移

## 功能

在目标 OpenStack 云创建 BFV（Boot From Volume）VM：

1. 直接从源项目加载 VM 列表勾选（支持一次拉全量 + AZ/状态/规格/镜像/盘数/
   通配符多维筛选，见「批量迁移」），或通过高级入口解析 Excel
   （`vm_name`、`target_az` 必填；`target_image`、`target_flavor`、`mode`、
   `start_target`/`power_on`、`channel`、`target_network`、
   `target_volume_type`、`rate_limit_mb_s` 可选，模板可下载）；
2. 创建目标端口与数据卷，使用指定目标镜像创建 BFV VM；
3. 依次停止目标 VM 与源 VM；
4. 从源 Ceph 集群逐卷导出并导入到目标 BFV VM 的实际 RBD 卷；
5. 所有卷替换成功后按每台 VM 的「迁移后开机」开关决定是否启动目标 VM；
   单个 VM 失败不会影响批次内其他 VM；
6. 失败时不自动删除目标资源，任务状态保留已创建资源与错误原因。

「迁移后开机」逐 VM 生效（规划表里的复选框，或 Excel 的 `start_target` 列，
也支持工具条批量设置），**默认勾选 = 迁移完成后启动目标机**，与历史行为一致：

- `开机`（默认）：卷替换完成 → `os-start` → 等 `ACTIVE`；
- `不开机`：卷替换完成后目标机保持 `SHUTOFF`，需要时再手动开机。
  - RBD 直连通道的目标机在换卷期间本来就是关机状态，勾掉开关只是跳过
    `os-start`，不会多一次开关机动作；
  - 中转机通道由 Nova 建机时必然先开机（`create` 后即 `ACTIVE`），关掉
    开关会在建机完成后显式 `os-stop` 并等 `SHUTOFF`，因此目标机的系统盘
    会被真实引导一次。
  - 手动切换模式下「开始切换」仍然完成停源 → 末轮增量 → 换卷，但换卷后
    按该开关决定是否起机。

迁移模式为两个**相互独立**的功能项，逐 VM 选择：

- `全量拷贝`（默认）：一次性 `rbd export/import`，不创建快照；
- `增量预拷贝`（实验）：源 VM 运行期间分两阶段搬运，停机后只补最后一轮
  增量；增量参数（轮次/阈值/间隔/切换方式）在表单里配置。
  - 阶段一「基线全量」：先把**所有磁盘**各做一次 `rbd export/import` 全备，
    并在目标暂存卷上补建同名基线快照（`rbd import-diff` 的起点）；
  - 阶段二「增量同步」：按轮次**锁步**推进，每轮让每块盘各传一次
    `rbd export-diff/import-diff`，不做"单卷榨干 N 轮"。

  `切换方式` 支持两种：
  - `自动`：跑满 `delta_rounds` 轮或在增量小于阈值时收敛，自动停源 → 末轮
    增量 → 换入 → 起目标机；
  - `手动`：基线全备跑完**不自动做任何增量轮次**，该 VM 直接进入 `待切换`
    待命（源机照常运行）。用户在清单卡片上显式操作：
    - **同步一次**（`POST /api/jobs/<id>/vms/<name>/sync`）——只做一轮
      `export-diff/import-diff`，做完回到待命；点几次就几轮，
      `delta_rounds`/`delta_interval_seconds` 在手动模式下不生效；
    - **开始切换**（`POST /api/jobs/<id>/vms/<name>/cutover`）——停源 → 补齐
      最后一轮增量 → 换入 → 起目标机。
    因此停机窗口只取决于末轮增量大小，与等待时长无关，也不会在后台
    按间隔无脑堆快照。

模式在页面显式选择：配置区有作业级"迁移模式"下拉（全量拷贝 / 增量预拷贝），
清单卡片上可逐台覆盖。

作业详情页的 **调整参数重新提交** 会回放该作业提交时的向导参数（VM 清单、
目标 AZ/镜像/flavor、网络与卷映射、迁移模式、`start_target` 开关、通道与超时
等）。参数快照在提交时随表单一起落盘到 `uploads/job_params/<job_id>.json`，
所以刷新页面、换浏览器、甚至平台重启后都还能重新载入；口令类字段（
`*password` / `secret` / `token`）在写盘前就被剔除，重新载入后需要再次填写。
删除作业会一并删除该快照。

两条路径共用同一套生命周期逻辑，并共用布局对齐：建像参数
（`order`/`stripe_unit`/`stripe_count`/`features`）按源 RBD 对齐，换入前逐字段
校验，避免目标卷布局与源不一致导致迁移后业务无法启动。默认不自动降级；
两条路径不做运行中自动切换：增量失败只标记该 VM 失败并保留目标资源，要改走
全量请把该 VM 的模式改成"全量拷贝"后重新提交。

增量迁移会在源卷创建 `mig-<job_id>-<seq>` 临时快照，任务结束（成功或失败）
自动清理，服务启动与每个任务结束后回收孤儿快照；非 `mig-` 前缀的用户快照
不会被触碰。

中间快照的保留量是收敛的：源端每轮跑完只保留最新 2 条（`keep=2`，再早的
对后续 `export-diff` 已无意义），目标暂存卷只保留最新 1 条（`keep=1`，
`import-diff` 只需要"上一轮那个起始快照"）；不清的话每同步一轮都会在两端
各多堆一条快照，等间隔自动同步跑一夜就能堆出几十条。

迁移清单为每台 VM 独立选择目标 AZ、镜像、Flavor，以及每个源网卡对应的
目标网络/子网与目标 IP（留空自动分配/复用源 IP）；不再提供全局网络映射。
目标 AZ/镜像/Flavor 均来自目标环境真实数据（AZ 为下拉选择）。
Cinder 与 Nova 的可用区是两套命名空间：页面选的 AZ 只用于 Nova 建机，
所有云硬盘（数据盘、派生卷、中转机启动卷）统一落在 Cinder 的 `default-az`。
RBD 卷拷贝支持按单卷限速（MiB/s，0 不限），页面与日志实时显示进度百分比
和吞吐。

进度展示对全量与增量一致：每条卷都显示「阶段标签 · 百分比 · 速率」和进度条，
增量路径分三段上报——`基线全量`（按源卷容量）、`增量 i/N`（先对**本轮每块盘**
分别 `rbd diff` 预扫要传的字节数，再按该总量计算百分比）、`末轮增量`（停机后
补齐，同样预扫总量）。每段开始时百分比归零，避免拿一个小 diff 去比整卷容量而永远停在
0.x%；预扫失败时自动降级为按卷容量估算，不会中断迁移。

拷到 100% 之后仍有两段"看不见的尾巴"，现在都会报阶段名并**保持 100%**
而不是把进度条打回 0：`收尾：校验布局与基线快照`（全量/基线导入完成后的
`rbd info` + 补建 `mig-<job>-0` 基线快照）、`收尾：校验与换入`（末轮增量
后的布局校验与 `rename` 换入）。自动模式的轮次间隔同理，报
`等待下一轮（Ns）`——否则进度条会停在上一轮的 100% 干等，看起来像卡死。

中转机通道复用同一读法：`/api/jobs/<id>/relay` 的 `volumes[].progress_label`
把台账里的英文阶段（`copying`/`snapshotting`/…）翻成中文，作业详情的
「中转机通道」页签按 `VM / 卷 / 状态 / 进度 / 数据量` 成表，进度列直接复用
RBD 路径的 `progressBarHTML`（「百分比 · 速率」+ 进度条），阶段标签落成状态徽标，
字节数（已传/总量/跳过）单独成列；百分比只增不减（重试续传、总量被修正都不会
回退），轮询窗口过短时沿用上一次速率，避免高频轮询时数值抖动。

每台 VM 迁移了几块盘、成没成，三条通道（RBD 全量 / RBD 增量 / 中转机）都有：
作业详情的 **VM 列表**有一列「云盘」（形如 `3/4 · 失败 1 · 进行中 2`），
**「卷拷贝」页签**（只讲 RBD 路径，读 `vm.volumes`）与**「中转机通道」页签**
（读中转机的逐盘台账）各有一张按 VM 汇总的表
「云盘 / 完成 / 失败 / 进行中 / 合计容量」，下面再逐块列出源卷、目标卷、状态与
失败原因。增量的 `ready`（基像就绪、等切换）算「进行中」——它还没换入目标卷。

作业详情**VM 列表的勾选态存在页面状态里**：整页每 3 秒轮询重绘一次（进度、状态
要实时），只认 DOM 的话刚点完的「全选」几秒后就被重绘清空、表头却还停在"已勾选"。
现在勾选按 VM 名记在 `state.vmCheckedNames` 上，重绘后回填，表头复选框的
全选/半选状态也跟着勾选集合走，批量同步/切换不会因为一次轮询又变回不可用。

两个页签**按通道分流**，不互相串数据：中转机通道不写 `vm.volumes`，所以整机走
中转机时「卷拷贝」页签会隐藏两张 RBD 表并提示"逐盘明细见「中转机通道」页签"
（混合作业会在提示里给出走中转机的 VM 台数），避免"汇总有数、卷明细却是空的"；
反过来 **VM 列表的「进度」列与 VM 详情抽屉**对中转机作业改读 `relay_disks`
（与「中转机通道」页签同一份数据，含在途实时台账），不再恒为 `—`，抽屉里多一节
「中转机通道（逐盘）」；快照/派生/排队这些还没有字节流动的阶段显示阶段文案 + 「存储侧建盘，无数据面流量（已等待 …）」，等待时长以台账阶段起点 `phase_since` 计（见「中转机阶段语义与阶段等待时长」），避免 0 MiB/s 被读成卡死、长阶段被少报。

中转机的运行时在作业结束后会被回收（`/api/jobs/<id>/relay` 变成 `null`），
所以逐盘结果同时写进作业本身（`vm.relay_disks`，
`volume_id`/`target_volume_id`/`size`/`status`/`error`）：历史作业、平台重启后
都还能看到完成与失败的块数，不再依赖 7 天保留期的台账；作业结束后页签不会
再消失，只是实时字节进度换成留存的最终结果。

为避免多台 VM/多个数据盘并发时 cgroup OOM 杀掉某个 `rbd export/import`
（日志中 `rc=-9`），RBD 拷贝使用全服务共享的内存门控：限制同时运行的
拷贝对数，并在 Pod 内存接近水位时暂不放行新的拷贝；单个卷失败后自动重试
一次，重试会重新校验源/目标 RBD 并清理同名残留的 `-mig-stage` 暂存镜像；
失败/取消的卷还会由失败清理与启动 GC 兜底删除其暂存镜像（见「注意事项」）。

## 迁移方案

页面顶部显式选择方案，环境配置只呈现该方案必需的字段：

- `RBD 直连 · 全量`（默认）：需要源/目标 OpenStack 凭据、源/目标 Ceph conf
  与 pool、目标镜像，以及逐台 AZ/Flavor/网络规划；
- `RBD 直连 · 增量预拷贝`（实验）：在 RBD 全量之外增加增量轮次/阈值/间隔，
  并可选择 `自动` / `手动` 切换（手动模式点「开始切换」才停机）；
- `中转机 · 全量`：适用于 iSCSI/FC 商业集中式存储（源卷没有可寻址 RBD
  对象），不需要 Ceph conf；常驻池模式下作业表单填两侧中转机建机参数，
  首次提交即建池，之后的扩容/清理在「中转机资源」页完成（见下文）。

中转机通道的建机参数在向导第 ④ 步「中转机参数」里填；池建立之后作业表单
不再要求重填：点「载入两侧目录 / 检查常驻池」（或把节点模式切到「常驻」）会
调用 `/api/relay/catalog`，响应里的 `pools.source/target` 带回该云已有常驻池的
建机参数，前端据此按「可用区」预填镜像/flavor/网络/系统盘并收起建机参数，
只显示「沿用已有常驻池」。填了仍生效，但只影响扩容出来的新节点；要长期改池
参数请到「中转机资源」页。因此日常只用到「中转机资源」页的扩容与清理。

## 环境档案

环境配置页支持把源/目标 OpenStack 凭据、Ceph conf、pool 与 RBD 名模板保存为命名档案
（`uploads/environment-profiles.json`，0600，密文落盘，与中转机共用主密钥）。
提交作业时选择档案即可复用；密码与 conf 不回显，留空表示沿用旧值。
不选档案时行为与旧版完全一致。迁移清单默认折叠为摘要行，支持按子网/网络名
自动映射目标网络、批量应用目标 AZ/镜像，以及逐台展开覆盖。

## 界面主题

控制台默认跟随操作系统外观（浅色底 + 白色卡片，深色为暗蓝面板）。
右上角按钮在浅色/深色之间快速切换，「平台设置 → 界面主题」提供
浅色 / 深色 / 跟随系统三张主题卡，选择写入 `localStorage.migrate-theme`
（取值 `light` / `dark` / `auto`）。两套配色都由 `<style>` 顶部的 CSS 变量
驱动：`:root` 是浅色调色板，`[data-theme="dark"]` 覆盖为深色，页面渲染前
在 `<head>` 内先行应用，避免刷新时闪白/闪黑；处于 `auto` 时会跟随
`prefers-color-scheme` 变化实时切换。状态色、边框、阴影等语义变量也成对
定义，新增样式请复用变量而不是写死颜色。

## 作业总览的计数口径

**概览页所有聚合数字都是任务数**（不是 VM 台数）：四张卡片、卡片副标题、列表行
的「待人工处理」列同一个量纲，任何两处数字都能直接相加核对。唯一的台数是列表里
标明口径的「VM 台数（成/败/总）」列（任务内部的规模）。侧边栏原来那个没有标签的
红色数字已去掉：同一个徽标在概览页显示"有失败 VM 的任务数"、在作业详情页显示的
却是"当前任务的失败台数"，用户无法从界面上判断它的含义，而数据卡片已经完整覆盖。

- **运行中**：`status = running` 的任务数；
- **待人工处理**：任务仍在运行、且有 VM 停在需要人工决策的停点上——
  **待切换**（`awaiting_cutover`，增量预拷贝+手动切换模式下数据已就绪、等人工挑
  停机窗口）、**待重试失败盘**（`awaiting_disk_retry`，部分盘失败等人工点重试）、
  **失败 VM**（`failed` / `preflight_failed`）。副标题按任务数给明细
  「N 个任务待切换 · M 个任务待重试失败盘 · K 个任务含失败 VM」，顶部告警条逐个
  任务列出（那一条是任务内明细，仍写作"N 台"）；历史任务的失败**不重复计入**
  这里，它们由「失败 / 已取消」卡片承担；
- **已完成**：全部 VM 都成功（`MigrationJob.refresh_status()` 只在"没有一台失败"
  时给 `completed`，有 VM 失败即判 `failed`，否则"一台都没迁过去"的任务会显示成
  已完成）；
- **失败 / 已取消**：`status` 为 `failed` 或 `cancelled` 的任务数；"有失败 VM 但
  仍在运行"的任务看「待人工处理」卡片与顶部告警条，台数看列表的「VM 台数」列。

判定集中在 `templates/index.html` 的 `jobNeedsAttention()`：卡片计数、点击筛选、
顶部告警条共用同一个函数；列表行的「待人工处理」列只标"这个任务在等什么"
（待切换 / 待重试失败盘），台数进 `title`；作业详情的 VM 状态筛选也补了
「待重试失败盘」一档，点一下就落到具体是哪些 VM。

作业列表接口 `GET /api/jobs` 默认返回**全部**作业（`?limit=N` 只要最近 N 条，
`?full=1` 展开明细）；`busy_source_vm_names()` 同样不再限制条数——漏掉作业会让
它占用的源 VM 被当成空闲，允许二次提交。

## 时间显示（UTC+8）

作业/VM 的 `created_at` 以 UTC ISO 字符串落盘，中转机节点与失败保留期用 epoch
秒；控制台**所有墙上时间统一按 UTC+8（固定 +08:00 偏移）展示**，不看浏览器或
服务器所在时区——浏览器与服务器常见就是 UTC，直接用本地时区格式化会让运维
对着云平台上的本地时间差 8 小时。实现集中在 `templates/index.html` 的
`utc8Date()` / `formatTime()`（用 `getUTC*` + 固定偏移），作业总览的「创建时间
（UTC+8）」列、作业详情头部「创建于」、VM 概览的开始/结束时间、中转机节点
「创建于」与失败保留期文案都复用同一口径。新增时间展示请走 `formatTime`，
不要再引入 `toLocaleString` 这类受运行环境时区影响的格式化。

## 平台设置

「平台设置」页把本机偏好与平台生效参数放在一起：

- 界面主题：浅色 / 深色 / 跟随系统三张卡，点选立即生效并记住（见上节）。
- 访问令牌：写入 / 清除浏览器里的 `MIGRATION_API_TOKEN`，供 `/api/*` 鉴权；
  也可以用 `/?token=<令牌>` 访问一次自动记忆。
- 快捷操作：刷新作业列表、重新检测 API、打开新建迁移、管理环境档案。
- 运行信息与生效参数（只读）：健康检查、诊断版本、API 地址、部署形态，
  以及 `GET /api/runtime` 返回的 RBD 并发名额（含当前占用者与已占用时长）、
  内存放行阈值、`rbd` 命令超时、拷贝停滞判定、上传上限 / 保留天数、
  提交前 mon 探测开关。名额被占满时新任务日志会出现「等待 RBD 拷贝名额」，
  此页可直接看出是谁占着名额、占了多久，不必登录机器查环境变量。

## 运行

```bash
pip install -r requirements.txt
python app.py
```

页面访问 `http://<host>:19099/`。生产环境建议使用 gunicorn 等 WSGI 服务，并保持单副本以便 JobManager 状态可见。

## Pod 删除 / 滚动更新

- 应用注册 SIGTERM/SIGINT：收到信号后停止接收新任务，等待正在进行的
  RBD 卷拷贝收尾（默认宽限 60s，可用环境变量 `MIGRATION_SHUTDOWN_GRACE_SECONDS`
  调整，部署里与 `terminationGracePeriodSeconds: 600` 配套）；
- 单卷替换采用“暂存镜像导入 → 大小校验 → rename 换入”，即使被 SIGKILL，
  目标卷也不会停在“已删除/写一半”的中间态；残留暂存镜像会在下次运行自动清理；
- rbd export/import 不再通过 `/bin/sh` 管道（容器基础镜像的 dash 不支持
  `set -o pipefail`），改为 Python 内存流式转发，支持限速与进度回调，并对
  export/import 分别记录 rc 与 stderr，失败原因可直接从日志定位；
- Job/VM 状态定期快照到 `uploads/jobs_state.json`（uploads 为持久卷），
  容器重启后页面仍能看到已跑到哪一步；
- 若任务被停机/进程退出中断，已建资源保留、未跑 VM 标记失败，同时作业被打上
  `interrupted` 标记，作业详情页会出现**「继续未完成的盘」**；中转机通道里
  "盘都拷完、建目标机失败"（Nova 把实例打成 `ERROR`）的作业也走同一个入口，
  按钮此时显示为**「重跑未完成的 VM」**（作业仍在运行时不给这个入口，失败盘
  请用各 VM 的「重试」）：
  - 续跑沿用**同一个 `job_id`**，因此中转机台账里的拷贝偏移、已派生的拷贝卷
    与已写入数据的目标卷都能复用——只有缺目标卷的盘才重新打快照派生（商业存储
    上一次派生可能要几小时），已成功的 VM 不会重跑；建目标机失败的 VM 三块盘
    都已 `success`，重跑只重建目标机，一块盘都不会重传；
  - 重跑前会先做一次建机前 preflight（见下文），把上一轮留下的 in-use 目标卷、
    残留端口绑定自动清理或报成可操作错误，避免重蹈 Nova `状态异常: ERROR`；
  - 续跑只支持中转机通道：RBD 直连通道重跑会在目标端重复建机，接口会以 400
    明确拒绝，请用「调整参数重新提交」；
  - 所需输入只有凭据（口令不进提交快照）与本次的中转机参数：点按钮会用服务器
    落盘的提交参数回放向导，补填口令后提交即可；
  - 进程重启后被中断的作业在其台账记录上算"活作业"，对账不会把它们在途的派生
    卷/快照当孤儿删掉；这个保护期默认 24 小时，可用
    `MIGRATION_INTERRUPTED_PROTECT_SECONDS` 调整，过期后仍由对账回收；
  - 超过保护期或不想续跑时，按原参数重新提交会新建作业并重新派生（旧的目标卷
    不会自动删除，需要人工核对配额）。

## RBD 拷贝内存门控参数（环境变量）

- `MIGRATION_MAX_RBD_COPIES`：全服务同时运行的 RBD 拷贝对数，默认 2；
- `MIGRATION_MEMORY_HIGH_WATER`：放行阈值，默认 0.85（达到 limit 的 85% 后
  不再放行新的拷贝）；
- `MIGRATION_COPY_RESERVE_MB`：为每个新拷贝预留的内存（MiB），默认 1024。

以上值根据 Pod 的 `memory.limit` 和实际 rbd RSS 日志调整；拷贝过程中会每
10 秒输出 exporter/importer 的 RSS 与当前内存使用量。

### 卡死保护（环境变量）

ceph 客户端连不上 mon 时不会立刻报错，而是无限重连——一条 `rbd info` 就能挂
几十分钟并一直占着拷贝名额，导致后面所有任务都在排队。因此：

- `MIGRATION_RBD_CMD_TIMEOUT_SECONDS`：单条 `rbd` 控制命令（info/ls/snap/rm）
  的默认超时，默认 120 秒，`0` 表示不限制；超时按 ETIMEDOUT(rc=110) 上报，
  走既有失败路径而不是把线程挂住；
- `MIGRATION_COPY_STALL_SECONDS`：拷贝管道允许的"零字节"时长，默认 300 秒，
  `0` 表示关闭看门狗；超时会杀掉 `rbd export`/`rbd import` 并把卷标为失败，
  错误文案直接写明"拷贝停滞超过 Ns（可能是 mon/OSD 不可达）"；
- `MIGRATION_CEPH_PREFLIGHT`：提交迁移前是否探测 conf 里的 `mon_host` 端口，
  默认 `on`；设为 `off`/`0`/`false`/`no` 可跳过。拦下时返回 400 并说明哪个
  地址连不上，避免"提交成功但永远卡在拷贝"。
- `MIGRATION_SNAPSHOT_READY_TIMEOUT` / `MIGRATION_VOLUME_READY_TIMEOUT` /
  `MIGRATION_DERIVE_SECONDS_PER_GIB`：中转机通道「快照 → 派生卷」的等待上限
  基线（默认 `0` = 不限时），见下面的「快照 / 派生卷等待超时」；
- `MIGRATION_ATTACH_READY_TIMEOUT`：挂载 / 卸载卷的等待上限，默认 600 秒。
  与建卷不同，Cinder 卡在 `attaching` 不会自己往前走（多半是宿主机连不上
  存储后端），保留可预期上限后走卸载回滚比无限等待更安全。作业表单
  「挂载超时 (秒)」可覆盖（0 = 不限时）；识别到宿主机热插盘失败会清理残留
  并自动重试 1 次，见「槽位等待与挂载健壮性」；
- `MIGRATION_TARGET_BUILD_RETRY_JITTER_SECONDS`：目标机建机撞上「平台残留锁」
  后，换计算节点重试前的随机抖动上限（秒），默认 `60`，`0` = 不抖动。只在失败
  重试路径生效，正常首次建机不等待，见下文「建机前 preflight」；
- `MIGRATION_DERIVED_RETENTION_HOURS`：中转机通道**失败后保留派生卷/快照**
  的时长，默认 `24` 小时，`0` = 失败立即回收（旧行为）。保留期内人工点
  「重试失败盘」会先校验再复用已有派生卷，省掉商业存储上几小时的打快照 +
  派生；到期由对账回收，取消 / 删除任务会立即回收，页面上也可点「释放
  中间卷」马上归还配额。保留期间派生卷/快照会占用源端存储容量。
  逐盘重试的**等待集合是该 VM 上所有仍失败的盘**：页面可以只勾其中一块
  （`{"volume_ids": ["vol-..."]}`），那就只重做被勾选的盘，没勾到的失败盘继续
  留在 `awaiting_disk_retry`、页面上仍可再点，不会因为一次部分重试成功就把整台
  VM 判死；请求里的 `volume_id` 匹配不到任何失败盘时忽略这次请求并继续等待
  （不会拿别的盘顶替），等待上限仍是「失败盘等待重试 (秒)」；
- `MIGRATION_RELAY_RESULT_TIMEOUT`：中转机通道**单卷数据面拷贝**的墙钟上限，
  默认 `0` = 不限时（防卡死靠 `MIGRATION_COPY_STALL_SECONDS` 的字节进度
  看门狗：拷贝停滞才算失败，只是慢不算）。

排查"为什么一直排队"时先看日志里这一行，它会直接列出占用者：

```
[MIGRATION] 等待 RBD 拷贝名额/内存余量: active=2/2 current=113MiB
limit=16384MiB 已等待 322s 占用中: ren-跳板机/volume-xxx(1383s)
```

## 快照 / 派生卷等待超时（中转机通道）

中转机通道要先在源端「打快照 → 从快照派生一份拷贝源卷」，这两步在 Ceph 这类
CoW 后端上是秒级，但换到商业存储后往往退化成**存储侧全量拷贝**，耗时与卷容量
成正比：实测一块 **200GiB** 盘在这一步超过 1 小时，1TiB 盘几小时起步。此前
按固定时间判死的后果是"云上还在正常建盘，平台已经把任务标成失败并回收资源"，
重试还得从头再等一遍。

因此默认策略是**不限时**：

- 快照与派生卷的等待上限默认都是 `0` = 不限时，等待期间每 60 秒打一条
  `[MIGRATION] 快照 ... 已等待 Ns` / `[MIGRATION] 卷 ... 已等待 Ns`，
  作业详情的「中转机」页签同时显示每个卷的当前阶段与「已等待 Xm Ys」；
  只要云侧状态还在 `creating` 就继续等，只有 `error*` 才立刻失败；
- 任务取消 / 平台停机信号会立刻打断等待（走 `should_stop` 回调），
  不会留下挂着轮询的后台线程；
- 需要兜底上限时用环境变量 `MIGRATION_SNAPSHOT_READY_TIMEOUT` /
  `MIGRATION_VOLUME_READY_TIMEOUT`，实际等待上限变成
  `max(基线, 卷大小GiB × MIGRATION_DERIVE_SECONDS_PER_GIB)`（最后一项默认
  20，约合 50MB/s 的全量拷贝估算）。给正数基线后：40GiB 卷 800s、1TiB 卷
  约 5.7 小时；小于基线的卷仍按基线等。

页面「中转机配置」里的 **卷/快照就绪超时 (秒)** 是作业级覆盖：`0`（默认）
表示不限制等待，填正数则快照与派生卷都按这个值等（上限 7 天，且仍会按上面
的公式随卷大小放宽）。同一区域的另两个参数也在这里：**停滞判死 (秒)**
（数据面零字节流动多久算卡死，对应 `relay_stall_timeout`）与
**等待空闲槽位 (秒)**（池里没有空机器的等待上限，对应
`relay_slot_wait_seconds`，`0` = 不限时）。

**何时该配基线**：不限时意味着一个"存储侧真的卡住"的派生卷会让这台 VM 一直
等下去。如果希望"宁可失败也别等"，给上面两个环境变量一个明确的估算上限；
运维侧的观察手段是日志里每 60 秒的打点行与作业详情页的「已等待」时长。

长等待期间台账会跟着 60 秒打点刷新时间戳（页面上的「已等待」也因此持续更新），
这样对账清理不会把"正在派生"的卷当成残留删掉；对账窗口另有一个 1 小时的下限，
不会被不限时配置带成 0。挂载 / 卸载步骤仍在
`MIGRATION_ATTACH_READY_TIMEOUT`（默认 600 秒）内失败回滚。

> 「等待空闲槽位」与挂载超时的默认值已调整：槽位等待统一由作业表单的
> `relay_slot_wait_seconds` 驱动（`0` = 不限时），ephemeral 与 persistent
> 两种模式共用同一口径；挂载上限默认收到 600 秒（作业表单「挂载超时 (秒)」
> 或环境变量可覆盖），并增加失败识别与自动重试。详见下文
> [槽位等待与挂载健壮性](#槽位等待与挂载健壮性本期实施)。

### 对账的安全边界（谁在删卷）

对账（`relay-watchdog` 每 60 秒一次 + 页面「立即对账清理」）只回收**没有活作业
认领**的台账记录：作业还在本进程运行时，它的卷记录一律跳过，哪怕几小时没刷新
时间戳——同一 VM 的盘是串行传的，排在队里的卷要等前一块拷完才轮到，按"静默
时长"判残留会把在用的派生卷删掉，轮到挂载时就会报
`404 ... Volume <id> could not be found`。判断不出活跃作业列表时对账整体跳过
（宁可多留一小时残留，也不误删在用卷）。「立即对账清理」在作业运行中会被后端
以 409 拒绝、页面上按钮也是禁用的；作业收尾走的 `reconcile_job` 不受此限制，
它就是来清自己作业的。真要回收时日志会留下
`[MIGRATION] 对账回收孤儿卷 job=... volume=... derived=... 静默 Ns`，云上少盘可
直接对日志。

等待期间后端每 60 秒打一条 `[MIGRATION] 快照 ... 已等待 Ns` /
`[MIGRATION] 卷 ... 已等待 Ns`；作业详情的「中转机」页签也会显示每个卷
当前阶段与「已等待 Xm Ys」，打快照/派生卷阶段不再因为没有字节流动而显示
「暂无在途卷」。

### 单卷数据面拷贝的墙钟上限

拷贝阶段（挂载 → 传输 → 校验 → 清理）真正判断"卡死"的依据是字节进度：超过
`MIGRATION_COPY_STALL_SECONDS`（页面「停滞判死」，默认 300 秒）没有新字节才
失败。墙钟上限 `MIGRATION_RELAY_RESULT_TIMEOUT` 默认 `0` = 不限时，这样
1TiB 盘在 50MB/s 下约 5.8 小时、或者业务 VM 整体超过 6 小时都不会被误判失败。
校验、等待 agent 监听这类没有字节信号的子步骤另有 6 小时兜底，不受不限时影响。

### 多盘 VM 的快照/派生并发

单卷流程拆成了「准备（打快照 → 派生拷贝源 → 建目标空白卷）」与「传输」
两段：准备段只等存储侧拷贝、不占数据面带宽，因此按**每台 VM 的盘**并发
执行，多盘 VM 的等待时间不再随盘数线性叠加。并发度沿用页面上的
**单台卷拷贝并发**（`volume_concurrency`，默认 1 = 与原来的串行行为一致），
RBD 直连通道的语义不变。

- 调大后同时压在 Cinder 上的快照/派生数量会成倍增加，注意 `gigabytes`
  配额与存储侧并发上限；
- 一块盘准备失败时，同批已准备好的派生卷与快照会被立即回收（台账里标记
  `failed`），不会留下占配额的半成品；正在跑的准备任务会先结束再抛错，
  避免后台线程继续建资源；
- 多线程写台账（准备阶段）已加锁，页面轮询读取不会读到写一半的 JSON。

### 槽位等待与挂载健壮性（本期实施）

背景：一次真实作业里，目标端池大小 = 1、传输并发 = 3，两块盘在 1800s 上限内
没等到槽位被判失败；随后对失败盘重试时，平台发出的挂载请求在 Nova 侧（宿主
`node-2` 的 libvirt 热插盘，`virDomainAttachDeviceFlags() failed`）失败，但
Cinder 卷状态始终是 `available`，平台无从察觉，干等约 25 分钟，直到手工挂载才
恢复。以下调整**均已落地**，两种模式共用同一口径，不再按模式分批。

- 槽位等待统一口径：作业表单「等待空闲槽位 (秒)」(`relay_slot_wait_seconds`)
  是唯一入口，**ephemeral 与 persistent 两种模式共用**，不再各自维护一套超时：
  - `0` = 不限时：池里暂时没有空闲槽位就一直排队，轮到即继续，避免把并发
    作业直接判失败；
  - 正数 = 等满该秒数仍拿不到槽位才失败，并给出可操作的报错；
  - 例外保护：池里确实无人会释放（池为空且无法扩容、全部节点
    `agent-unreachable`、节点 draining）时不受 `0` 影响直接失败，避免永久挂起；
  - 等待期间可被「取消作业 / 平台停机」立刻打断（给搬运器补 `should_stop`，
    当前 `_acquire_with_wait` 不检查取消）；
  - 源端槽位拿不到时立即收尾，不再继续去抢目标端，避免白等一轮，也避免把
    "自己刚标记的 busy"写进报错现场；
  - 排队按 FIFO 交接，避免多个等待者反复抢占造成饥饿；
  - persistent 侧 `RelayScheduler` 池满时的 `NoCapacityError` /
    `QueueTimeoutError` 转为统一的等待/超时语义；
    `SchedulerConfig.queue_timeout_seconds` 不再单独生效。
- 挂载（作业表单「挂载超时 (秒)」= `relay_attach_ready_timeout`；留空用
  `MIGRATION_ATTACH_READY_TIMEOUT` 兜底，默认已从 1800 收到 600 秒，0 = 不限时）：
  - 失败识别不再只看 Cinder 卷状态，增加 Nova instance action 的
    `attach_volume` 结果与 attachment 记录两条判据；reserve 阶段卷可能长时间
    保持 `available`，不能只凭卷状态判断；
  - 识别到失败后清理残留 attachment、退避约 10s 后自动重试 1 次；再失败才
    保留台账进入人工重试，并把宿主机真实报错（如
    `virDomainAttachDeviceFlags() failed`）显示在「中转机通道」页签；
  - 挂载卡住会占用槽位并推迟同一块盘的源端挂载，因此 600s 上限与快速识别
    需同时生效。
- ephemeral 自动扩池（口径 A，仅临时模式）：
  - `size = min(max(配置的池大小, 生效传输并发), 硬上限)`，其中
    `生效传输并发 = min(relay_transfer_concurrency 或 volume_concurrency, 8)`，
    硬上限用环境变量 `MIGRATION_RELAY_MAX_POOL_SIZE` 调整（默认 16）；
    日志与页面明确显示"池大小由 X 扩到 Y（传输并发=N）"；
  - 跨 VM 的峰值需求（`vm_concurrency × 每 VM 并发盘数`）仍靠不限时排队兜底，
    不按 `vm_concurrency` 成倍扩池；
  - 表单显式填了中转机端口列表时不自动扩池，改为把并发收敛到端口数并告警。
- persistent 保持既有容量模型（`slots_per_node` × 按需扩容到 `max_nodes`，
  默认 5 × 6 = 30 个槽位，跨作业共享），只把「等待空闲槽位」的等待/超时口径
  接进上面的统一逻辑，容量口径不变。

影响到的配置面：`relay_slot_wait_seconds`（`0` = 不限时，且同时驱动两种
模式）、作业表单「挂载超时 (秒)」= `relay_attach_ready_timeout`、
`MIGRATION_ATTACH_READY_TIMEOUT`（默认 600）、
`MIGRATION_RELAY_MAX_POOL_SIZE`（ephemeral 自动扩池硬上限，默认 16）。
批量迁移相关：`MIGRATION_SOURCE_VM_ALL_LIMIT`（「一次拉全量」上限，默认 2000）、
`MIGRATION_RELAY_EAGER_POOL=1`（回到"开工即按并发全量建机"，默认按需扩池）。
「中转机配置」页签文案与上述超时说明已同步更新。

### 中转机阶段语义与阶段等待时长（本期实施）

背景：中转机通道的 VM 级状态长期只有一句「中转机·拷贝」，但一次整机迁移其实
分两段性质完全不同的工作：**准备批**（打快照 → 派生拷贝源卷 → 建目标空白卷）
是存储侧建盘，没有数据面流量、也不占中转机槽位，大盘上可以跑几小时；**传输批**
（逐盘挂载 → 全量拷贝 → 校验 → 收尾）才会占槽位、才有字节速率。此前两段都报
「拷贝中」，页面上既看不出单卷墙钟耗在哪一段，也容易把准备阶段恒为 0 的
MiB/s 读成卡死。同时，页面/诊断的「已等待」取的是台账 `updated_at`，而长等待
里的 `on_wait` 每 60s 就会把它刷成当前（对账 GC 靠它判"这份台账还新鲜"），
导致「打快照 3 小时」被显示成「已等待 ≤60s」，进一步掩盖了真实卡点。

以下调整**均已落地**（不新增 `VmStatus` 枚举，见末尾说明）：

- VM 级阶段拆段（`migration_manager._migrate_vm_via_relay`）：`relay_copying`
  拆成 `relay_preparing`（准备批：打快照/派生/建目标空白卷）与
  `relay_transferring`（传输批：挂载/全量拷贝/校验），失败盘重试轮次会回到
  `relay_preparing` 再重新进 `relay_transferring`，页面上能看到"又回到准备"。
  旧的 `relay_copying` 仅在前后端标签表里保留，供拆段前的历史作业继续可读。
- 磁盘级阶段上提聚合：VM 列表「阶段」列在标签下追加该 VM 的实时磁盘阶段分布
  （形如「打快照 2/3 · 全量传输 1/3」），数据来自 `/api/jobs/<id>/relay` 的实时
  台账；作业结束后运行时被回收，这份分布自然消失，只剩留存的逐盘结果。
- 无流量阶段显式说明：打快照/派生/排队/挂载这些没有字节流动的阶段，进度列在
  阶段文案后补「存储侧建盘，无数据面流量（已等待 …）」，消掉 0 MiB/s 被误读
  成卡死。
- 阶段等待时长改用阶段起点：台账 `VolumeTaskRecord` 新增 `phase_since`，由
  `relay_ledger.set_phase()` 在**阶段真正变化时**写一次；`updated_at` 仍每次
  刷新，只服务对账 GC 的新鲜度判断。页面「已等待」、`/relay` 的
  `volumes[].phase_since` 与诊断 `waited_seconds` 一律以 `phase_since` 为起点
  （升级前落盘、没有该字段的老记录回退 `updated_at`）。
- 兼容性取舍：**不新增 `VmStatus` 枚举值**。VM 级阶段只是自由字符串 `vm.phase`，
  仅用于显示；`state_machine` 反序列化 `VmStatus(...)` 遇到未知值会抛
  `ValueError`，`job_manager._load` 捕获后会**整条作业记录跳过**（丢台账、丢
  目标卷复用指针）。因此新语义只细化 `vm.phase`，VM 级状态仍是
  `copying_volumes`，回滚到旧镜像也不会丢作业。

影响到的配置面：无新增环境变量；阶段细分与 `phase_since` 均为台账/展示层，
不改传输与槽位逻辑。

### 建目标机前的 preflight（本期实施）

背景：中转机通道"盘都拷完"之后才建目标机，若上一轮（失败重跑/进程中断）留下
仍挂在已回收中转机上的 `in-use` 目标卷，或绑在残留实例上的端口，Nova 只会把
新建的实例打成 `ERROR`，平台侧只看到一句 `状态异常: ERROR（期望 ACTIVE）`，
要么重拷几小时、要么完全不知道为什么失败。现在在**建目标机之前**补一道
preflight（`migration_manager._prepare_target_resources`），逐卷逐端口恢复：

- 目标卷：
  - 状态必须是 `available`。命中 `in-use`/`in_use`/`attaching`/`detaching`/
    `creating` 等可自愈状态时先等（上限 300s，`wait_volume_status`）；
  - 仍挂在实例上时自动下发卸载（走 Nova）并等回 `available`；持有实例已经
    不存在（中转机被强删、上一轮失败实例被回收）时清理 Cinder 的残留
    attachment 记录；
  - 等不到 `available`、或状态是 `error`/`deleting` 一类没救的状态时，抛出
    可操作错误：带上卷 id、当前状态与"已拷贝的目标卷会继续复用，不需要重新
    拷贝"的提示，不再让 Nova 用一句 ERROR 掩盖原因；
  - 系统盘额外补一次 `bootable`（缺失会让 Nova 直接 400 拒建）；
- 目标端口：
  - 必须没有被任何实例占用（`device_id`/`binding:host_id` 都为空）；
  - 绑定指向**已经删除的实例**时（Neutron 不会自动解绑）自动重建一个同网络、
    同子网、同 IP 的端口，并同步 `target_network_ports` 与「已创建资源」；
  - 绑定指向**仍存在的实例**时抛出可操作错误：报出占用者 id 与
    `openstack server delete <id>` 的处理建议，避免拿一个已绑定的端口去建机。

端口/卷都检查通过才真正调用 `create_server_from_volumes`，因此这类问题要么被
自动修好，要么在日志和页面上留下明确原因，不会再变成"建机 ERROR + 重拷几小时"。

建机失败与资源回收的两个口径：

- **删除一律硬删**：`delete_server` 默认走 Nova `os-force_delete`。软删除云
  （`nova.conf: reclaim_instance_interval > 0`）上普通 delete 只把实例置为
  `SOFT_DELETED`，实例、启动卷、端口会滞留整个回收窗口；个别云禁用
  os-force_delete 时回退普通删除，并在日志里提示"可能是软删除云，实例/启动卷
  /端口会滞留整个回收窗口，需人工确认"，避免删除直接失败把资源永久卡住；
- **平台残留锁自动换节点重试一次**：目标机建机被 Nova 打成 `ERROR` 时读取
  `instance.fault`（`等待 ACTIVE` 的报错也会带上 fault 原文），命中
  `resume operation failed` / `Failed to acquire lock`（宿主机 etcdlock/qemu
  锁残留）就硬删失败实例、等目标卷/端口回到可用状态，再钉到同 AZ 的**另一台**
  计算节点（`az:host`）重试一次；选不出别的节点时退回原 AZ 交给 Nova 重新调度。
  其余建机失败照旧直接上抛，不做无差别重试，避免掩盖请求本身的错误；
- **重试之间抖动、首次建机不睡**：`MIGRATION_TARGET_BUILD_RETRY_JITTER_SECONDS`
  （默认 60s）只在重试路径加一段随机抖动——etcdlock 的 lease TTL 约 60s，
  抖动给平台一点自愈窗口并错开并发重试。首次建机前的统一 sleep 不做：残留锁
  是宿主机本地的，随机 sleep 既不能决定调度落到哪台机器，又会让每台 VM 平白
  多等（1000 台按期望值约多花 8 小时），性价比为负；真要削峰应放在作业调度层。

### 云盘级失败重试（两条通道共用，本期实施）

背景：一次真实作业里 3 块盘并发拷贝，其中 2 块失败后整台 VM 直接判死，另外
1 块已经传完的目标卷被一起丢弃，重跑又得烧几小时带宽。现在**盘失败不再连坐整台
机器**，只重做用户点选的那几块：

- 失败盘把 VM 停在 `awaiting_disk_retry`（两条通道一致），页面按盘给「重试」
  按钮，勾选后只重拷这几块；已成功的盘保持 `success`，不会再拷一遍。
- 等待上限沿用**同一个作业级字段**「失败盘等待重试 (秒)」
  （`relay_disk_retry_wait_seconds`，0 = 不限时），RBD 直连与中转机共用；
  等待期间「取消作业 / 平台停机」能立刻打断。
- RBD 直连的盘标识是 `source_volume_id`（与「卷明细」表一致）；中转机是
  `relay_disks[*].volume_id`。`GET /api/jobs/<id>/diagnose` 与页面统一按通道读。
- 表单里这两个字段（`relay_disk_retry_wait_seconds`、`offpeak_window`、
  `offpeak_rate_limit_mb_s`）已从「中转机参数」移到共享的「作业级参数」段。

### 失败 VM 的目标资源释放（本期实施）

失败 VM 的目标机/云盘/端口是**故意保留**的（续跑要复用已拷好的目标卷，重打
快照派生 + 全量拷贝一块大盘动辄几小时），但用户确认放弃迁移时必须有地方归还
配额，否则「调整参数重新提交」会在目标云再建一套。VM 列表里失败/取消的 VM
现在带 **「释放目标资源」** 按钮：

- `POST /api/jobs/<job_id>/vms/<vm_name>/resources/release`，JSON 体带目标端
  凭据（`profile_id` 或 `target_*` 字段 + `side`）：作业结束后进程里不再持有云
  连接，凭据口径与「继续未完成的盘」一致；
- 释放顺序固定为 **实例 → 云盘 → 端口**：实例不先删，卷还是 `in-use`，
  Cinder 会以 `must not be attached` 拒绝删除；端口不先随实例解绑，Neutron
  同样拒绝。删除走 `os-force_delete`（见上文「删除一律硬删」）；
- 卷的残留挂载只自动卸载"本批要删的实例"或"已经消失的实例"；卷还挂在别的
  实例上时直接报错，绝不硬拆；
- 单个资源删不掉**不中断整批**：能清多少清多少，响应里逐项列出
  `released`/`failed`（含原因），没删掉的仍留在台账里可以再点一次；
- 成功迁移的 VM **禁止**释放（目标机正在承载业务，返回 409）；作业运行中
  也返回 409；
- 释放成功后同步清理台账：`created_resources`、`target_server_id`、
  `target_network_ports`，并把对应 `volumes[*]`/`relay_disks[*]` 的目标卷指针与
  拷贝进度重置（状态置 `failed`），避免下轮续跑指向已经不存在的卷。
- **注意两处释放入口的区别**：本节的按钮删的是**目标端**资源（实例/云盘/端口）；
  「卷拷贝」页的「释放中间卷」删的是**源端**派生卷/快照（保目标卷已写入的
  字节）。放弃迁移时两者通常都要点。

## 批量迁移（全量清单、筛选、计划预览）

大批量迁移的痛点是"选 VM"和"选参数"要重复点很多次。这一节的能力都落在
新建迁移向导第③/④步，与既有的逐台覆盖并存。

### 清单：一次拉全量 + 多维筛选

- 第③步新增「⇩ 一次拉全量」：服务端按 marker 翻页把整个源项目取回来
  （上限 `MIGRATION_SOURCE_VM_ALL_LIMIT`，默认 2000 台；超过上限时返回的
  `next_marker` 非空，可继续加载），不必一页页点「加载更多」；
  接口 `POST /api/source-vms` 新增 `all` 参数，响应里还会带
  `busy_names`（正在运行的作业已占用的 VM 名）。
- 清单每行给出**盘数/容量**（`volume_count` / `volume_gb`，由项目卷列表汇总，
  取不到时为 0，不影响清单可用），并支持按 **AZ / 电源状态 / 规格 / 镜像 /
  盘数 / 名称（可勾「通配符」用 `*`、`?`）/ 是否已在迁移中** 组合筛选；
  计数显示"匹配 X / 已加载 N（源项目还有更多）"。
- 勾选作用于**当前筛选结果**（表头复选框 / `勾选当前筛选结果（N 台）` /
  `清空勾选`）：批量勾选先同步建行并把整表勾上，再去统一拉一次网卡信息，
  不再几百台逐台 `await`；清单本身渐进渲染（先 300 行，`显示更多` 继续），
  几千台也不会把页面卡死。
- 表头全选 / `勾选当前筛选结果` 在没有做名称检索、也没有用多维筛选时，会先把
  源项目**还没加载的清单按游标补拉完再勾选**（「一次拉全量」撞上
  `MIGRATION_SOURCE_VM_ALL_LIMIT` 上限时同样按游标继续续拉），所以"全选"
  勾到的是整个源项目，而不是当前已加载的那一页；做了检索/筛选时按当前结果
  勾选，并在提示里说明"还有更多 VM 未加载"。
- 筛选下拉是按**已加载清单**动态重建的：旧值在新清单里已经不存在时（换项目、
  换检索词）会一并清掉并同步内部过滤条件，避免下拉显示"全部 AZ…"而清单仍被
  旧条件过滤卡在"匹配 0 台"、勾选与全选都点不动。
- 清单按 `server_id` 去重：marker 翻页期间源端有 VM 新建/删除时，相邻两页可能
  带上同一台，重复行会让"已加载 N 台"虚高、勾选与规划行重复。
- 已在其它运行中作业里的 VM 会带「迁移中」标记（Excel 行按名称匹配），
  可用「隐藏迁移中」过滤，避免同一个 VM 被两个作业同时迁移。
- **勾选不等取数**：网卡/卷信息只影响行内「网卡」列，勾选本身不依赖它。批量
  勾选与单台勾选都是"状态先落地 + 立刻重绘"（在途时该列显示`获取中…`），
  再补拉网卡信息；否则几百台的 ports/subnets/volumes 查询会把复选框变勾
  推迟好几秒。
- 网卡/卷摘要按「源端凭据指纹 + VM」做进程内 TTL 缓存（默认 60s，可用
  `MIGRATION_SOURCE_NET_CACHE_TTL` 调整，设 `0` 关闭；容量上限
  `MIGRATION_SOURCE_NET_CACHE_MAX`，默认 5000 条）：清单加载、全选、提交前
  「刷新勾选资源」会重复要同一批 VM，命中缓存就不再拉整项目端口与卷。指纹
  不含密码，因此密码轮换不会让缓存失效；**失败结果不入缓存**（源 VM 不存在、
  端口查询报错等），行内「重试」仍会真正回源重查。

### 参数复用

跨作业复用参数走两条既有路径，不再有独立的「策略模板」概念：

- **环境档案**（`environment_profiles.py`）：源/目标凭据、Ceph conf、pool、
  RBD 名模板与 `target_volume_type` 加密落盘，一次配置多次引用；
- **回放上次提交参数**：提交时整份表单 + 逐台规划行 + 目标目录快照进作业
  （`POST /api/migrate` 的 `submit_snapshot` / `GET /api/jobs/<id>/params`），
  在作业详情「回放参数重新提交」即可改完再提，口径与该作业当时完全一致。

### 计划预览与容量口径

提交前的「迁移计划预览」按当前表单给出台数、通道分布、**峰值并发盘数
（同时迁移 VM 数 × 每台卷并发）**、以及中转机会建多少台：

- 临时池（ephemeral）**不再开工即按并发全量建机**：先建表单配置的台数
  （`relay_source_size`/`relay_target_size`），用满后由 `RelayPool.acquire`
  **按需扩一台**，直到扩到"生效传输并发"（硬上限 `MIGRATION_RELAY_MAX_POOL_SIZE`，
  默认 16）。想回到旧行为（开工全建）设 `MIGRATION_RELAY_EAGER_POOL=1`。
- 预览里给出的是**上限口径**：源端/目标端各按需扩到并发上限，即最多
  `2 × 并发` 台；这个上限决定需要预留的实例/vCPU/内存/端口配额。
- 配额预检（`POST /api/relay/preflight`）除了原有的卷类型配额，新增
  **计算配额（实例数 / vCPU / 内存）与网络配额（端口 / 浮动 IP）**核对
  （`get_compute_limits` / `get_network_quota`，读不到时明确提示"请自行确认"），
  并输出"本次将创建 N 台"的容量口径行。

### 排队可视化与批量重试

- 「中转机通道」页签新增 **等待中转机槽位（排队中）** 表：卷、侧（源/目标）、
  FIFO **位置**、已等待、等待上限、原因（`relay_orchestrator.slot_wait_snapshot`
  经 `/api/jobs/<id>/relay` 的 `slot_waits` 暴露），池满时不用去翻日志。
- 新增 **「↻ 重试全部失败盘」**：`POST /api/jobs/<id>/disks/retry-all`
  （旧路径 `/relay/disks/retry-all` 仍兼容）把所有处于 `awaiting_disk_retry`
  的 VM 一次性排队（已不在等待重试的 VM 会被跳过并在响应里列出）。**两条通道
  共用**：中转机读 `relay_disks`，RBD 直连读 `volumes` 里 `failed` 的盘。注意它
  会**覆盖**该 VM 上一次已排队的选择（等价于"重试这块 VM 的全部失败盘"）。
- 页签顶部新增 **作业进度报表**：VM 完成/失败/待人工重试台数、云盘完成度、
  进行中与排队盘数、中转机忙碌/建机中台数、实时吞吐汇总。

### 最近 Excel 清单增强

- 新增可选列：`channel`（`rbd`/直连、`relay`/中转机）、`target_network`、
  `target_volume_type`、`rate_limit_mb_s`、`power_on`（`start_target` 的别名，
  两个都填时 `start_target` 优先）。
- `GET /api/excel-template` 直接下载带示例行的清单模板（列名与解析器同源），
  不用猜表头。
- `POST /api/preview` 改成**逐行容错**：坏行只报行号与原因（`errors`），
  能解析的行照常进入规划，页面顶部列出前 8 条问题行，改完再解析一次即可；
  重复的 `vm_name` 也会被标出来。预览响应不再丢 `mode`/`start_target`，
  并带回 `channel`/`target_network`/`target_volume_type`/`rate_limit_mb_s`。

### 时段限速（RBD 直连与中转机通道共用）

- 作业表单的「作业级参数」段新增 **低谷限速时段**（`offpeak_window`，如
  `22:00-06:00`，可加 `@+08:00` 指定时区偏移；不写按平台本地时区）与
  **低谷时段限速**（`offpeak_rate_limit_mb_s`，MiB/s，0/留空 = 低谷不限速）。
  这两个字段是**作业级**的：RBD 直连与中转机两条通道都生效，不是中转机专属。
- 平台按**绝对时刻**算出未来 48 小时的切换表（`relay_transfer.rate_schedule`）：
  - 中转机通道把切换表下发给 agent，agent 的令牌桶每 5s 回读一次当前速率；
  - RBD 直连通道由 `ceph_utils.pump_stream` 在拷贝循环里每 5s 回读一次
    （`rate_limit_bytes_per_sec` 支持传入"当前速率"回调，`None`/0 = 该段不限速），
    增量预拷贝（基线全量 + 各轮 diff）走同一入口。
  因此跨时段的长拷贝会自动换速，且不同时区的节点不会在错误的时段限速；
  没配时段、或两档速率都是 0 时退回固定 `rate_limit_mb_s`。
  旧版本 agent 忽略该字段（退化为单卷限速），新节点由 bootstrap 自动升级。

### 未做（后续可评估）

- **多项目发现**：目前一次作业只对应一对源/目标 project 凭据，按项目分别建作业；
  要做成 Azure Migrate / MGN 那种"一个 appliance 发现多个项目"需要改凭据模型
  与权限模型，本期不动。
- **逐 VM 限速**：`rate_limit_mb_s` 仍是作业级；Excel 的逐行限速列已能解析，
  但要让搬运器按 VM 取速率还需要改数据面参数下发。
- **RBD 直连的「续跑 / 增量基线复用」**：`POST /api/jobs/<id>/resume` 仍只对
  中转机通道开放，RBD 直连作业返回 400 并提示改用「调整参数重新提交」。原因
  是 RBD 直连重跑会**再建一套**目标机/数据卷，而中转机通道复用的是已经存在、
  台账里留有偏移的目标卷。RBD 侧本期只补齐了「云盘级失败重拷贝」（见上文），
  足以避免"单盘失败连坐整台 VM、重拷几小时"；要做到中断续跑需要让建目标卷/
  建机变成幂等（复用 `created_resources` 与 `target_server_id`），属于核心流程
  改造，留待后续评估。

## 中转机空洞跳过（sparse copy）

中转机通道默认开启空洞跳过：源端按 4 MiB 块判零，全零块只发一个
`RLYH` 空洞帧（不占带宽），目标端按"空洞模式"落地。空盘占比高的迁移场景
传输量可下降一个数量级，目标存储也不会再被写入大段零数据。

- 页面"空洞模式"可选 `skip`（默认，最快，依赖目标卷是本次新建的空白卷）、
  `zero`（目标端 `BLKZEROOUT` 写零，对已有数据的卷也安全）、`off`（关闭）；
- `MIGRATION_RELAY_HOLE_MODE=off`：平台级强制关闭，覆盖所有作业表单值；
- 只有源、目标两端 agent 版本均 ≥ 1.1.0 才会启用；任一端是 1.0.0 时自动
  回退为整盘搬移，不会因为新帧导致作业失败；
- 升级方式：新作业按新镜像创建中转机即自动使用 1.1.0；常驻节点需要
  在资源页"重建"一次，或用新参数扩容出的新节点；
- 校验：`relay_full_verify`（整盘 sha256）读的是逻辑内容，跳过区域读出应为
  全零，因此开启后可直接证明没有漏写；
- 判零需要先读出来，因此源端读路径本身是瓶颈时耗时下降幅度小于传输量
  下降幅度；页面会同时显示"已处理 / 已发送 / 跳过"字节便于定位。

## 上传治理参数

- `MIGRATION_MAX_UPLOAD_MB`：单次请求上传上限（MB），默认 20，超限返回 413；
- `MIGRATION_UPLOAD_RETENTION_DAYS`：任务上传目录保留天数，默认 7，仅清理
  已结束/失败且早于保留期的任务目录，不删除 `jobs_state.json`。

源/目标 Ceph conf 与 Excel 保存后收紧为 `0600`；运行中任务的上传目录不会被
清理。同一源网络下多个固定 IP 会逐 IP 创建目标端口；行/网络覆盖以
`server_id` 为准（无 ID 时回退 vm_name）。

## 访问控制与密码参数

- `MIGRATION_API_TOKEN`：启用后，浏览器/管理类 `/api/*` 必须携带该令牌
  （`X-API-Token` 头、`Authorization: Bearer`，或 `?token=`），否则返回 401。
  页面首次可访问 `/?token=<令牌>` 自动记住（存入 localStorage）；留空则
  `/api/*` 无鉴权，启动日志会明确告警，建议在入口层或反向代理启用认证。
  agent 的 `/api/relay/*` 数据面使用自带签名令牌，不受该开关影响。
- `MIGRATION_DEFAULT_VM_PASSWORD`：迁移目标 VM 的默认管理员密码；未设置时按
  进程随机生成，不再使用内置弱口令。
- `MIGRATION_DELETE_SNAPSHOT_BUDGET_SECONDS`：删除任务前回收其增量迁移快照的
  时间预算（秒），默认 60；超预算的部分交给下一轮 GC。

## 日志

- `MIGRATION_LOG_ONLY`：默认 `on`，日志里只留迁移自身的记录（走 root logger
  的迁移日志，以及 `[MIGRATION]` / `[SHUTDOWN]` 前缀行）；openstacksdk、
  keystoneauth、urllib3、werkzeug 等库的 INFO/WARNING 基本是请求流水，会被
  丢弃，避免把迁移进度淹掉。`ERROR` 及以上一律保留，降噪不吞真实报错。
  设成 `off`（或 `0`/`false`/`no`）恢复全量输出。
- 与 `MIGRATION_HTTP_DEBUG=1` 同时设置时以 HTTP 调试为准，本次不过滤日志；
  平台设置页「生效参数 · 日志过滤」显示的是实际生效状态。
- `MIGRATION_LOG_MAX_MB`（默认 20）与 `MIGRATION_LOG_BACKUPS`（默认 5）控制
  日志轮转；日志落在持久卷的 `uploads/vm_batch_migration.log`，Pod 重启后仍可查。

## API

- `POST /api/migrate`：提交 OpenStack 凭据、Ceph conf、并发、单卷限速与
  每台 VM 的网卡规划；VM 清单支持 `selected_rows` JSON（列表勾选）或
  `excel_file`（高级导入），逐台 VM 的覆盖项（`row_overrides`）里可带
  `start_target` 控制迁移后是否开机（缺省 true），返回 `job_id`；
- `GET /api/jobs/<job_id>`：任务状态（完整 VM/卷明细）；
- `POST /api/jobs/<job_id>/resume`：沿用原作业重跑未完成的 VM——被进程退出/
  Pod 重启打断，或中转机通道"盘都拷完、建目标机失败"的作业；已拷贝的目标卷与
  台账偏移继续复用（只支持中转机通道，RBD 直连会以 400 拒绝）。
  沿用原 job_id 复用台账偏移、派生卷与已写入的目标卷；只接受凭据 + 中转机参数
  （VM 清单取作业里已有的），RBD 直连作业返回 400 并提示改用重新提交；
- `GET /api/jobs/<job_id>/diagnose`：只读卡点诊断。一次返回每台 VM 的
  当前阶段与停留时长、逐盘完成/失败计数、RBD 拷贝名额占用者、中转机节点与
  在途卷台账（各阶段已等待多久），以及与该作业相关的日志尾部和服务最近日志；
  `hints` 字段把“在排队等名额 / 卡在打快照派生 / 中转机异常”等结论直接写成
  人读的句子。作业详情的「诊断卡点」按钮就是这个接口的渲染结果；
- `POST /api/jobs/<job_id>/vms/<vm_name>/disks/retry`：重试该 VM 的失败盘
  （请求体可选 `volume_ids`，省略/空 = 全部失败盘）。两条通道共用：只重做指定
  的失败盘，已成功的目标卷不会被重写；
- `POST /api/jobs/<job_id>/vms/<vm_name>/resources/release`：释放该失败 VM 在
  目标端保留的实例/云盘/端口（JSON 体带目标端凭据），逐项返回
  `released`/`failed`；成功迁移的 VM 返回 409；
- `GET /api/jobs`：作业列表，只返回摘要（`vm_count` + `vm_status_counts`），
  避免历史作业一多列表响应体线性膨胀；需要完整展开时用 `?full=1`；
- `POST /api/preview`：上传 Excel 返回行预览；
- `POST /api/projects`：使用当前凭据列出账号可访问项目（name + domain + UUID）；
- `POST /api/diag`：目标环境诊断（连接作用域、卷/计算接口探测、可手执行的
  openstack 命令）；
- `POST /api/source-vms`：列出当前源项目下 VM（search/limit/marker）；
- `POST /api/source-vm-networks`：批量返回勾选 VM 的网卡/卷摘要。清单较大时
  走「整体拉取一次再按 `device_id` 分组」，请求次数与 VM 台数无关；台数少时
  退回逐台定向查询，单台失败只影响该台；
- `POST /api/catalog`：列出目标云 images/flavors/networks/subnets/availability_zones；
- `GET /healthz`：健康检查。

页面“环境诊断”按钮会给出与迁移相同的连接作用域信息；设置环境变量
`MIGRATION_HTTP_DEBUG=1` 并重启后可输出 openstacksdk 的 HTTP 请求/响应日志。
需要复现“数据卷/系统盘配额”问题时，可在容器内直接运行：

```bash
python repro_create.py --auth-url <目标keystone> --username admin \
  --password '<密码>' --project-id <目标项目UUID> \
  --image <目标镜像ID> --flavor <目标flavor ID> \
  --network <网络ID> --subnet <子网ID> --az <AZ> --volume-type <卷类型，与页面一致>
```

其中 `--az` 只作用于 BFV 建机（Nova），数据卷固定建在 Cinder 的 `default-az`。

服务代码打包在镜像里（Deployment `openstack-vm-migration-deployment` 只挂
`/app/uploads`），更新后需要重新构建镜像、推送并滚动重启。构建走
`.dockerignore` 裁剪上下文：`uploads/`（含 `relay-master-key` /
`relay-secret` 主密钥与租户凭据密文）、`__pycache__/`、`tests/`、`docs/`、
`deploy/` 都不会进镜像，请勿删除该文件。镜像同时支持
**amd64 与 arm64**，两种架构共用一个 tag（多架构 manifest），ARM 集群与
x86 集群可以拉同一个 tag：

```bash
# 方式一：buildx 容器驱动一次出两个平台（推荐，构建机装了 binfmt 即可）
docker buildx create --name multiarch --driver docker-container --use
docker buildx build --platform linux/amd64,linux/arm64 \
  --build-arg CEPH_DEB_REPO=https://mirrors.tuna.tsinghua.edu.cn/ceph/debian-nautilus \
  --build-arg PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple \
  -t hub.ecns.io/migration/openstack-vm-migration:v1.6.1 --push .

# 方式二：默认 docker 驱动不支持多平台导出（报 Multi-platform build is not
# supported for the docker driver），改成逐平台推送再用 manifest 合并；自签
# 证书的 registry 要带 --insecure
R=hub.ecns.io/migration/openstack-vm-migration
for p in amd64 arm64; do
  docker buildx build --platform linux/$p \
    --build-arg CEPH_DEB_REPO=https://mirrors.tuna.tsinghua.edu.cn/ceph/debian-nautilus \
    --build-arg PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple \
    -t $R:v1.6.1-$p --push .
done
docker manifest create --insecure --amend $R:v1.6.1 $R:v1.6.1-amd64 $R:v1.6.1-arm64
docker manifest push --insecure $R:v1.6.1

# 只在本机构建（单架构）时仍可用 docker build
docker build -t hub.ecns.io/migration/openstack-vm-migration:v1.6.1 .

kubectl -n migrate set image deployment/openstack-vm-migration-deployment \
  openstack-vm-migration-container=hub.ecns.io/migration/openstack-vm-migration:v1.6.1
kubectl -n migrate rollout status deployment/openstack-vm-migration-deployment --timeout=180s
```

跨架构构建的前置条件：构建机需要注册 binfmt 才能跑 arm64 的构建步骤
（`uname -m` 就是 arm64 的构建机不需要）：

```bash
docker run --privileged --rm tonistiigi/binfmt --install arm64
```

Dockerfile 按 buildx 注入的 `TARGETARCH` 选择 bionic 的 amd64/arm64 ceph 包与
对应的多架构库目录（`x86_64-linux-gnu` / `aarch64-linux-gnu`），两套 SHA256
都固定；老式构建器没有 `TARGETARCH` 时退回 `dpkg --print-architecture`，
因此 `docker build` 仍然可用。只提供 amd64/arm64 两种架构，
`--platform linux/riscv64` 之类不支持的架构会在构建早期直接报错退出。

镜像把数据面的 `rbd` 固定为 Ceph **Nautilus 14.2.22**，与源/目标集群同代。
不能用 bookworm 自带的 `ceph-common`（16.2 Pacific）：Pacific 客户端解析 Nautilus
的 OSDMap 增量会命中
`./src/osd/OSDMap.cc: FAILED ceph_assert(q != removed_snaps_queue.end())` 并直接
SIGABRT，表现为增量迁移时 `export-diff` 与 `import-diff` 在同一秒一起崩溃。
构建按 SHA256 固定下载 deb，慢链路可用镜像站覆盖（ceph 包与 pip 依赖各一个
build arg，默认分别是官方源 `download.ceph.com` 与 `pypi.org`）：

```bash
docker build \
  --build-arg CEPH_DEB_REPO=https://mirrors.tuna.tsinghua.edu.cn/ceph/debian-nautilus \
  --build-arg PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple \
  -t hub.ecns.io/migration/openstack-vm-migration:v1.6.1 .
```

发布后确认客户端版本（应为 `ceph version 14.2.22 ... nautilus`），两个架构
都要看（`--platform` 缺省取本机架构）：

```bash
kubectl -n migrate exec deploy/openstack-vm-migration-deployment -- rbd --version
docker run --rm --platform linux/arm64 \
  hub.ecns.io/migration/openstack-vm-migration:v1.6.1 rbd --version
docker manifest inspect --insecure \
  hub.ecns.io/migration/openstack-vm-migration:v1.6.1 | grep architecture
```

镜像内不含 `tests/`、`docs/` 与 `uploads/`（见 `.dockerignore`），`uploads/`
是 hostPath，重启不会丢作业状态与中转机台账。

### 常驻中转机（persistent 模式）额外要求

常驻节点池需要主密钥来加密云凭据。**不配置也能跑**：平台会在首次使用时
自动生成 `uploads/relay-master-key`（0600）并一直复用。生产环境建议改为
注入环境变量，把密钥与密文分开存放：

```bash
kubectl -n migrate create secret generic migrate-relay-secrets \
  --from-literal=relay-secret="$(head -c 32 /dev/urandom | base64)" \
  --from-literal=master-key="$(head -c 32 /dev/urandom | base64)" \
  --dry-run=client -o yaml | kubectl apply -f -
```

Deployment 注入（两个值都必须是 32 字节的 base64/hex）：

```yaml
env:
  - name: MIGRATION_RELAY_SECRET
    valueFrom:
      secretKeyRef:
        name: migrate-relay-secrets
        key: relay-secret
  - name: MIGRATION_SECRET_KEY
    valueFrom:
      secretKeyRef:
        name: migrate-relay-secrets
        key: master-key
  # 可选：中转机回连平台地址，缺省时用「中转机资源」页里的池参数
  - name: MIGRATION_RELAY_PLATFORM_URL
    value: "https://migrate.example.com:19099"
```

`MIGRATION_SECRET_KEY` 丢失会导致全部云凭据不可解密、节点令牌校验失败，
必须纳入备份；同理 `uploads/relay-master-key`（自动生成时）要随 uploads
一起持久化。`MIGRATION_RELAY_SECRET` / `uploads/relay-secret` 是节点令牌
签名密钥，规则完全一样：未配置时首次启动自动生成 0600 文件。

建机失败的处置规则（避免中途卡死与资源堆积）：

- 中转机起来后 cloud-init 会带节点令牌请求 `/api/relay/bootstrap`。该接口
  必须返回 200；返回 401 说明平台侧令牌校验没通过（例如清单/凭据没装配
  上），此时 agent 装不上、节点永远不会注册。
- 作业提交时的池预热：建机后等待 agent 注册，注册不上会删除这台机器并重试
  （默认 2 次，`ensure_pool(attempts=...)`），仍失败则**作业直接失败**，
  不会继续关机、建卷、拷贝。
- 作业中途扩容：同一规则，`SchedulerConfig.node_create_attempts`（默认 2）
  控制重试次数，失败的中转机立即从清单和云上删除，不占用建机额度。
- 巡检会回收 `provisioning` 且从未注册成功、创建超过
  `MIGRATION_RELAY_REBUILD_SECONDS`（默认 600s）的残留节点。
- 目标机建机失败时按 `instance.fault` 分类：只有「平台残留锁」会硬删失败
  实例并换计算节点重试一次，其余错误直接上抛；删除走 `force`，软删除云上
  会明确提示实例/启动卷会滞留回收窗口。

### 中转机资源页

入口在侧边栏「配置 / 中转机资源」。日常迁移不需要进这一页：提交一次
`中转机 · 全量`（常驻模式）作业就会自动加密保存租户凭据、写入池建机参数并
创建节点，之后按槽位自动扩缩容。这一页只有两个动作，且都不需要手填参数——
池与节点的身份、AZ、槽位/节点数、底线全部由 `/api/relay/pools` 与
`/api/relay/nodes` 带出，租户 key（`<auth_url>|<project>`）在页面上只显示成
短名（如 `opsl2`）：

- **扩容**：池行点「＋ 扩容 1 台」，按该池已保存的建机参数新建一台并等它注册
  （节点数到 `max_nodes` 时按钮自动禁用）；
- **清理**：池行点「－ 缩容 1 台」删掉池里最新创建的空闲节点；个别异常节点
  可在节点行点「删除」（硬删云主机 + 启动卷 + 浮动 IP + 端口）。在途任务没
  结束时会返回 409「节点仍有在途任务，请先 drain」，等任务收尾再试。

缩容到池底线（`min_nodes`）以下时页面先弹确认，再自动把底线一并降到目标值
（`PUT /api/relay/pools/profile` → `POST /api/relay/pools/scale`），所以不需要
手工填 `min_nodes`。注意底线只决定"巡检不再自动重建"：作业表单里的
「常驻节点数（缩容底线）」仍决定提交常驻作业时的预热台数，要彻底不再重建就
把它也填 0。要连同建机参数/租户凭据一起清掉，仍需走 API：
`DELETE /api/relay/pools/profile`、`DELETE /api/relay/tenants`。

> 平台重启会把未完成作业判失败，但槽位租约只有 `RelayRuntime.finish()` 会释放，
> 残留的 active 记录会让节点永远 busy（删不掉、也调度不出去）。巡检会按
> `MIGRATION_RELAY_LEASE_GRACE_SECONDS`（默认 300s）兜底回收"作业已不在运行"
> 的租约并按租约台账回算槽位，不需要人工干预。

## 增量迁移故障排查（rbd）

排查前先记住两件事：**RBD 映像名不是虚拟机名**，而是 Cinder 卷 UUID 在
Ceph 侧的映射名（常见 `volume-<volume-uuid>`，也有的环境直接用 `<uuid>`；
以日志「卷映射」里的实际名称为准，暂存卷再加 `-mig-stage` 后缀）；**cron 之外的
`rbd --conf` 必须写成 Pod 内的绝对路径**，否则报
`global_init: unable to open config file from search list ...`。

```bash
POD=$(kubectl -n migrate get pod -l app=openstack-vm-migration -o name | head -1)
JOB=<job_id>                      # 形如 cb53115c5c35
D=/app/uploads/$JOB               # 每个 job 一份 source/target_ceph.conf
SRC=volumes/<日志里「卷映射」的源 RBD 名>
STAGE=volumes/<日志里「卷映射」的目标 RBD 名>-mig-stage
DST=volumes/<日志里「卷映射」的目标 RBD 名>

# 0. 数据面客户端必须与集群同代（14.2.22 nautilus）
kubectl -n migrate exec $POD -- rbd --version
# 1. 源端快照是否还在（迁移中的 mig-* 应存在，跑完会被清理）
kubectl -n migrate exec $POD -- rbd --conf $D/source_ceph.conf snap ls $SRC
# 2. 暂存卷布局与快照：增量跑完基线后 snapshot_count 必须 >0，且包含 mig-<job>-0
kubectl -n migrate exec $POD -- rbd --conf $D/target_ceph.conf info $STAGE
kubectl -n migrate exec $POD -- rbd --conf $D/target_ceph.conf snap ls $STAGE
# 3. 目标卷信息（换入成功后只剩一个无快照的卷）
kubectl -n migrate exec $POD -- rbd --conf $D/target_ceph.conf info $DST
# 4. 源/目标是否指向同一个 Ceph（跨云时必须不同 fsid/mon_host）
kubectl -n migrate exec $POD -- md5sum $D/source_ceph.conf $D/target_ceph.conf
```

判读要点：第 0 步若显示 `16.2.x pacific`，说明镜像里的客户端与 Nautilus 集群跨代，
一旦 mon 推送带 `removed_snaps` 的 OSDMap 增量就会
`FAILED ceph_assert(q != removed_snaps_queue.end())`；第 2 步 `snapshot_count: 0`
就是增量失败的直接原因（见下一条注意事项）；
第 2 步的 `order/stripe unit/stripe count` 必须与第 1 步对应的源卷一致，否则
换入前会被布局校验拒绝。

**先看退出码再下结论**：`rc=110` 是命令超时（集群慢），`rc=16` 是 EBUSY
（映像还有 watcher，说明正被别的进程用着），`rc=2` 才是"映像/快照不存在"，
负退出码表示被信号打死（`-6` = SIGABRT，Ceph 客户端命中断言时就是这样）。
因此 `rbd info` 这类探测命令一旦超时或 EBUSY，**不能**当成"卷不存在"：曾经
把所有探测失败都当成"目标暂存卷不存在，无法应用增量 diff"，集群抖动一次就把
本来能续跑的增量任务判死。现在的实现只对真正的不存在放行，其余情况记 WARNING
并把 rbd 的 stderr 一起打出来。

## 注意事项

- **RBD 拷贝失败看哪一行**：两端都会打印
  `rbd 拷贝失败 export_rc=.. import_rc=.. import 先退出=.. export_stderr=.. import_stderr=..`。
  `import 先退出=True` 时 `export_rc=-15` 是本进程 `terminate()` export 造成的
  假象，真实原因在 `import_stderr`；若 export 先自己失败（例如源快照不存在），
  则先报 export，此时 import 的报错多半只是读到截断的流。报错时抛出的
  `CalledProcessError` 指向的也是判定出来的根因那一端；
- **增量迁移的基线快照**：`rbd import-diff` 只会把增量合并进目标，并校验 diff
  头的起始快照必须已存在于目标卷。全量 `rbd export | rbd import` 建出来的暂存
  卷没有任何快照，因此基线拷贝完成后必须补一条同名快照
  （`rbd snap create <pool>/<stage>@<mig-<job>-0>`），否则第一轮增量会立刻以
  `start snapshot '...' does not exist in the image` 失败，源端只能看到
  `Broken pipe`/`rc=-15`。代码已在基线拷贝后自动补建，并在每轮增量前预检；
  换入目标卷前会清空暂存卷上的 `mig-*` 快照，最终卷仍保持无快照。
  完整的链路是 `...@mig-<job>-0` 为基线、之后每轮 `--from-snap mig-<job>-N`
  → `mig-<job>-N+1`，日志里的 `增量预估 mig-…-1..mig-…-2` 就是这个推进顺序；
  任何一环缺失（源端快照被 GC 回收、暂存卷被误删）都会让这一轮的
  `export-diff`/`import-diff` 直接失败；
- **残留暂存镜像由谁清**：`<target>-mig-stage` 只在校验通过后被 `rename` 换入，
  而失败/取消的任务走不到这一步；它的名字又由目标卷 UUID 决定，每次迁移都会
  新建目标卷，所以旧名字再也匹配不到，只能靠两处显式回收——卷级失败清理
  （`on_failure` 删源快照 + 删暂存镜像）与服务启动时的后台 GC
  （`sweep_orphan_stages`，删除目标池里不属于运行中任务的 `*-mig-stage`）。
  判断"是否运行中"不能只看任务状态：出现过任务已标成 `completed`、而某个卷还停在
  `pending`/`copying` 的窗口——基线全备期间卷状态本来就还是 `pending`
  （`seed_volume` 跑完才置 `copying`）——此时删掉暂存镜像会让迁移随即报
  "目标暂存卷 … 不存在"。所以只要任务里还有卷没落终态（`success`/`failed`）
  或工作线程还活着，该任务的暂存镜像与源端 `mig-*` 快照一律不回收（GC 下一轮
  再看）。相反，VM 失败清理会把卷落成 `failed`，进程重启时也会把残留的
  `pending`/`copying` 卷落成 `failed`，保证真正的残留最终能被回收。
  删除暂存镜像前会先 `snap purge`，因为带快照的 `rbd rm` 会以 rc=39 失败；
  也正因为会先 purge，更不能对在飞的暂存镜像动手——purge 会把它这一轮的
  基线快照删掉，后续增量立刻缺起始快照；
  回收动作里的 EBUSY（rc=16）与信号退出（rc<0）都按"稍后再试"降级为 WARNING，
  不再刷 ERROR 掩盖真正的原因；
- OpenStack 项目名在域内唯一、跨域可同名，因此页面提供“载入项目”：
  选择后自动填入项目 UUID，后续创建卷/VM 都按 UUID 定位项目，避免同名
  `admin` 落到错误项目导致“配额为 0”的问题；后端在仅填项目名时也会尝试
  用 `GET /v3/auth/projects` 自动解析为 UUID，同名无法唯一确定时会报错并
  列出候选 UUID，不会静默选错；
- 源与目标 OpenStack/Ceph 必须能被运行本服务的节点访问；
- RBD 名默认自动探测 `volume-<uuid>` 与 `<uuid>`，执行前会通过 `rbd info`
  校验存在性和卷大小；环境命名规则不同时，可在环境档案/向导的「源 RBD 名模板」
  或「目标 RBD 名模板」里配置，例如 `volume-{volume_id}`、`{volume_id}` 或
  `cinder-{volume_id}`。模板留空表示自动探测；
- RBD 导入后不迁移快照与克隆关系，仅迁移当前卷数据；
- Job 状态保存在进程内，进程/容器重启后运行中任务会中断；
- 源 VM 成功后不会被自动删除，请人工确认后再下线。
