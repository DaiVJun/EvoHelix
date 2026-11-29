# EvoHelix Interactive Showcase (`demo/`)

**零后端、开箱即用的 EvoHelix 交互式架构与压测审计前端展示台**，支持 **中 / EN 双语切换** 与 **浅色 / 深色主题切换**，可直接部署至 GitHub Pages 或本地一键预览。

所有展示数据均在构建期由 [`scripts/extract-bench-data.mjs`](./scripts/extract-bench-data.mjs) 直接抽取自仓库 [`../bench/results/`](../bench/results/REPORT.md) 的全量 `M0–M8` 归档 JSON，**零编造、可追溯至原始审计产物与 Go 源码行号**。

---

## 页面功能一览

| 视图 | 核心内容 |
| :--- | :--- |
| **架构推演 (`Architecture`)** | 16 节点 4 分区可交互 SVG 拓扑图 + 5 套故障/业务剧本推演（全闭环、Kafka 断网 10s WAL 恢复、参数漂移三级回放、Worker 宕机与 Fencing 拦截、灰度 3.7s 快路径回滚）；点击任意节点可查看源码入口与实测遥测指标 |
| **压测审计 (`Benchmarks`)** | 3 组定制 SVG 对比图（回归加速与代理吞吐、故障接管 SLA、9:1 公平调度与跨模型隔离）、66 行可搜索/筛选的六维审计指标表、`M0–M8` 单套件下钻与原始 `report.json` 片段检视，以及诚实的测试环境与工程边界说明 |
| **排障复盘 (`Bottlenecks`)** | 压测暴露并修复的 4 个真实生产级瓶颈（`http.Transport` 泄漏、`Workiva/RingBuffer` 假满丢包、回放双重 Redis RTT、令牌桶边界 429）的 Before/After 量化对比、四步复盘与对应 Go/Lua 修复代码段 |
| **链路闭环 (`Trace Lineage`)** | 基于 `M8` 真实 `trace_id`（`c3193c5938584c89bc67ac21f4e31d7b`）的 6 阶段 W3C 链路瀑布流（支持入口缩放）、6 个 Prometheus 目标状态与传播上下文属性检视器 |

---

## 界面预览

### 1. 架构推演（浅色模式 · S2 Kafka 断网 10s）
![Architecture Light Mode](./screenshots/architecture-light.png)

### 2. 架构推演（深色模式 · S5 灰度故障秒级回滚）
![Architecture Dark Mode](./screenshots/architecture-dark.png)

### 3. 压测审计（M0–M8 全景与六维指标表）
![Benchmarks Overview](./screenshots/benchmarks.png)

### 4. 排障复盘（4 个压测驱动的生产级瓶颈修复）
![Production Bottlenecks Postmortem](./screenshots/bottlenecks.png)

### 5. 链路闭环（M8 真实 W3C Trace 瀑布流）
![W3C Trace Lineage](./screenshots/trace-lineage.png)

---

## 本地启动与构建

> 环境要求：Node.js `18+`（推荐 `20+`），需位于 `EvoHelix` 仓库根目录下的 `demo/` 中，以便抽取脚本读取 `../bench/results/`。

```bash
cd demo
npm install

# 本地开发预览（启动前自动执行 npm run extract 同步最新基准数据）
npm run dev

# 构建静态生产包（输出至 demo/dist/，采用相对路径 ./assets/，可直接发布 GitHub Pages）
npm run build

# 预览生产构建结果
npm run preview
```

如果只需要单独校验基准数据抽取，可运行：

```bash
npm run extract
```

---

## 目录结构

```text
demo/
├── index.html                  # 入口 HTML
├── vite.config.js              # Vite 配置（base: './'，兼容子路径与 GitHub Pages）
├── package.json                # 依赖与构建脚本（含 predev/prebuild 自动抽取）
├── scripts/
│   └── extract-bench-data.mjs  # 从 ../bench/results/ 抽取真实 M0–M8 审计 JSON
├── screenshots/                # README 展示截图
└── src/
    ├── main.jsx                # 应用入口与路由壳层
    ├── ui.jsx                  # 共享 UI 组件、语言/主题上下文
    ├── styles.css              # 浅色/深色主题变量与样式系统
    ├── data/
    │   ├── benchData.generated.json  # 抽取生成的审计数据集
    │   ├── measurements.js           # 压测指标与瓶颈复盘视图模型
    │   └── playbooks.js              # 5 套架构与混沌推演剧本定义
    └── views/
        ├── Architecture.jsx    # 架构推演主视图与步骤/节点检查器
        ├── Topology.jsx        # 16 节点 4 分区可交互 SVG 拓扑图
        ├── Benchmarks.jsx      # M0–M8 压测审计与套件下钻视图
        ├── Charts.jsx          # 3 组定制 SVG 对比图表
        ├── Bottlenecks.jsx     # 4 个生产级瓶颈排障复盘视图
        └── Lineage.jsx         # M8 W3C 链路闭环瀑布流视图
```
