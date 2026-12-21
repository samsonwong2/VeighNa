# VeighNa

本机基于 [vnpy](https://github.com/vnpy/vnpy) 4.5.0 的 ETF 行情和报警脚本。

- `examples/`：新浪行情网关、自选列表监控、飞书通知
- `docs/`：WSL 启动方式和报警方案笔记

`vnpy/` 是官方仓库的子模块，指向未修改的 4.5.0 检出。克隆时带上子模块：

```bash
git clone --recurse-submodules https://github.com/samsonwong2/VeighNa.git
```

飞书 webhook 放在 `examples/feishu.json`，格式见 `examples/feishu.json.example`。

图13 盯 159980：

```bash
python examples/watch_etf.py --fig13
```

开盘前读取 `/home/huangtuo/temp/plotly_outputs/{上一交易日}_from_listing/` 里的 SZ159980 前复权页面，按截至昨日的 5 日路径外推，固定当天的 P75 下轨和 P95 上轨。上一交易日按工作日回推，不读当晚才更新的 `calendars/day.txt`。新浪每 5 秒取一次。飞书报告开盘卡，以及每条轨上观测到的上穿、下穿和再次触及；日高低证明碰过、但采样没看到穿越时，标成区间补报。模拟账每天最多一轮，消息都写明非成交。5 秒快照还原不了两次采样之间的往返。计算轨道需要能导入 `etf_daily` 的研究环境，默认解释器是 `/home/huangtuo/miniconda3/bin/python`，可用环境变量 `FIG13_PYTHON` 改掉。

分层盯盘：

```bash
python examples/benchmark_etf_watch.py --minutes 30
python examples/watch_etf_pool.py
python examples/watch_etf_pool.py --listing --notify
```

`watch_etf_pool.py` 默认只观察，不向飞书发消息。确认后再加 `--notify`。`--listing --notify` 只盯上一交易日 `plotly_outputs/{日期}_from_listing/` 里有页面的标的，今天对应 67 只，全部每 5 秒跟踪，触价逐条发飞书。15:00 后的收盘汇总只发给当天触及过轨道的标的。候选池来自本地基金清单里仍有最近日线的沪深 ETF。重点名单在 `examples/etf_pool_focus.csv`，扫描规则在 `examples/etf_pool_rules.csv`。全池默认 60 秒一轮，重点默认 5 秒一轮。交易日用预发布日历 `day_future.txt`，不用当晚才更新的基金 `day.txt`。图13 轨道只对上一交易日上市页面里有的标的计算；当日模拟只给已确认 T+0 的重点标的。

本机离线回放走真实 `EventEngine` 和 `BaseGateway.on_tick`。30 分钟分层流量共 46500 条，重点从接收到规则判断的 P99 约 20 毫秒；开盘 1000 条突发约 0.08 秒处理完。触价结果与单线程回放一致。这些数字不含行情源延迟和飞书耗时。

2026-12-20 周日休市时抽测新浪：5 只和 80 只都能返回，单批大约 3.3 秒，报价时间停在 2026-12-18。交易时段的覆盖率、重复时间戳和限流还没有逐级放量验证，所以还不能承诺 1000 只在开盘时都能按 5 秒重点节奏跟上。若本地回放够快而行情变旧，先换行情源；若事件队列持续积压，再把全池扫描移出 vn.py 进程。
