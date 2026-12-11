# VeighNa

本机基于 [vnpy](https://github.com/vnpy/vnpy) 4.5.0 的 ETF 行情和报警脚本。

- `examples/`：新浪行情网关、自选列表监控、飞书通知
- `docs/`：WSL 启动方式和报警方案笔记

`vnpy/` 是官方仓库的子模块，指向未修改的 4.5.0 检出。克隆时带上子模块：

```bash
git clone --recurse-submodules https://github.com/samsonwong2/VeighNa.git
```

飞书 webhook 放在 `examples/feishu.json`，格式见 `examples/feishu.json.example`。
