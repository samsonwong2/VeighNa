# 在 WSL 里启动 VeighNa Trader，并在 Windows 桌面看到窗口

这台环境是 Ubuntu 22.04 的 WSL2，已经带了 WSLg。Linux 里的 Qt 窗口会直接出现在 Windows 桌面上，不用再安装 VcXsrv 或其他 X 服务器。

vnpy 4.5.0 的源码在 `vnpy/`，可编辑安装在本目录的虚拟环境 `.venv`。

## 启动主界面

在 WSL 终端执行：

```bash
source /home/huangtuo/VeighNa/.venv/bin/activate
export QT_QPA_PLATFORM=wayland
cd /home/huangtuo/VeighNa/vnpy
python - <<'PY'
from vnpy.event import EventEngine
from vnpy.trader.engine import MainEngine
from vnpy.trader.ui import MainWindow, create_qapp

qapp = create_qapp()
event_engine = EventEngine()
main_engine = MainEngine(event_engine)
window = MainWindow(main_engine, event_engine)
window.show()
qapp.exec()
PY
```

窗口标题是 VeighNa Trader。关掉窗口后，这条命令结束。

这段只用已经安装的 vnpy 本体，能先把主界面弹出来。里面还没有 CTP 接口、CTA 策略、回测和数据管理这些扩展模块。

## 不要直接跑示例脚本

`vnpy/examples/veighna_trader/run.py` 现在起不来。它会加载这些还没安装的包：

- `vnpy_ctp`
- `vnpy_ctastrategy`
- `vnpy_ctabacktester`
- `vnpy_datamanager`

缺任何一个，进程都会在窗口出现之前退出。

## 为什么要设置 Wayland

不设置 `QT_QPA_PLATFORM` 时，Qt 默认加载 xcb 插件，并报错退出：

```text
qt.qpa.plugin: From 6.5.0, xcb-cursor0 or libxcb-cursor0 is needed to load the Qt xcb platform plugin.
```

Ubuntu 22.04 的软件源里没有 `libxcb-cursor0`，这个包从 Ubuntu 23.04 才开始提供，所以 `sudo apt install libxcb-cursor0` 会显示 `Unable to locate package libxcb-cursor0`。

当前系统的 Wayland 可以创建 Qt 应用，因此启动前加上：

```bash
export QT_QPA_PLATFORM=wayland
```

这个变量只对当前终端有效。新开一个终端要再执行一次，或者把它写进 `~/.bashrc`。
