# 周视 Linux ADB 拉流预览与录制客户端 (Windows)

配套 `CheryEhvBsvLinuxService` 的单文件 Windows x64 客户端（`CheryEhvBsvClient.exe`），通过 USB ADB 线拉取 Linux 板周视 H.264 视频流，提供服务检查、拉流自检、实时硬件解码预览与本地 MP4 录制功能。

## 主要特性

1. **单 exe 即拿即用**：内置 Windows `adb.exe`、`AdbWinApi.dll`、`AdbWinUsbApi.dll`（优先使用系统 PATH 或同级目录的 ADB，缺失时自动释放内置版本），无需安装 Python / FFmpeg / Node.js。
2. **端口与监听 IP 兼容**：
   - 默认支持 `0.0.0.0`（或 `127.0.0.1`），通过原生 `adb forward` 转发 `48765`（HTTP 控制）与 `48766`（TCP 视频流）。
   - 若 Linux 服务绑定在固定内网 IP（如 `192.168.x.x`），在界面填入该 IP 后自动通过板端 Python3 启动轻量 TCP 桥接并转发，无需修改板端服务代码。
3. **服务状态检查与拉流自检**：
   - 检查 ADB 连通性、`GET /status`、`GET /cameras` 与响应延迟；发现远端残留占用会话时支持一键停止。
   - 「测试拉流」执行完整短会话（`start` → `subscribe` → 校验 `config`、首帧 IDR、连续帧序号与时间戳 → `stop` → 核对 `end` 包）。
4. **预览与录制完全解耦、互不干扰**：
   - 实时预览使用 Windows 自带 Edge / Chrome 的 WebCodecs 硬解渲染，非阻塞丢帧，绝不拖慢录制写盘。
   - 可先预览再随时切入/结束录制（预览不断流），也可在录制期间自由关闭/重新开启预览（录制写盘不中断）。
   - 纯 Go 原生封装标准 `.mp4` 并附带 `.json` 元数据，异常断流时自动保留 `_INTERRUPTED.mp4` 并明确提示原因。

## Windows 直接运行

将 `dist/CheryEhvBsvClient.exe` 拷贝到 Windows 10/11 电脑，插好 Linux 板 USB ADB 线后**双击运行**即可自动弹出操作窗口。录制文件默认保存在 exe 同级的 `recordings/` 目录。

## 重新编译

在 macOS / Linux 下直接交叉编译 Windows x64 单文件 exe：

```bash
bash build.sh
```

产物位于 `dist/CheryEhvBsvClient.exe`。
