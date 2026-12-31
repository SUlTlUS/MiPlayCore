<div align="center">

# MiPlayCore

**跨平台、零外部依赖的纯 Rust MiPlay 音频投送内核**

![Language](https://img.shields.io/badge/Language-Rust%20(Pure%20std)-DEA584?style=flat-square&logo=rust)
![Dependencies](https://img.shields.io/badge/Dependencies-Zero-2EA44F?style=flat-square)
![Platform](https://img.shields.io/badge/Platform-OS--Agnostic-0078D4?style=flat-square)
![ABI](https://img.shields.io/badge/ABI-Rust%20%2B%20C%20ABI-555555?style=flat-square)
![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg?style=flat-square)

[简介](#简介) · [设计原则](#设计原则) · [能力状态与验证](#能力状态与验证) · [构建与测试](#构建与测试) · [生态项目](#miplay-生态项目)

</div>

---

## 简介

**MiPlayCore** 是一个与操作系统和界面完全解耦的音频投送协议内核，专为上层桌面端、移动端或嵌入式客户端提供统一的设备发现、会话协商、低延迟音频传输、媒体加密、延迟反馈与多房间分发能力。

它既是 [MiPlayForWindows](https://github.com/SUlTlUS/MiPlayForWindows) 的核心引擎，也可通过 Rust 库或标准 C 接口被任意平台与语言集成。

> 本项目为社区独立开发的开源项目，与小米公司无隶属或背书关系。

## 设计原则

- **零第三方依赖**：仅依赖 Rust 标准库（`std`），无外部 crate，供应链干净、构建轻量且易于审计。
- **平台无关**：不包含任何 Windows / Android / macOS 特定代码，音频采集、编码器选择与系统界面全部留给宿主层。
- **双形态集成**：同时产出 Rust 原生库（`rlib`）与异常安全的 C 共享库（`cdylib`），方便在 .NET、Kotlin/JNI、Swift、C/C++ 等环境中接入。
- **可独立验证**：内置完整的自动化回环测试套件，脱离真实音箱即可验证主要会话流程与边界条件。

## 能力状态与验证

> **状态说明**
> - ✅ **已实机验证**：已随宿主端在真实小米音箱上验证通过
> - 🧪 **已实现（自动化回环通过，待更多真机验证）**：已完成内核实现并通过回环测试，但尚需在更多型号与固件上验证兼容性

| 能力领域 | 状态 | 说明 |
| --- | :---: | --- |
| 局域网设备发现辅助能力 | ✅ | 支撑宿主端识别可用设备与协议能力 |
| 单音箱 MiPlay 会话与音频投送 | ✅ | 已在小米音箱 LX06（`1.94.13` / `1.94.41`）上实机验证 |
| 自适应音频格式协商 | ✅ | 根据接收端能力自动选择合适的音频格式，并支持旧版兼容回落 |
| 实时延迟遥测与自适应缓冲 | 🧪 | 接收端延迟上报解析与缓冲建议计算，已通过回环测试 |
| 媒体流加密传输 | 🧪 | 已实现加密会话与数据保护流程，待更多真机固件验证 |
| 多种音频封装支持 | 🧪 | 支持常规及高规格/无损音频格式封装，实际可用性取决于宿主编码器与音箱固件 |
| 控制通道与安全认证加解密 | 🧪 | 已实现双向控制会话与安全消息加解密，待更多机型验证 |
| 时钟同步与迟到加入回放 | 🧪 | 支持多端时钟漂移估计与短时历史音频缓冲 |
| 多房间广播与混排隔离 | 🧪 | 支持向多个目标并发分发与运行时独立控制 |
| DLNA 兼容音频流服务 | 🧪 | 为非 MiPlay 设备提供基础流媒体回落能力 |
| 近场发现与交接状态机 | 🧪 | 已内置蓝牙 / UWB / 点对点连接相关的纯协议状态机，需由宿主提供硬件适配 |

## 接入已协商的多音箱会话

从 ABI 2.0 起，组会话接口统一使用 `miplay_group_session_*` 前缀。客户端和动态库须一起更新。

宿主可在完成握手和静音预热后，通过 `MiPlayGroupSession::attach_live` 注册已有的流。每个成员使用唯一 ID，并传入声道路由标识和下一帧的 PTS（微秒）。同一 Hub 应仅用于同一个音源。音量、暂停、元数据和关闭操作仍由原会话管理。

- 每个成员通过 `broadcast_live` 提交音频帧、PTS 和每声道采样数。同路由、编码、采样率和协议版本的成员共享首个活跃输入。备用输入在原输入暂停、退出或超过 100 毫秒没有提交时接替。将延迟探测帧标记为 `private` 后，只有指定的音箱会收到该帧。
- 每个接收端有独立的三帧发送队列，满时丢弃新帧。返回值为成功入队的成员数，备用输入返回 0 属于正常情况。已预热的成员直接跟随实时流，不额外重放历史。
- 使用 C ABI 时，串行调用同一个 Hub 的 `miplay_group_session_attach_live`、`miplay_group_session_broadcast_live` 与 `miplay_group_session_detach_live`。退出时将 detach 返回的非空句柄在锁外传给 `miplay_group_session_join_writer` 一次，再销毁原会话。全部成员退出后销毁 Hub。

## 构建与测试

前置要求：安装稳定版 Rust 工具链（`rustc` / `cargo`）。

```bash
# 运行全部自动化测试
cargo test --jobs 1

# 构建发布版本（产出 Rust 库与 C ABI 动态库）
cargo build --release
```

## MiPlay 生态项目

| 项目 | 简介 |
| --- | --- |
| [MiPlayCore](https://github.com/SUlTlUS/MiPlayCore) | 跨平台、零依赖的纯 Rust 投送协议内核（本仓库） |
| [MiPlayForWindows](https://github.com/SUlTlUS/MiPlayForWindows) | Windows 11 桌面端客户端 |
| [MiPlayForAndroid](https://github.com/SUlTlUS/MiPlayForAndroid) | Android 伴随客户端 |

## 免责声明

本项目仅供学习、研究与个人局域网音频投送使用，不保证对所有品牌、型号与固件版本的兼容性。项目内涉及的相关名称与商标归其各自所有者所有。

## 许可证

本项目基于 [GNU General Public License v3.0 (GPL-3.0)](LICENSE) 开源发布。
