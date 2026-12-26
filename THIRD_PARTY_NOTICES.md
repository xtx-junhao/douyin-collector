# 原始声明、依赖与署名

[项目首页](README.md) · [依赖清单](requirements.txt) · [本项目许可](LICENSE)

开源版 `1.3.1-source.1` 以 Windows 1.3.1 的应用源码为基础。根目录的 MIT 许可证适用于本项目自有代码、文档和合成示例。外部软件、原始声明、平台商标和网站内容分别受各自的条款约束。

## 随本版保留的原文

- [原 Windows 包第三方声明](licenses/ORIGINAL_NOTICES.txt) 按原始字节保留。内文的 “This distribution”、`runtime/` 和 `engine/vendor/` 指当时的 Windows 包。当前源码包不含这些运行库或签名代码。
- [Apache License 2.0 原文](licenses/Apache-2.0.txt) 来自原包的 `engine/vendor/UPSTREAM_LICENSE`，为保留历史来源一并附上。原声明署名为 [Evil0ctal/Douyin_TikTok_Download_API](https://github.com/Evil0ctal/Douyin_TikTok_Download_API)，来源路径 `src/dtk/signing/native`。原包保留了上游的两个实现文件，头注还介绍了更早实现的来源变化。本地保存的上游文件树中还列有独立的 NOTICE，旧包未发现其原文。导入时的准确提交和完整沿革仍未确认。本版未分发这两个文件、旧签名适配器或其移植版本。现有独立的评论页面读取代码不调用它们。

## 运行时可选组件

以下版本用于说明来源和核对环境。链接指向相应项目或版本页。此源码包没有嵌入解释器、wheel、浏览器、驱动、证书包或依赖源码。版本列出不等于已在本版做联网联调。

| 名称与来源 | 许可标识或提供方条款 | 用途 |
| --- | --- | --- |
| [CPython 3.12.14 · Python Software Foundation](https://docs.python.org/3.12/license.html) | PSF License 及发行版附带声明 | 主程序、SQLite 和标准库。离线演示和面板服务使用标准库。 |
| [Microsoft Edge](https://www.microsoft.com/edge) | Microsoft 单独提供的软件条款 | 使用系统已有浏览器。面板可由本机浏览器打开，可见采集线路依赖 Edge。 |
| [openpyxl 3.1.5](https://pypi.org/project/openpyxl/3.1.5/) | MIT | XLSX 读写 |
| [et-xmlfile 2.0.0](https://pypi.org/project/et-xmlfile/2.0.0/) | MIT | openpyxl 的 XML 写入依赖 |
| [Playwright 1.63.0 · Microsoft](https://pypi.org/project/playwright/1.63.0/) | Apache-2.0 | Python 浏览器控制。其驱动、所含组件和浏览器另有声明。 |
| [pyee 13.0.1 · Josh Holbrook](https://pypi.org/project/pyee/13.0.1/) | MIT | 浏览器事件 |
| [greenlet 3.5.6](https://pypi.org/project/greenlet/3.5.6/) | MIT AND PSF-2.0 | Playwright 依赖 |
| [typing-extensions 4.16.0](https://pypi.org/project/typing-extensions/4.16.0/) | PSF-2.0 | 类型支持 |
| [curl-cffi 0.16.3](https://pypi.org/project/curl-cffi/0.16.3/) | MIT，另见其第三方声明 | 公开详情和可选媒体请求。项目另列 httpx 等来源，原生库和具体 wheel 需要分别核对。 |
| [certifi 2026.7.22](https://pypi.org/project/certifi/2026.7.22/) | MPL-2.0 | Mozilla 根证书集合 |
| [cffi 2.1.1](https://pypi.org/project/cffi/2.1.1/) | MIT-0 | Python 和原生库接口 |
| [pycparser 3.11](https://pypi.org/project/pycparser/3.11/) | BSD-3-Clause | C 语法解析 |

## 历史组件和素材

原声明还列出 [f2 0.0.1.7 · Johnserf-Seed](https://pypi.org/project/f2/0.0.1.7/)（Apache-2.0）。源码版未使用或附带该包及其浏览器凭据读取依赖。旧版打包、设备授权、图标转换工具及 Windows 发行材料未包含。

面板 HTML、内嵌样式与脚本沿用原应用并作源码版调整。`engine/app.svg` 沿用项目绘制的几何图标。`docs/fields.png` 是本版离线面板在合成环境中的截图。示例名单与返回值均为合成。未附第三方字体文件、平台标志、真实头像、视频、评论、排行名单或旧宣传素材。

若将来制作二进制安装包，应对实际构建产物重新列出第三方文件、完整许可原文、署名、变更与所需的源码提供方式。此处核查范围仅为本次源码包。
