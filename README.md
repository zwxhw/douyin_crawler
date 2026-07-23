# 抖音财经博主视频采集工具

> Playwright API 拦截模式 — 绕过反爬，批量采集抖音博主视频内容

## 🎯 功能

- **API 拦截**：不解析 DOM，直接拦截抖音 Web API 响应
- **批量采集**：支持 TOP100/500 博主列表批量抓取
- **数据导出**：视频标题、文案、点赞、评论、发布时间 → Excel
- **自动翻页**：模拟滚动触发懒加载

## 🚀 快速开始

```bash
pip install playwright pandas openpyxl
playwright install chromium

# 采集指定博主
python 抖音视频_v2.py
```

## 📁 输出

- `抖音财经TOP*博主_原始视频.xlsx` — 原始视频数据
- `抖音财经TOP*博主_观点分析.xlsx` — NLP 观点提取
- `抖音财经TOP*博主_观点汇总.xlsx` — 汇总统计

## 🔧 核心方法

**API 拦截模式**（而非 DOM 解析）：
1. 启动 Chromium + Playwright
2. 拦截抖音 Web API 请求
3. 直接读取 JSON 响应
4. 无需处理反爬 DOM 混淆

这个方法论对所有社交平台采集都适用。

## ⚠️ 免责声明

仅用于研究学习，请遵守平台 ToS 和 robots.txt。

## 📄 License

MIT
