"""
抖音大盘趋势分析视频爬虫 v4 — 搜视频 + 降噪 + 极速版
======================================================
核心改进:
  - ★ 搜索视频内容（type=general），从视频中自动提取博主，非搜索用户
  - ★ 多层噪声过滤：金融关键词匹配 + 非财经黑名单排除
  - ★ 速度大幅优化：并发 8、减少延迟、跳过 DOM 兜底
  - ★ 新发布的时间优先排序
  - 断点续传：JSON checkpoint，崩溃后可恢复
  - 情感分析加速：预编译正则 + ProcessPoolExecutor 并行

用法:
  cd D:/python233
  python 抖音视频_v2.py
"""

import asyncio
import json
import logging
import os
import random
import re
import shutil
import signal
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Optional

import pandas as pd
from playwright.async_api import (
    async_playwright,
    Page,
    Browser,
    BrowserContext,
    TimeoutError as PlaywrightTimeoutError,
)

# ── 浏览器反检测（不需要 MediaCrawler 模块，纯 Playwright）──

# ==================== 日志 ====================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-5s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("douyin_v2")

# ==================== 配置 ====================
@dataclass
class Config:
    # ★ 预测明日大盘 — 搜索明日/后市相关视频
    search_keyword: str = "明日大盘走势预测"
    search_fallback_keywords: list = field(default_factory=lambda: [
        "明日A股预测", "明日股市预测", "大盘明天怎么走", "明日行情预测",
        "明日走势分析", "明日操作策略", "明天A股走势", "明日市场预判",
        "后市怎么看", "明日方向", "明天大盘", "明日涨跌",
    ])
    target_video_count: int = 10000
    parallel_search: int = 3
    sort_by_time: bool = True          # ★ 新发布的时间优先

    # ★ 噪声过滤
    min_desc_length: int = 0         # 视频文案最短字符数（过短=噪声）
    # 必须包含至少一个金融相关关键词（降低非财经内容噪声）
    finance_filter_keywords: list = field(default_factory=lambda: [
        "大盘", "指数", "A股", "股票", "股市", "行情", "趋势", "涨", "跌",
        "牛市", "熊市", "反弹", "回调", "板块", "基金", "投资", "交易",
        "利好", "利空", "涨停", "跌停", "成交量", "资金", "主力", "散户",
        "上证", "深证", "创业板", "科创板", "北交所", "沪深300",
        "茅台", "宁德", "比亚迪", "券商", "银行", "新能源", "半导体",
        "量化", "技术分析", "基本面", "估值", "财报", "GDP", "CPI",
        "央行", "降息", "加息", "美联储", "政策", "经济",
    ])

    # 并发与限速（★ 加速优化）
    max_concurrent_authors: int = 8    # ★ 同时处理博主数（从 3 提高到 8）
    max_retries: int = 3               # 每人最大重试次数（减少无效重试）
    retry_base_delay: float = 0.5      # 重试基础延迟（从 2s 降到 0.5s）
    retry_max_delay: float = 10.0      # 重试最大延迟
    request_delay: tuple = (0.3, 1.0)  # API 请求间隔范围（秒，加速）

    # 断点续传
    enable_checkpoint: bool = True
    checkpoint_dir: str = "./checkpoints"

    # 情感分析
    sentiment_workers: Optional[int] = None  # None = 自动（CPU 核数）
    sentiment_batch_size: int = 500    # 1万条时每批 500 条

    # 输出
    output_excel: str = "明日大盘预测_观点明细.xlsx"
    output_summary_excel: str = "明日大盘预测_汇总结论.xlsx"
    output_raw_excel: str = "明日大盘预测_原始视频.xlsx"
    autosave_every: int = 30           # 每 N 条视频自动保存一次

    # 浏览器
    headless: bool = False
    viewport_width: int = 1600
    viewport_height: int = 960
    user_agent: str = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/130.0.0.0 Safari/537.36"
    )
    copy_chrome_profile: bool = True
    chrome_profile_dir: Optional[str] = None

    # Cookie 刷新间隔（秒），防止长时运行过期
    cookie_refresh_interval: int = 300


cfg = Config()

# 优雅退出
_shutdown_flag = False

def _signal_handler(signum, frame):
    global _shutdown_flag
    log.warning("收到中断信号，正在优雅退出…")
    _shutdown_flag = True

signal.signal(signal.SIGINT, _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)


# ==================== 工具函数 ====================

async def random_sleep(min_s: float, max_s: float) -> None:
    await asyncio.sleep(random.uniform(min_s, max_s))


def parse_fans_num(fans_str: str) -> float:
    match = re.search(r"[\d.]+", fans_str)
    if not match:
        return 0.0
    num = float(match.group())
    if "亿" in fans_str:
        return num * 100_000_000
    if "万" in fans_str:
        return num * 10_000
    if "千" in fans_str:
        return num * 1_000
    return num


def _fmt_fans(count: int) -> str:
    if count >= 100_000_000:
        return f"{count / 100_000_000:.2f}亿"
    if count >= 10_000:
        return f"{count / 10_000:.1f}万"
    return str(count)


def save_to_excel(data: list[dict], filename: str) -> None:
    if not data:
        log.warning("无数据可保存 → %s", filename)
        return
    df = pd.DataFrame(data)
    df.to_excel(filename, index=False, engine="openpyxl")
    log.info("已保存 %d 条数据 → %s", len(data), filename)


# ==================== Chrome Profile 拷贝 ====================

def _copy_chrome_profile(src_dir: str) -> str:
    """把系统 Chrome 的 User Data 复制到临时目录，避免锁冲突"""
    tmp = os.path.join(os.environ.get("TEMP", os.path.expanduser("~")),
                       "douyin_chrome_profile_v2")
    if os.path.exists(tmp):
        try:
            shutil.rmtree(tmp, ignore_errors=True)
        except Exception:
            pass
    os.makedirs(tmp, exist_ok=True)

    skip_patterns = {"SingletonLock", "SingletonSocket", "Lockfile",
                     "RunningChromeVersion", "Local State",
                     "ShaderCache", "GrShaderCache", "Cache",
                     "Code Cache", "GPUCache", "DawnGraphiteCache",
                     "DawnWebGPUCache", "GraphiteDawnCache",
                     "Safe Browsing", "FileTypePolicies",
                     "FirstPartySetsPreloaded", "OptimizationHints",
                     "OriginTrials", "PrivacySandboxAttestationsPreloaded",
                     "Segmentation", "Subresource Filter",
                     "TrustTokenKeyCommitments",
                     "component_crx_cache", "extensions_crx_cache",
                     "BrowserMetrics", "Crashpad",
                     "Default/Service Worker/CacheStorage",
                     "Default/Service Worker/ScriptCache",
                     "Default/Code Cache", "Default/Cache",
                     "Default/GPUCache", "Default/DawnGraphiteCache",
                     "Default/DawnWebGPUCache", "Default/GraphiteDawnCache",
                     "Default/shared_proto_db",
                     }

    n_copied = 0
    for entry in os.listdir(src_dir):
        if entry in skip_patterns:
            continue
        if entry.startswith("."):
            continue
        src = os.path.join(src_dir, entry)
        dst = os.path.join(tmp, entry)
        try:
            if os.path.isdir(src):
                shutil.copytree(src, dst, ignore_dangling_symlinks=True,
                                ignore=shutil.ignore_patterns(
                                    "SingletonLock", "SingletonSocket",
                                    "Lockfile", "*.lock", "*.tmp"))
            else:
                shutil.copy2(src, dst)
            n_copied += 1
        except Exception:
            pass

    log.info("✓ Chrome 用户数据已复制到临时目录（%d 项）→ %s", n_copied, tmp)
    return tmp


# ==================== 反检测 JS ====================

STEALTH_JS = """
Object.defineProperty(navigator, 'webdriver', { get: () => false });
window.chrome = {
    runtime: {},
    loadTimes: function() {},
    csi: function() {},
    app: {}
};
Object.defineProperty(navigator, 'plugins', {
    get: () => [1, 2, 3, 4, 5]
});
Object.defineProperty(navigator, 'languages', {
    get: () => ['zh-CN', 'zh', 'en']
});
const originalUserAgent = navigator.userAgent;
Object.defineProperty(navigator, 'userAgent', {
    get: () => originalUserAgent.replace(/HeadlessChrome/g, 'Chrome')
});
const origQuery = window.navigator.permissions.query;
window.navigator.permissions.query = (parameters) => (
    parameters.name === 'notifications' ?
    Promise.resolve({state: Notification.permission}) :
    origQuery(parameters)
);
"""


# ==================== 断点管理器 ====================

class CheckpointManager:
    """JSON 格式断点续传，原子写入确保不损坏"""

    def __init__(self, base_dir: str = "./checkpoints"):
        self._base = Path(base_dir)
        self._base.mkdir(parents=True, exist_ok=True)

    def _path(self, keyword: str, kind: str) -> Path:
        safe = re.sub(r"[^\w]", "_", keyword)
        return self._base / f"{kind}_{safe}.json"

    def save(self, keyword: str, kind: str, data: Any) -> None:
        """原子写入：先写 .tmp，再 os.replace"""
        target = self._path(keyword, kind)
        tmp = target.with_suffix(".tmp")
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, default=str)
            os.replace(tmp, target)
        except Exception as e:
            log.warning("保存断点失败 (%s/%s): %s", kind, keyword, e)

    def load(self, keyword: str, kind: str) -> Optional[Any]:
        target = self._path(keyword, kind)
        if not target.exists():
            return None
        try:
            with open(target, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            log.warning("读取断点失败 (%s/%s): %s", kind, keyword, e)
            return None

    def clear(self, keyword: str, kind: str) -> None:
        target = self._path(keyword, kind)
        if target.exists():
            target.unlink()

    def clear_all(self, keyword: str) -> None:
        for kind in ("search", "progress"):
            self.clear(keyword, kind)


# ==================== 噪声过滤器 ====================

# 预编译金融关键词（白名单）
_FINANCE_FILTER_RE: re.Pattern = re.compile("|".join(
    re.escape(w) for w in sorted(cfg.finance_filter_keywords, key=len, reverse=True)
))

# 明显非财经的噪声模式（简化版，只用单层匹配，不用复杂断言）
_NOISE_BLACKLIST_RE = re.compile(
    "|".join([
        r"搞笑日常", r"剧情演绎", r"美女直播", r"跳舞视频", r"唱歌表演",
        r"美食探店", r"旅游vlog", r"宠物日常", r"萌娃日常",
        r"带货直播", r"探店打卡", r"变装视频", r"挑战赛",
        r"日常vlog", r"情侣日常",
    ])
)

# 大盘趋势强化匹配
_MARKET_TREND_BOOST_RE = re.compile(
    "|".join([
        "大盘趋势", "趋势分析", "大盘分析", "走势分析", "行情分析",
        "技术分析", "市场分析", "复盘", "收评", "午评", "早评",
        "盘前", "盘后", "后市", "方向", "策略",
    ])
)


def is_finance_related(desc: str) -> bool:
    """判断视频文案是否与财经/大盘相关

    ★ 修复版逻辑：白名单优先 → 命中了金融关键词就保留，
       只有完全没命中时才看黑名单排除噪音。
    """
    if not desc or len(desc) < cfg.min_desc_length:
        return False

    # 白名单优先：命中任一金融关键词 → 直接通过
    if _FINANCE_FILTER_RE.search(desc):
        return True

    # 没命中金融关键词的，才用黑名单排除明显非财经内容
    # 避免「游戏板块」、「情感经济」等财经内容被误杀
    if _NOISE_BLACKLIST_RE.search(desc):
        return False

    # 都不命中 → 保守通过（可能是新词/隐晦表达）
    return True


def is_market_trend_related(desc: str) -> bool:
    """更严格的判断：是否与大盘趋势分析直接相关"""
    if not desc or len(desc) < cfg.min_desc_length:
        return False
    return bool(_MARKET_TREND_BOOST_RE.search(desc))


def filter_noise_videos(videos: list[dict], strict: bool = False) -> list[dict]:
    """过滤噪声视频

    Args:
        videos: 视频列表
        strict: True=严格模式（必须与大盘趋势直接相关）
                False=宽松模式（只要与财经相关即可）
    """
    if strict:
        check_fn = is_market_trend_related
        label = "大盘趋势"
    else:
        check_fn = is_finance_related
        label = "财经相关"

    before = len(videos)
    filtered = [v for v in videos if check_fn(v.get("视频完整发布文案", ""))]
    after = len(filtered)
    removed = before - after
    if removed > 0:
        log.debug("  噪声过滤: %d/%d 条通过「%s」检查", after, before, label)
    return filtered


# ==================== 阶段 1: 搜索视频（直接搜视频内容，非用户） ====================

# 导航链接排除
_SELF_NAV_UIDS = {"self", "MS4wLjABAAAA", ""}
_NAV_NICKNAMES = {"我的", "喜欢", "收藏", "观看历史", "浏览记录",
                  "搜索记录", "我的喜欢", "我的收藏", "观看历史30天内",
                  "她说我有格调"}


def _is_nav_link(sec_uid: str, nickname: str) -> bool:
    """排除自己主页、收藏、喜欢等导航链接"""
    if sec_uid in _SELF_NAV_UIDS:
        return True
    if len(sec_uid) < 5:
        return True
    if nickname.strip() in _NAV_NICKNAMES:
        return True
    return False


async def search_videos_via_browser(
    page: Page,
    keyword: str,
    target_videos: int = 500,
    checkpoint: Optional[CheckpointManager] = None,
) -> tuple[list[dict], list[dict]]:
    """
    ★ 直接搜索视频内容（type=general），从搜索结果中同时提取视频和博主。

    三重提取策略：
      A) API 拦截 — 匹配搜索/作品 API 响应（首选）
      B) SSR 数据 — 从页面 script 标签提取内嵌 JSON
      C) DOM 兜底 — 从页面可见元素提取

    返回: (videos, authors)
    """
    # ★ 搜索不做断点缓存（并行搜索下互相污染，且跑得快不需要）

    all_videos: list[dict] = []
    all_authors: dict[str, dict] = {}
    _seen_video_descs: set[str] = set()  # 视频描述去重
    captured_responses: list[dict] = []
    captured_urls: set[str] = set()

    # ★ 尝试多种搜索类型获取更多结果
    search_urls = [
        f"https://www.douyin.com/search/{keyword}?type=general",
        f"https://www.douyin.com/search/{keyword}",
    ]
    search_url = search_urls[0]  # 默认用 general
    log.info("正在搜索「%s」…", keyword)

    # ── 注册 API 拦截器（★ 只拦截搜索相关 API，排除 detail/favorite 等干扰）──
    # 搜索专用 API 模式
    _SEARCH_API_PATTERNS = [
        "/general/search/",     # 综合搜索（含 stream/single）
        "/search/item/",        # 搜索视频
        "/search/user/",        # 搜索用户
        "/discover/search/",    # 发现搜索
    ]
    # 非搜索 API（排除！这些里面也有 author 但都是无关用户）
    _EXCLUDE_API_PATTERNS = [
        "/favorite/",           # 收藏列表
        "/aweme/detail/",       # 视频详情
        "/comment/",            # 评论
        "/follow/",             # 关注
        "/related/",            # 相关推荐
    ]

    async def on_response(response):
        url = response.url
        # 先排除非搜索 API
        if any(p in url for p in _EXCLUDE_API_PATTERNS):
            return
        # 再匹配搜索 API
        if any(p in url for p in _SEARCH_API_PATTERNS):
            captured_urls.add(url[:150])
            try:
                body = await response.json()
                captured_responses.append(body)
                log.debug("  截获搜索 API: %s", url[:120])
            except Exception:
                pass

    page.on("response", on_response)

    try:
        # 先访问首页 warm up
        await page.goto("https://www.douyin.com", wait_until="commit", timeout=20000)
        await asyncio.sleep(1.0)

        # 导航到视频搜索页
        await page.goto(search_url, wait_until="commit", timeout=30000)
        await asyncio.sleep(1.0)

        # ── 调试：打印当前页面状态 ──
        current_url = page.url
        log.info("  当前页面 URL: %s", current_url[:100])
        try:
            page_title = await page.title()
            log.info("  页面标题: %s", page_title[:80])
        except Exception:
            pass

        # 检查验证码
        try:
            body_text = await page.text_content("body", timeout=3000) or ""
        except Exception:
            body_text = ""
        if "验证" in body_text:
            log.warning("检测到验证提示，请在浏览器中手动完成验证（等待 60 秒）…")
            for i in range(60):
                if _shutdown_flag:
                    break
                await asyncio.sleep(1)
                if i % 15 == 0 and i > 0:
                    log.info("  仍在等待验证… (%ds)", i)
                try:
                    new_text = await page.text_content("body", timeout=2000) or ""
                    if "验证" not in new_text:
                        log.info("  ✓ 验证通过，继续…")
                        break
                except Exception:
                    pass

        # ── 点击「综合」标签确保在视频搜索结果页 ──
        try:
            await page.evaluate("""() => {
                const tabs = document.querySelectorAll('[class*="tab"], [class*="Tab"], [role="tab"], span, div');
                for (const tab of tabs) {
                    const t = (tab.textContent || '').trim();
                    if (t === '综合' && tab.offsetParent !== null && tab.children.length <= 1) {
                        tab.click();
                        return 'clicked 综合';
                    }
                }
                return 'no tab found';
            }""")
            await asyncio.sleep(1.0)
        except Exception:
            pass

        # ── 滚动翻页 ──
        scroll_rounds = min(target_videos // 50, 1000)
        processed_idx = 0  # ★ 只处理新增的响应，避免重复计数

        for round_idx in range(scroll_rounds):
            if _shutdown_flag:
                break
            if len(all_videos) >= target_videos:
                break

            await page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
            await asyncio.sleep(0.25)

            # ★ 只处理本轮新增的响应
            new_responses = captured_responses[processed_idx:]
            processed_idx = len(captured_responses)

            for body in new_responses:
                videos, authors = _extract_videos_and_authors_from_search(body)
                for v in videos:
                    d = v.get("视频完整发布文案", "")
                    if d and d not in _seen_video_descs:
                        _seen_video_descs.add(d)
                        all_videos.append(v)
                for uid, a in authors.items():
                    if uid not in all_authors and not _is_nav_link(uid, a.get("nickname", "")):
                        all_authors[uid] = a

            if (round_idx + 1) % 20 == 0:
                log.info("  滚动 %d/%d | 视频 %d | 博主 %d",
                         round_idx + 1, scroll_rounds,
                         len(all_videos), len(all_authors))

            # ★ 40 轮没数据 → 切 DOM 兜底
            if round_idx >= 40 and len(captured_responses) == 0:
                log.warning("  ⚠ 20 轮滚动未截获任何 API，切换 DOM 提取…")
                break

    finally:
        page.remove_listener("response", on_response)

    # ── 调试：报告截获情况 ──
    log.info("  截获 API 响应: %d 个（共 %d 个不同 URL）",
             len(captured_responses), len(captured_urls))
    if captured_urls:
        log.info("  截获的 API URL 示例:")
        for u in list(captured_urls)[:5]:
            log.info("    %s", u)

    # ── 最终提取（处理遗漏响应，带去重）──
    for body in captured_responses[processed_idx:]:
        videos, authors = _extract_videos_and_authors_from_search(body)
        for v in videos:
            d = v.get("视频完整发布文案", "")
            if d and d not in _seen_video_descs:
                _seen_video_descs.add(d)
                all_videos.append(v)
        for uid, a in authors.items():
            if uid not in all_authors and not _is_nav_link(uid, a.get("nickname", "")):
                all_authors[uid] = a

    # ════════════════════════════════════════════════════════
    # ★ DOM / SSR 兜底方案（当 API 拦截无数据时）
    # ════════════════════════════════════════════════════════
    if len(all_authors) < 10:
        log.info("  API 拦截数据不足（%d 博主），执行 DOM/SSR 兜底提取…", len(all_authors))

        # 方案 B: SSR 数据提取
        ssr_authors = await _extract_from_ssr(page)
        for a in ssr_authors:
            sid = a.get("sec_user_id", "")
            if sid and sid not in all_authors and not _is_nav_link(sid, a.get("nickname", "")):
                all_authors[sid] = a
        log.info("  SSR 提取: %d 位博主（累计 %d）", len(ssr_authors), len(all_authors))

        # 方案 C: DOM 用户链接提取
        if len(all_authors) < 10:
            dom_authors = await _extract_authors_from_search_dom(page)
            for a in dom_authors:
                sid = a.get("sec_user_id", "")
                if sid and sid not in all_authors and not _is_nav_link(sid, a.get("nickname", "")):
                    all_authors[sid] = a
            log.info("  DOM 提取: %d 位博主（累计 %d）", len(dom_authors), len(all_authors))

        # ★ 如果所有方法都失败，截图帮助诊断
        if len(all_authors) == 0:
            try:
                debug_path = f"_debug_search_{keyword}.png"
                await page.screenshot(path=debug_path, full_page=False)
                log.warning("  ⚠ 所有提取方法均失败！已保存调试截图 → %s", debug_path)
                # 打印 body 文本前 500 字符看看页面有什么
                body_snippet = (await page.text_content("body", timeout=3000) or "")[:500]
                log.warning("  页面内容预览: %s", body_snippet.replace("\\n", " "))
            except Exception as e:
                log.warning("  截图失败: %s", e)

    log.info("✓ 搜索完成: %d 条视频, %d 位博主",
             len(all_videos), len(all_authors))

    authors_list = list(all_authors.values())
    return all_videos, authors_list


async def _extract_from_ssr(page: Page) -> list[dict]:
    """★ 方案 B: 从页面 script 标签的 SSR 数据中提取博主+视频"""
    authors = []
    try:
        ssr_chunks = await page.evaluate("""() => {
            const results = [];
            const scripts = document.querySelectorAll('script');
            for (const s of scripts) {
                const text = s.textContent || s.innerHTML || '';
                // 搜索包含作者信息的 script
                if ((text.includes('"sec_uid"') || text.includes('"author"'))
                    && (text.includes('"nickname"') || text.includes('"desc"'))) {
                    results.push(text.slice(0, 80000));
                }
                // 也匹配搜索结果的 SSR 数据
                if (text.includes('"aweme_list"') || text.includes('"user_list"')) {
                    results.push(text.slice(0, 80000));
                }
            }
            return results;
        }""")
        seen: set[str] = set()
        for chunk in ssr_chunks:
            try:
                # 方法 1: 找独立的 sec_uid + nickname 配对
                for m in re.finditer(r'\{(?=[^}]*"sec_uid"\s*:\s*"([^"]+)")(?=[^}]*"nickname"\s*:\s*"([^"]*)")[^}]*\}', chunk):
                    try:
                        obj = json.loads(m.group())
                        sid = obj.get("sec_uid", "")
                        if sid and sid not in seen and len(sid) >= 5:
                            seen.add(sid)
                            authors.append({
                                "sec_user_id": sid,
                                "nickname": obj.get("nickname", sid),
                                "follower_count": obj.get("follower_count", 0),
                                "aweme_count": obj.get("aweme_count", 0),
                                "signature": obj.get("signature", ""),
                            })
                    except json.JSONDecodeError:
                        pass

                # 方法 2: 用正则逐字段提取
                for m in re.finditer(r'"sec_uid"\s*:\s*"([^"]+)"', chunk):
                    sid = m.group(1)
                    if sid in seen or len(sid) < 5:
                        continue
                    seen.add(sid)
                    nick_match = re.search(
                        rf'"sec_uid"\s*:\s*"{re.escape(sid)}".*?"nickname"\s*:\s*"([^"]*)"',
                        chunk, re.DOTALL
                    )
                    fans_match = re.search(
                        rf'"sec_uid"\s*:\s*"{re.escape(sid)}".*?"follower_count"\s*:\s*(\d+)',
                        chunk, re.DOTALL
                    )
                    authors.append({
                        "sec_user_id": sid,
                        "nickname": nick_match.group(1) if nick_match else sid,
                        "follower_count": int(fans_match.group(1)) if fans_match else 0,
                        "aweme_count": 0,
                        "signature": "",
                    })
            except Exception:
                pass
    except Exception as e:
        log.debug("SSR 提取异常: %s", str(e)[:80])
    return authors


async def _extract_authors_from_search_dom(page: Page) -> list[dict]:
    """★ 方案 C: 从搜索页 DOM 提取 — 找视频卡片，从卡片中提取作者

    与搜用户不同，搜视频时页面展示的是视频卡片流，
    每张卡片包含视频描述 + 作者信息。
    """
    authors = []
    try:
        cards_data = await page.evaluate("""() => {
            const result = [];

            // ★ 策略: 找所有视频卡片容器
            // 抖音的搜索视频卡片通常包含:
            //   - 一个指向 /user/xxx 的作者链接
            //   - 视频描述文本
            //   - 点赞/评论等互动数据
            const cardSelectors = [
                '[class*="search-result-card"]', '[class*="searchResultCard"]',
                '[class*="aweme-item"]', '[class*="AwemeItem"]',
                'li[class*="search"]', 'div[class*="search"] li',
                '[class*="video-card"]', '[class*="VideoCard"]',
                '[class*="card"][class*="item"]',
            ];

            let cards = [];
            for (const sel of cardSelectors) {
                cards = [...document.querySelectorAll(sel)];
                if (cards.length > 5) break;
            }

            // 如果没找到明确的卡片选择器，尝试从所有包含 /user/ 链接的块级元素中找
            if (cards.length < 5) {
                const userLinks = document.querySelectorAll('a[href*="/user/"]');
                const seenContainers = new Set();
                for (const a of userLinks) {
                    const href = a.getAttribute('href') || '';
                    const m = href.match(/\\/user\\/([^\\/?\\s#]+)/);
                    if (!m || m[1] === 'self' || m[1].length < 5) continue;
                    if (a.offsetParent === null) continue;

                    // 向上找最大的卡片容器
                    let card = a;
                    for (let i = 0; i < 5; i++) {
                        const p = card.parentElement;
                        if (!p || p === document.body || p === document.documentElement) break;
                        card = p;
                    }
                    if (seenContainers.has(card)) continue;
                    seenContainers.add(card);

                    const cardText = card.textContent?.trim()?.slice(0, 500) || '';
                    // ★ 必须有实质内容（视频描述等），不能只是导航
                    if (cardText.length < 30) continue;

                    // 找卡片内的作者链接
                    const authorLink = card.querySelector('a[href*="/user/"]');
                    const authorHref = authorLink?.getAttribute('href') || href;
                    const authorMatch = authorHref.match(/\\/user\\/([^\\/?\\s#]+)/);

                    result.push({
                        uid: authorMatch ? authorMatch[1] : m[1],
                        cardText: cardText,
                        // 视频描述通常是卡片中最长的文本段
                        desc: cardText.slice(0, 200),
                    });
                }
            } else {
                // 有明确的卡片选择器
                for (const card of cards) {
                    const cardText = card.textContent?.trim()?.slice(0, 500) || '';
                    if (cardText.length < 30) continue;

                    const authorLink = card.querySelector('a[href*="/user/"]');
                    if (!authorLink) continue;
                    const href = authorLink.getAttribute('href') || '';
                    const m = href.match(/\\/user\\/([^\\/?\\s#]+)/);
                    if (!m || m[1].length < 5) continue;

                    result.push({
                        uid: m[1],
                        cardText: cardText,
                        desc: cardText.slice(0, 200),
                    });
                }
            }

            return result.slice(0, 500);
        }""")

        seen: set[str] = set()
        for item in cards_data:
            uid = item.get("uid", "")
            card_text = item.get("cardText", "")

            if not uid or uid in seen:
                continue
            if _is_nav_link(uid, ""):
                continue

            # ★ 从卡片文本解析粉丝数
            fans_match = re.search(r"粉丝[:\s]*([\d.]+[万亿]?)", card_text)
            follower_count = 0
            if fans_match:
                follower_count = int(parse_fans_num(fans_match.group(1)))

            # ★ 从卡片文本提取昵称（通常在 /user/xxx 链接的文本中）
            nick_match = re.search(r"@(\S{1,20})", card_text)
            nickname = nick_match.group(1) if nick_match else uid[:12]

            # ★ 噪声过滤：卡片文本必须包含至少一个金融关键词
            if not _FINANCE_FILTER_RE.search(card_text):
                continue

            seen.add(uid)
            authors.append({
                "sec_user_id": uid,
                "nickname": nickname,
                "follower_count": follower_count,
                "aweme_count": 0,
                "signature": "",
            })

        log.debug("  DOM 视频卡片提取: %d 位博主（已过滤噪声）", len(authors))
    except Exception as e:
        log.debug("DOM 提取异常: %s", str(e)[:80])
    return authors


def _extract_one_aweme(aweme: dict, authors: dict, videos: list) -> None:
    """从单个 aweme 对象中提取作者和视频信息"""
    if not isinstance(aweme, dict):
        return

    # ── 提取作者 ──
    author = aweme.get("author") or aweme.get("author_info") or {}
    sec_uid = author.get("sec_uid", "") if isinstance(author, dict) else ""
    nickname = author.get("nickname", "") if isinstance(author, dict) else ""

    # 如果 author 对象里没有，尝试从 aweme 根层级查找
    if not sec_uid:
        sec_uid = aweme.get("sec_uid", "")
        nickname = aweme.get("nickname", "")

    if sec_uid and len(sec_uid) >= 5 and sec_uid not in authors:
        authors[sec_uid] = {
            "sec_user_id": sec_uid,
            "nickname": nickname or sec_uid[:12],
            "unique_id": (author.get("unique_id", "") if isinstance(author, dict) else ""),
            "follower_count": (author.get("follower_count", 0) if isinstance(author, dict) else 0),
            "total_favorited": (author.get("total_favorited", 0) if isinstance(author, dict) else 0),
            "aweme_count": (author.get("aweme_count", 0) if isinstance(author, dict) else 0),
            "signature": (author.get("signature", "") if isinstance(author, dict) else ""),
        }

    # ── 提取视频描述 ──
    desc = aweme.get("desc", "")
    create_time = aweme.get("create_time", 0)
    statistics = aweme.get("statistics", {}) or {}
    if desc:
        videos.append({
            "视频完整发布文案": desc,
            "create_time_ts": create_time,
            "发布时间": datetime.fromtimestamp(create_time).strftime("%Y-%m-%d %H:%M:%S") if create_time else "",
            "点赞数": str(statistics.get("digg_count", 0)),
            "视频网页链接": aweme.get("share_url", ""),
        })


def _extract_videos_and_authors_from_search(body: dict) -> tuple[list[dict], dict[str, dict]]:
    """从搜索 API 响应中提取用户列表和视频列表"""
    videos: list[dict] = []
    authors: dict[str, dict] = {}

    try:
        data = body
        # 尝试进入 data 层
        for key in ("data",):
            val = data.get(key)
            if isinstance(val, dict):
                data = val
                break

        # ★ 调试：首次成功提取时打印响应结构
        if not hasattr(_extract_videos_and_authors_from_search, "_debug_done"):
            _extract_videos_and_authors_from_search._debug_done = True
            log.info("  [DEBUG] 搜索 API 响应顶层键: %s", list(body.keys())[:10])
            top_data_keys = list(data.keys())[:15] if isinstance(data, dict) else str(type(data))
            log.info("  [DEBUG] data 层键: %s", top_data_keys)
            # 找第一个 list 类型字段
            if isinstance(data, dict):
                for k, v in data.items():
                    if isinstance(v, list) and len(v) > 0:
                        log.info("  [DEBUG] '%s' 列表: %d 条, 首条键: %s",
                                 k, len(v), list(v[0].keys())[:10] if isinstance(v[0], dict) else type(v[0]))
                        break

        # ★ 响应结构: body.data.data 是列表，每项含 aweme_info
        data_list: list = []
        if isinstance(data, list):
            data_list = data
        elif isinstance(data, dict):
            for k in ("data", "aweme_list", "list", "item_list", "items"):
                v = data.get(k)
                if isinstance(v, list):
                    data_list = v
                    break
                if isinstance(v, dict):
                    sub = v.get("data") or v.get("aweme_list") or v.get("list") or []
                    if isinstance(sub, list) and sub:
                        data_list = sub
                        break

        # ── 遍历列表项，提取所有 aweme ──
        for item in data_list:
            if not isinstance(item, dict):
                continue

            # ★ 收集 item 中所有可能的 aweme 来源
            aweme_sources = []

            # 1) aweme_info（主要视频）
            ai = item.get("aweme_info")
            if isinstance(ai, dict):
                aweme_sources.append(ai)

            # 2) aweme_list（搜索卡片内的相关视频列表，★ 重要来源）
            al = item.get("aweme_list")
            if isinstance(al, list):
                aweme_sources.extend(al)

            # 3) sub_card_list（子卡片）
            scl = item.get("sub_card_list")
            if isinstance(scl, list):
                for sc in scl:
                    if isinstance(sc, dict):
                        sc_ai = sc.get("aweme_info")
                        if isinstance(sc_ai, dict):
                            aweme_sources.append(sc_ai)
                        sc_al = sc.get("aweme_list")
                        if isinstance(sc_al, list):
                            aweme_sources.extend(sc_al)

            # 去重提取
            seen_aweme_ids: set[str] = set()
            for aweme in aweme_sources:
                aid = aweme.get("aweme_id", "") or aweme.get("desc", "")
                if aid and aid in seen_aweme_ids:
                    continue
                seen_aweme_ids.add(aid)
                _extract_one_aweme(aweme, authors, videos)

            # 4) 如果以上都没找到，直接用 item
            if not aweme_sources:
                _extract_one_aweme(item, authors, videos)

    except Exception as e:
        log.debug("搜索响应解析异常: %s", str(e)[:80])

    return videos, authors


# ==================== 阶段 2: 获取博主视频（浏览器拦截模式） ====================

def _extract_videos_from_awemes(aweme_list: list[dict], sort_by_time: bool = True) -> list[dict]:
    """从 aweme 列表中提取视频字段，默认按发布时间降序（新发布优先）"""
    videos = []
    for aweme in aweme_list:
        statistics = aweme.get("statistics", {})
        desc = aweme.get("desc", "")
        tags = re.findall(r"#[一-龥a-zA-Z0-9_]+", desc)
        create_time = aweme.get("create_time", 0)

        videos.append({
            "视频完整发布文案": desc,
            "视频话题标签": "、".join(tags),
            "点赞数": str(statistics.get("digg_count", 0)),
            "评论数": str(statistics.get("comment_count", 0)),
            "收藏数": str(statistics.get("collect_count", 0)),
            "转发数": str(statistics.get("share_count", 0)),
            "create_time_ts": create_time,  # 保留原始时间戳用于排序
            "发布时间": datetime.fromtimestamp(create_time).strftime("%Y-%m-%d %H:%M:%S"),
            "视频网页链接": aweme.get("share_url", ""),
            "视频封面标题": desc[:50] if desc else "",
            "播放数": str(statistics.get("play_count", 0)),
        })

    # ★ 新发布的时间优先
    if sort_by_time:
        videos.sort(key=lambda x: x.get("create_time_ts", 0), reverse=True)

    # 移除排序用的临时字段
    for v in videos:
        v.pop("create_time_ts", None)

    return videos


async def get_user_videos_via_browser(
    context: BrowserContext,
    sec_user_id: str,
    max_videos: int,
) -> list[dict]:
    """通过浏览器访问博主主页，拦截作品 API 获取视频数据（★ 加速版）"""
    page = await context.new_page()
    try:
        user_url = f"https://www.douyin.com/user/{sec_user_id}"
        captured: dict = {}

        async def on_response(response):
            if "/aweme/v1/web/aweme/post/" in response.url and not captured:
                try:
                    body = await response.json()
                    captured.update(body)
                except Exception:
                    pass

        page.on("response", on_response)

        for attempt in range(2):  # ★ 减少到 2 次重试
            await page.goto(user_url, wait_until="commit", timeout=20000)
            await asyncio.sleep(1.0)  # ★ 减少等待

            # 快速滚动触发 API
            for _ in range(2):  # ★ 减少滚动次数
                await page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
                await asyncio.sleep(0.5)  # ★ 减少等待
                if captured:
                    break

            if captured:
                break
            log.debug("  第 %d 次尝试获取视频失败 (%s)", attempt + 1, sec_user_id[:12])

        if captured:
            aweme_list = (captured.get("aweme_list")
                         or captured.get("data", {}).get("aweme_list")
                         or [])
            if isinstance(aweme_list, list):
                return _extract_videos_from_awemes(aweme_list[:max_videos])

        return []

    except Exception as e:
        log.debug("  视频获取异常 (%s): %s", sec_user_id[:12], str(e)[:60])
        return []
    finally:
        await page.close()


# ==================== 阶段 2 辅助: 并发处理博主 ====================

async def process_author_with_retry(
    context: BrowserContext,
    author: dict,
    idx: int,
    total: int,
    semaphore: asyncio.Semaphore,
) -> tuple[int, list[dict]]:
    """处理单个博主：获取视频列表，带重试"""
    if _shutdown_flag:
        return idx, []

    sid = author.get("sec_user_id", "")
    name = author.get("nickname", "?")

    async with semaphore:
        for attempt in range(cfg.max_retries):
            try:
                videos = await get_user_videos_via_browser(context, sid, cfg.video_per_author)

                follower_count = author.get("follower_count", 0)
                fan_display = _fmt_fans(follower_count)
                rows = []
                for v in videos:
                    rows.append({
                        "博主昵称": name,
                        "粉丝数量": fan_display,
                        "粉丝数值": follower_count,
                        "博主主页": f"https://www.douyin.com/user/{sid}",
                        "视频封面标题": v.get("视频封面标题", ""),
                        "视频网页链接": v.get("视频网页链接", ""),
                        "视频完整发布文案": v.get("视频完整发布文案", ""),
                        "视频话题标签": v.get("视频话题标签", ""),
                        "点赞数": v.get("点赞数", "0"),
                        "评论数": v.get("评论数", "0"),
                        "收藏数": v.get("收藏数", "0"),
                        "转发数": v.get("转发数", "0"),
                        "发布时间": v.get("发布时间", ""),
                        "播放数": v.get("播放数", "0"),
                    })

                log.info("[%d/%d] %s | 粉丝 %s | ✓ %d 条视频",
                         idx, total, name, fan_display, len(rows))
                return idx, rows

            except Exception as e:
                if attempt == cfg.max_retries - 1:
                    log.error("[%d/%d] %s: 全部重试耗尽 → %s", idx, total, name, str(e)[:80])
                    return idx, []
                delay = min(cfg.retry_base_delay * (2 ** attempt), cfg.retry_max_delay)
                log.warning("[%d/%d] %s: 重试 %d/%d，等待 %.1fs → %s",
                           idx, total, name, attempt + 1, cfg.max_retries, delay, str(e)[:60])
                await asyncio.sleep(delay)


# ==================== 大盘趋势分析观点分析模块（继承自原版并优化） ====================

# ── A股主要股票词典（名称 → 代码）──
STOCK_DICT: dict[str, str] = {
    # === 白酒/消费 ===
    "贵州茅台": "600519", "五粮液": "000858", "泸州老窖": "000568",
    "山西汾酒": "600809", "洋河股份": "002304", "古井贡酒": "000596",
    "伊利股份": "600887", "海天味业": "603288", "金龙鱼": "300999",
    "中国中免": "601880", "格力电器": "000651", "美的集团": "000333",
    "海尔智家": "600690",
    # === 新能源/电池 ===
    "宁德时代": "300750", "比亚迪": "002594", "隆基绿能": "601012",
    "阳光电源": "300274", "通威股份": "600438", "天合光能": "688599",
    "晶澳科技": "002459", "TCL中环": "002129", "亿纬锂能": "300014",
    "赣锋锂业": "002460", "天齐锂业": "002466", "华友钴业": "603799",
    "恩捷股份": "002812", "先导智能": "300450", "国轩高科": "002074",
    "当升科技": "300073", "容百科技": "688005",
    # === 新能源汽车 ===
    "赛力斯": "601127", "理想汽车": "LI", "小鹏汽车": "XPEV",
    "蔚来": "NIO", "长城汽车": "601633", "长安汽车": "000625",
    "上汽集团": "600104", "广汽集团": "601238", "江淮汽车": "600418",
    # === 半导体/芯片 ===
    "中芯国际": "688981", "北方华创": "002371", "韦尔股份": "603501",
    "中微公司": "688012", "兆易创新": "603986", "卓胜微": "300782",
    "紫光国微": "002049", "长电科技": "600584", "通富微电": "002156",
    "华天科技": "002185", "圣邦股份": "300661", "斯达半导": "603290",
    "澜起科技": "688008", "寒武纪": "688256", "海光信息": "688041",
    "龙芯中科": "688047", "景嘉微": "300474",
    # === AI/人工智能 ===
    "科大讯飞": "002230", "商汤": "00020", "云从科技": "688327",
    "格灵深瞳": "688207", "拓尔思": "300229", "昆仑万维": "300418",
    "三六零": "601360", "中科曙光": "603019", "浪潮信息": "000977",
    "工业富联": "601138", "中兴通讯": "000063",
    # === 银行 ===
    "工商银行": "601398", "建设银行": "601939", "农业银行": "601288",
    "中国银行": "601988", "招商银行": "600036", "兴业银行": "601166",
    "平安银行": "000001", "宁波银行": "002142", "邮储银行": "601658",
    "交通银行": "601328",
    # === 券商/保险 ===
    "中信证券": "600030", "东方财富": "300059", "华泰证券": "601688",
    "国泰君安": "601211", "海通证券": "600837", "中国平安": "601318",
    "中国人寿": "601628", "中国太保": "601601", "新华保险": "601336",
    "同花顺": "300033", "指南针": "300803",
    # === 医药 ===
    "恒瑞医药": "600276", "药明康德": "603259", "迈瑞医疗": "300760",
    "片仔癀": "600436", "长春高新": "000661", "爱尔眼科": "300015",
    "通策医疗": "600763", "智飞生物": "300122", "康泰生物": "300601",
    "沃森生物": "300142", "复星医药": "600196", "以岭药业": "002603",
    # === 光伏/储能 ===
    "晶科能源": "688223", "东方日升": "300118",
    "锦浪科技": "300763", "固德威": "688390", "派能科技": "688063",
    "德业股份": "605117",
    # === 军工 ===
    "中航沈飞": "600760", "中航西飞": "000768", "航发动力": "600893",
    "中国船舶": "600150", "中船防务": "600685", "中国重工": "601989",
    # === 房地产 ===
    "万科A": "000002", "保利发展": "600048", "招商蛇口": "001979",
    "金地集团": "600383", "绿地控股": "600606",
    # === 有色/资源 ===
    "紫金矿业": "601899", "洛阳钼业": "603993", "中国铝业": "601600",
    "北方稀土": "600111", "盛和资源": "600392", "中矿资源": "002738",
    # === 电力/能源 ===
    "长江电力": "600900", "华能国际": "600011", "中国核电": "601985",
    "三峡能源": "600905", "中国神华": "601088", "陕西煤业": "601225",
    "兖矿能源": "600188",
    # === 通信/5G ===
    "中国移动": "600941", "中国电信": "601728", "中国联通": "600050",
    # === 计算机/软件 ===
    "用友网络": "600588", "金山办公": "688111", "深信服": "300454",
    "奇安信": "688561", "宝信软件": "600845", "恒生电子": "600570",
    # === 传媒/互联网 ===
    "分众传媒": "002027", "芒果超媒": "300413", "光线传媒": "300251",
    "三七互娱": "002555", "完美世界": "002624", "快手": "01024",
    "美团": "03690", "腾讯控股": "00700", "阿里巴巴": "09988",
    "京东": "09618", "百度": "09888", "网易": "09999",
    # === 其他热门 ===
    "中信建投": "601066", "中金公司": "601995", "京东方A": "000725",
    "立讯精密": "002475", "歌尔股份": "002241", "蓝思科技": "300433",
    "汇川技术": "300124", "三一重工": "600031", "恒立液压": "601100",
    "潍柴动力": "000338", "福耀玻璃": "600660", "海螺水泥": "600585",
    "牧原股份": "002714", "温氏股份": "300498", "新希望": "000876",
    "顺丰控股": "002352", "中远海控": "601919",
}

# ── 板块分类 ──
SECTOR_DICT: dict[str, list[str]] = {
    "白酒": ["贵州茅台", "五粮液", "泸州老窖", "山西汾酒", "洋河股份", "古井贡酒"],
    "新能源": ["宁德时代", "比亚迪", "隆基绿能", "阳光电源", "通威股份", "亿纬锂能",
               "赣锋锂业", "天齐锂业", "华友钴业"],
    "新能源汽车": ["比亚迪", "赛力斯", "长城汽车", "长安汽车", "理想汽车", "小鹏汽车", "蔚来"],
    "光伏": ["隆基绿能", "通威股份", "晶澳科技", "天合光能", "TCL中环", "阳光电源",
             "晶科能源", "东方日升", "锦浪科技"],
    "半导体": ["中芯国际", "北方华创", "韦尔股份", "中微公司", "兆易创新", "卓胜微",
              "紫光国微", "长电科技", "寒武纪", "海光信息"],
    "AI": ["科大讯飞", "寒武纪", "海光信息", "昆仑万维", "三六零", "云从科技"],
    "银行": ["工商银行", "建设银行", "农业银行", "中国银行", "招商银行", "兴业银行", "平安银行"],
    "券商": ["中信证券", "东方财富", "华泰证券", "国泰君安", "海通证券", "中信建投", "中金公司"],
    "医药": ["恒瑞医药", "药明康德", "迈瑞医疗", "片仔癀", "长春高新", "爱尔眼科", "智飞生物"],
    "军工": ["中航沈飞", "中航西飞", "航发动力", "中国船舶", "中国重工"],
    "有色": ["紫金矿业", "洛阳钼业", "中国铝业", "北方稀土", "赣锋锂业", "天齐锂业"],
    "电力": ["长江电力", "华能国际", "中国核电", "三峡能源"],
    "煤炭": ["中国神华", "陕西煤业", "兖矿能源"],
    "互联网": ["腾讯控股", "阿里巴巴", "美团", "京东", "百度", "快手", "网易"],
}

# ── 预编译正则（大盘趋势分析加速）──
_STOCK_NAMES_SORTED = sorted(STOCK_DICT.keys(), key=len, reverse=True)
_STOCK_RE = re.compile("|".join(re.escape(name) for name in _STOCK_NAMES_SORTED))

def _build_sentiment_re(keywords: list[str]) -> re.Pattern:
    """将关键词列表合并为单个正则"""
    escaped = [re.escape(w) for w in sorted(keywords, key=len, reverse=True)]
    return re.compile("|".join(escaped))

# ════════════════════════════════════════════════════════
# ★ 大盘趋势分析专用关键词（模块加载时编译一次）
# ════════════════════════════════════════════════════════

# ── 大盘/指数识别 ──
_MARKET_INDEX_KEYWORDS = [
    "大盘", "上证指数", "上证", "深证成指", "深证", "深成指",
    "创业板指", "创业板", "科创50", "科创板", "沪深300", "中证500",
    "中证1000", "国证2000", "北证50", "北交所", "恒生指数", "恒生",
    "道琼斯", "纳斯达克", "标普500", "A股", "港股", "美股",
]
_MARKET_INDEX_RE = _build_sentiment_re(_MARKET_INDEX_KEYWORDS)

# ── 大盘多空关键词（面向整体市场判断）──
_BULLISH_KEYWORDS = [
    "看涨", "看多", "利好", "牛市", "主升浪", "多头", "做多",
    "反弹", "反转", "大涨", "暴涨", "拉升", "突破", "起飞", "爆发",
    "抄底", "底部", "筑底", "黄金坑", "拐点", "回暖", "企稳",
    "放量", "放量大涨", "增量资金", "资金流入", "北向流入",
    "降息", "降准", "宽松", "刺激", "救市", "国家队入场",
    "低估", "估值修复", "价值回归", "慢牛", "长牛", "新高",
    "稳了", "吃肉", "上车", "布局", "持有待涨", "机会大于风险",
    "强势", "坚挺", "逆势上涨", "独立行情",
]
_BEARISH_KEYWORDS = [
    "看跌", "看空", "利空", "熊市", "空头", "做空",
    "崩盘", "暴跌", "大跌", "跳水", "杀跌", "踩踏", "恐慌",
    "见顶", "高位", "泡沫", "回调", "调整", "下行", "下跌", "阴跌",
    "缩量", "缩量下跌", "资金流出", "北向流出", "主力出逃",
    "加息", "紧缩", "收紧", "监管", "去杠杆",
    "高估", "估值泡沫", "业绩暴雷", "爆雷", "踩雷",
    "风险大于机会", "危险", "远离", "别碰", "跑路", "清仓",
    "弱势", "疲软", "低迷", "惨淡", "破位", "失守",
]
_NEUTRAL_KEYWORDS = [
    "震荡", "横盘", "盘整", "波动", "反复", "纠结",
    "观望", "等待", "耐心", "谨慎", "边走边看",
    "分化", "轮动", "切换", "结构性行情",
    "不确定性", "待观察", "多看少动",
]

_BULLISH_RE = _build_sentiment_re(_BULLISH_KEYWORDS)
_BEARISH_RE = _build_sentiment_re(_BEARISH_KEYWORDS)
_NEUTRAL_RE = _build_sentiment_re(_NEUTRAL_KEYWORDS)

# ── 市场风格关键词 ──
_MARKET_STYLE_DEFS: dict[str, list[str]] = {
    "大盘蓝筹": ["大盘股", "蓝筹", "权重", "白马股", "上证50", "沪深300", "大金融", "国企"],
    "小盘成长": ["小盘股", "题材", "概念", "中小盘", "成长股", "科创板", "创业板"],
    "价值风格": ["价值", "低估值", "高股息", "红利", "分红", "破净"],
    "成长风格": ["成长", "高增长", "景气", "赛道", "科技", "创新"],
}
_STYLE_KEYWORDS_RE = {
    style: _build_sentiment_re(kws) for style, kws in _MARKET_STYLE_DEFS.items()
}

# ── 资金面关键词 ──
_CAPITAL_BULLISH = ["放量", "放量上涨", "增量资金", "北向流入", "北向加仓", "主力流入", "大单流入", "成交放大"]
_CAPITAL_BEARISH = ["缩量", "缩量下跌", "资金流出", "北向流出", "北向减持", "主力流出", "大单流出", "成交萎缩"]
_CAPITAL_BULLISH_RE = _build_sentiment_re(_CAPITAL_BULLISH)
_CAPITAL_BEARISH_RE = _build_sentiment_re(_CAPITAL_BEARISH)

# ── 政策面关键词 ──
_POLICY_BULLISH = ["利好政策", "政策支持", "降息", "降准", "宽松", "刺激", "国家队", "救市"]
_POLICY_BEARISH = ["利空政策", "政策收紧", "加息", "紧缩", "监管趋严", "去杠杆"]
_POLICY_BULLISH_RE = _build_sentiment_re(_POLICY_BULLISH)
_POLICY_BEARISH_RE = _build_sentiment_re(_POLICY_BEARISH)

# ── 时间维度 ──
_TIME_SHORT = ["短期", "短线", "日内", "本周", "这周", "近日"]
_TIME_MEDIUM = ["中期", "中线", "波段", "本月", "季度"]
_TIME_LONG = ["长期", "长线", "趋势", "年内", "明年", "未来"]
_TIME_SHORT_RE = _build_sentiment_re(_TIME_SHORT)
_TIME_MEDIUM_RE = _build_sentiment_re(_TIME_MEDIUM)
_TIME_LONG_RE = _build_sentiment_re(_TIME_LONG)

# ── 板块识别（板块名直接匹配）──
_ALL_SECTOR_NAMES = sorted(SECTOR_DICT.keys(), key=len, reverse=True)
_SECTOR_MENTION_RE = re.compile("|".join(re.escape(s) for s in _ALL_SECTOR_NAMES))


def _find_stocks_in_text_fast(text: str) -> list[tuple[str, str, int]]:
    """快速在文本中查找提及的股票（使用预编译正则）"""
    found = []
    for match in _STOCK_RE.finditer(text):
        name = match.group()
        pos = match.start()
        code = STOCK_DICT.get(name, "")
        found.append((name, code, pos))
    # 按位置排序
    found.sort(key=lambda x: x[2])
    # 去重：去除短名与长名重叠的情况
    filtered = []
    for name, code, pos in found:
        end = pos + len(name)
        overlap = False
        for prev_name, _, prev_pos in filtered:
            prev_end = prev_pos + len(prev_name)
            if pos < prev_end and prev_pos < end:
                overlap = True
                # 保留更长的名称
                if len(name) > len(prev_name):
                    filtered[-1] = (name, code, pos)
                break
        if not overlap:
            filtered.append((name, code, pos))
    return filtered


def _count_keywords_regex(pattern: re.Pattern, text: str) -> list[str]:
    """用正则统计关键词命中，返回 ["关键词(次数)", ...]"""
    hits: dict[str, int] = {}
    for match in pattern.finditer(text):
        w = match.group()
        hits[w] = hits.get(w, 0) + 1
    return [f"{w}({c})" for w, c in hits.items()]


def _analyze_sentiment_fast(text: str, stock_pos: int, stock_name: str) -> dict:
    """快速多空分析 — 针对整体大盘（预编译正则版）"""
    if stock_name:
        window_start = max(0, stock_pos - 100)
        window_end = min(len(text), stock_pos + len(stock_name) + 100)
        window = text[window_start:window_end]
    else:
        window = text  # 分析全文（大盘判断用全文）

    bullish_hits = _count_keywords_regex(_BULLISH_RE, window)
    bearish_hits = _count_keywords_regex(_BEARISH_RE, window)
    neutral_hits = _count_keywords_regex(_NEUTRAL_RE, window)

    bullish_score = sum(int(h.split("(")[1].rstrip(")")) for h in bullish_hits)
    bearish_score = sum(int(h.split("(")[1].rstrip(")")) for h in bearish_hits)

    # 判断倾向（★ 对大盘分析降低阈值，因为博主可能隐晦表达）
    net = bullish_score - bearish_score
    if net >= 2:
        sentiment = "看多"
        confidence = "高" if net >= 5 else ("中" if net >= 3 else "低")
    elif net <= -2:
        sentiment = "看空"
        confidence = "高" if net <= -5 else ("中" if net <= -3 else "低")
    elif bullish_score > 0 and bearish_score == 0:
        sentiment = "看多"
        confidence = "低"
    elif bearish_score > 0 and bullish_score == 0:
        sentiment = "看空"
        confidence = "低"
    elif neutral_score := sum(int(h.split("(")[1].rstrip(")")) for h in neutral_hits) > 0:
        sentiment = "中性/震荡"
        confidence = "中"
    else:
        sentiment = "无明确观点"
        confidence = "低"

    # 提取关键句
    key_sentences = []
    sentences = re.split(r"[。！？\n;；]", window)
    for sent in sentences:
        clean = sent.strip()
        if len(clean) > 8 and (bullish_hits or bearish_hits or neutral_hits):
            if clean not in key_sentences:
                key_sentences.append(clean)

    return {
        "sentiment": sentiment,
        "confidence": confidence,
        "bullish_hits": "、".join(bullish_hits[:8]) if bullish_hits else "",
        "bearish_hits": "、".join(bearish_hits[:8]) if bearish_hits else "",
        "neutral_hits": "、".join(neutral_hits[:5]) if neutral_hits else "",
        "key_sentences": "；".join(key_sentences[:5]),
        "bullish_score": bullish_score,
        "bearish_score": bearish_score,
    }


def _extract_indices(text: str) -> tuple[str, str]:
    """识别文案中提及的指数，返回 (指数列表, 指数观点简述)"""
    found = []
    for m in _MARKET_INDEX_RE.finditer(text):
        idx_name = m.group()
        if idx_name not in found:
            found.append(idx_name)
    # 对主要指数检测方向
    index_views = []
    for idx in found[:5]:
        # 在指数名附近找方向词
        pos = text.find(idx)
        nearby = text[max(0, pos - 50):min(len(text), pos + len(idx) + 50)]
        if _BULLISH_RE.search(nearby) and not _BEARISH_RE.search(nearby):
            index_views.append(f"{idx}↑")
        elif _BEARISH_RE.search(nearby) and not _BULLISH_RE.search(nearby):
            index_views.append(f"{idx}↓")
        else:
            index_views.append(idx)
    return "、".join(found[:8]), "；".join(index_views[:5])


def _extract_market_style(text: str) -> str:
    """识别市场风格"""
    styles = []
    for style, pattern in _STYLE_KEYWORDS_RE.items():
        if pattern.search(text):
            styles.append(style)
    return "、".join(styles) if styles else ""


def _extract_capital_view(text: str) -> str:
    """判断资金面观点"""
    bull = bool(_CAPITAL_BULLISH_RE.search(text))
    bear = bool(_CAPITAL_BEARISH_RE.search(text))
    if bull and not bear:
        return "资金面偏多（放量/流入）"
    elif bear and not bull:
        return "资金面偏空（缩量/流出）"
    elif bull and bear:
        return "资金面分歧"
    return ""


def _extract_policy_view(text: str) -> str:
    """判断政策面观点"""
    bull = bool(_POLICY_BULLISH_RE.search(text))
    bear = bool(_POLICY_BEARISH_RE.search(text))
    if bull and not bear:
        return "政策面偏暖"
    elif bear and not bull:
        return "政策面偏紧"
    elif bull and bear:
        return "政策面分化"
    return ""


def _extract_time_horizon(text: str) -> str:
    """判断时间维度"""
    parts = []
    if _TIME_SHORT_RE.search(text):
        parts.append("短期")
    if _TIME_MEDIUM_RE.search(text):
        parts.append("中期")
    if _TIME_LONG_RE.search(text):
        parts.append("长期")
    return "、".join(parts) if parts else ""


def _extract_sectors(text: str) -> str:
    """识别文案中提及的板块"""
    found = []
    for m in _SECTOR_MENTION_RE.finditer(text):
        s = m.group()
        if s not in found:
            found.append(s)
    return "、".join(found[:10]) if found else ""


def analyze_video_content(desc: str, tags: str, nickname: str,
                          follower_count: int = 0,
                          video_url: str = "",
                          publish_time: str = "") -> dict:
    """
    ★ 分析单条视频文案 — 聚焦整体大盘趋势判断

    核心维度：
      1. 大盘多空倾向 + 置信度
      2. 提及的指数及方向
      3. 市场风格判断（大盘/小盘、价值/成长）
      4. 资金面、政策面判断
      5. 时间维度（短期/中期/长期）
      6. 提及的板块
      7. 提及的个股（辅助）
    """
    empty_result = {
        "博主昵称": nickname,
        "粉丝数量": follower_count,
        "视频文案摘要": "(无文案)" if not desc else desc[:120].replace("\n", " "),
        "话题标签": tags,
        # 大盘分析
        "大盘观点倾向": "无文案" if not desc else "待分析",
        "大盘置信度": "—",
        "大盘核心观点": "",
        "大盘多空关键词": "",
        # 指数
        "提及指数": "",
        "指数观点": "",
        # 市场维度
        "市场风格": "",
        "资金面判断": "",
        "政策面判断": "",
        "时间维度": "",
        # 板块个股
        "提及板块": "",
        "涉及股票": "",
        "股票代码": "",
        # 链接
        "视频链接": video_url,
        "发布时间": publish_time,
    }
    if not desc:
        return empty_result

    desc_clean = desc.replace("\n", " ")

    # ═══ 1. 大盘整体多空分析（★ 核心）═══
    market_sentiment = _analyze_sentiment_fast(desc, 0, "")

    # ═══ 2. 指数识别 ═══
    index_list, index_views = _extract_indices(desc)

    # ═══ 3. 市场风格 ═══
    market_style = _extract_market_style(desc)

    # ═══ 4. 资金面 ═══
    capital_view = _extract_capital_view(desc)

    # ═══ 5. 政策面 ═══
    policy_view = _extract_policy_view(desc)

    # ═══ 6. 时间维度 ═══
    time_horizon = _extract_time_horizon(desc)

    # ═══ 7. 板块 ═══
    sectors = _extract_sectors(desc)

    # ═══ 8. 个股（辅助维度）═══
    stocks = _find_stocks_in_text_fast(desc)
    if stocks:
        stock_names = "、".join(s[0] for s in stocks)
        stock_codes = "、".join(s[1] for s in stocks)
    else:
        stock_names = ""
        stock_codes = ""

    # ═══ 9. 多空关键词 ═══
    bull_str = market_sentiment["bullish_hits"]
    bear_str = market_sentiment["bearish_hits"]
    neutral_str = market_sentiment["neutral_hits"]
    keyword_parts = []
    if bull_str:
        keyword_parts.append(f"📈看多: {bull_str}")
    if bear_str:
        keyword_parts.append(f"📉看空: {bear_str}")
    if neutral_str:
        keyword_parts.append(f"➡️中性: {neutral_str}")

    # 核心观点提取
    core_view = market_sentiment["key_sentences"] or desc_clean[:200]

    return {
        "博主昵称": nickname,
        "粉丝数量": follower_count,
        "视频文案摘要": desc_clean[:120],
        "话题标签": tags,
        # ★ 大盘分析
        "大盘观点倾向": market_sentiment["sentiment"],
        "大盘置信度": market_sentiment["confidence"],
        "大盘核心观点": core_view,
        "大盘多空关键词": "；".join(keyword_parts) if keyword_parts else "",
        # ★ 指数
        "提及指数": index_list,
        "指数观点": index_views,
        # ★ 市场维度
        "市场风格": market_style,
        "资金面判断": capital_view,
        "政策面判断": policy_view,
        "时间维度": time_horizon,
        # ★ 板块个股
        "提及板块": sectors,
        "涉及股票": stock_names,
        "股票代码": stock_codes,
        # 链接
        "视频链接": video_url,
        "发布时间": publish_time,
    }


# ── 批量分析（给 ProcessPoolExecutor 用的顶层函数）──

def _analyze_prediction_batch(video_data_batch: list[dict]) -> list[dict]:
    """★ 批量分析视频 → 判断明日大盘涨跌预测"""
    results = []
    for row in video_data_batch:
        desc = row.get("视频完整发布文案", "")
        result = {
            "发布时间": row.get("发布时间", ""),
            "视频文案摘要": desc[:150].replace("\n", " ") if desc else "",
            "视频网页链接": row.get("视频网页链接", ""),
            "搜索关键词": row.get("搜索关键词", ""),
        }
        if not desc or len(desc) < 10:
            result["明日预测"] = "无内容"
            result["置信度"] = "—"
            result["预测依据"] = ""
            results.append(result)
            continue

        # ★ 预测分析：只判断明天涨/跌/震荡
        bull_score = sum(1 for m in _BULLISH_RE.finditer(desc))
        bear_score = sum(1 for m in _BEARISH_RE.finditer(desc))
        neutral_score = sum(1 for m in _NEUTRAL_RE.finditer(desc))

        # 判断方向
        if bull_score > bear_score + 1:
            prediction = "📈 看涨"
            conf = "高" if bull_score >= 5 else ("中" if bull_score >= 3 else "低")
        elif bear_score > bull_score + 1:
            prediction = "📉 看跌"
            conf = "高" if bear_score >= 5 else ("中" if bear_score >= 3 else "低")
        elif neutral_score > bull_score and neutral_score > bear_score:
            prediction = "➡️ 震荡"
            conf = "中"
        elif bull_score > 0 and bear_score == 0:
            prediction = "📈 偏涨"
            conf = "低"
        elif bear_score > 0 and bull_score == 0:
            prediction = "📉 偏跌"
            conf = "低"
        else:
            prediction = "❓ 无明确方向"
            conf = "低"

        # 提取预测依据
        reasons = []
        # 找包含关键词的关键句子
        for sent in re.split(r"[。！？\n;；]", desc):
            sent = sent.strip()
            if len(sent) < 8:
                continue
            if _BULLISH_RE.search(sent) or _BEARISH_RE.search(sent):
                reasons.append(sent)
            if len(reasons) >= 3:
                break

        result["明日预测"] = prediction
        result["置信度"] = conf
        result["预测依据"] = "；".join(reasons) if reasons else desc[:200]
        # 额外信息
        result["看多关键词数"] = bull_score
        result["看空关键词数"] = bear_score
        result["提及指数"] = _extract_indices(desc)[0]
        result["提及板块"] = _extract_sectors(desc)

        results.append(result)
    return results


def aggregate_predictions(predictions: list[dict]) -> dict:
    """★ 汇总预测结果 → 明日大盘涨跌结论"""
    if not predictions:
        return {}

    # 统计
    bull = sum(1 for p in predictions if "看涨" in p.get("明日预测", "") or "偏涨" in p.get("明日预测", ""))
    bear = sum(1 for p in predictions if "看跌" in p.get("明日预测", "") or "偏跌" in p.get("明日预测", ""))
    neutral = sum(1 for p in predictions if "震荡" in p.get("明日预测", ""))
    unclear = sum(1 for p in predictions if "无明确" in p.get("明日预测", "") or "无内容" in p.get("明日预测", ""))
    high_conf_bull = sum(1 for p in predictions if "看涨" in p.get("明日预测", "") and p.get("置信度") == "高")
    high_conf_bear = sum(1 for p in predictions if "看跌" in p.get("明日预测", "") and p.get("置信度") == "高")

    total = len(predictions)
    valid = total - (sum(1 for p in predictions if "无内容" in p.get("明日预测", "")))

    # ★ 结论
    if bull > bear * 1.3:
        conclusion = f"📈 明日大盘大概率上涨（{bull}看涨 vs {bear}看跌，多头占优）"
    elif bear > bull * 1.3:
        conclusion = f"📉 明日大盘大概率下跌（{bear}看跌 vs {bull}看涨，空头占优）"
    elif abs(bull - bear) <= max(bull, bear) * 0.3 and bull + bear > 0:
        conclusion = f"➡️ 明日大盘大概率震荡（{bull}看涨 vs {bear}看跌，多空均衡）"
    else:
        conclusion = f"❓ 方向不明确（{bull}看涨 vs {bear}看跌，信号不足）"

    # 汇总表
    df_summary = pd.DataFrame([{
        "分析视频总数": total,
        "有效预测数": valid,
        "📈 看涨": bull,
        "看涨占比": f"{bull/valid*100:.1f}%" if valid else "0%",
        "📉 看跌": bear,
        "看跌占比": f"{bear/valid*100:.1f}%" if valid else "0%",
        "➡️ 震荡": neutral,
        "震荡占比": f"{neutral/valid*100:.1f}%" if valid else "0%",
        "高置信看涨": high_conf_bull,
        "高置信看跌": high_conf_bear,
        "多空比": f"{bull}:{bear}" if bear > 0 else f"{bull}:0",
        "★ 预测结论": conclusion,
    }])

    # 看多明细
    bull_details = [p for p in predictions if "看涨" in p.get("明日预测", "") or "偏涨" in p.get("明日预测", "")]
    bull_details.sort(key=lambda x: x.get("看多关键词数", 0), reverse=True)
    df_bull = pd.DataFrame(bull_details[:30]) if bull_details else pd.DataFrame()

    # 看空明细
    bear_details = [p for p in predictions if "看跌" in p.get("明日预测", "") or "偏跌" in p.get("明日预测", "")]
    bear_details.sort(key=lambda x: x.get("看空关键词数", 0), reverse=True)
    df_bear = pd.DataFrame(bear_details[:30]) if bear_details else pd.DataFrame()

    # 板块/指数提及统计
    all_indices: dict[str, int] = {}
    all_sectors: dict[str, int] = {}
    for p in predictions:
        for idx in p.get("提及指数", "").split("、"):
            if idx.strip(): all_indices[idx.strip()] = all_indices.get(idx.strip(), 0) + 1
        for sec in p.get("提及板块", "").split("、"):
            if sec.strip(): all_sectors[sec.strip()] = all_sectors.get(sec.strip(), 0) + 1

    return {
        "预测汇总": df_summary,
        "看多明细": df_bull,
        "看空明细": df_bear,
        "指数提及": all_indices,
        "板块提及": all_sectors,
        "结论": conclusion,
    }


def _print_prediction_conclusion(conclusion: dict, total_videos: int) -> None:
    """★ 打印明日大盘预测最终结论"""
    if not conclusion:
        return

    df = conclusion.get("预测汇总")
    if df is None or len(df) == 0:
        return

    row = df.iloc[0]
    log.info("\n" + "=" * 55)
    log.info("  ★★★ 明日大盘走势预测结论 ★★★")
    log.info("=" * 55)
    log.info("  分析视频总数: %d 条", total_videos)
    log.info("  有效预测: %d 条", row["有效预测数"])
    log.info("  ───────────────────────────")
    log.info("  📈 看涨: %d 条 (%s)", row["📈 看涨"], row["看涨占比"])
    log.info("  📉 看跌: %d 条 (%s)", row["📉 看跌"], row["看跌占比"])
    log.info("  ➡️ 震荡: %d 条 (%s)", row["➡️ 震荡"], row["震荡占比"])
    log.info("  多空比: %s", row["多空比"])
    log.info("  高置信看涨: %d 条 | 高置信看跌: %d 条",
             row["高置信看涨"], row["高置信看跌"])
    log.info("  ───────────────────────────")
    log.info("  ★ 结论: %s", conclusion.get("结论", ""))
    log.info("=" * 55)

    # 打印热点指数和板块
    indices = conclusion.get("指数提及", {})
    if indices:
        top_idx = sorted(indices.items(), key=lambda x: x[1], reverse=True)[:5]
        log.info("  最热指数: %s", " | ".join(f"{k}({v})" for k, v in top_idx))

    sectors = conclusion.get("板块提及", {})
    if sectors:
        top_sec = sorted(sectors.items(), key=lambda x: x[1], reverse=True)[:5]
        log.info("  最热板块: %s", " | ".join(f"{k}({v})" for k, v in top_sec))


# ==================== 阶段 4: 观点汇总（继承自原版） ====================

def aggregate_opinions(opinions: list[dict]) -> dict[str, pd.DataFrame]:
    """
    ★ 汇总博主观点 — 聚焦大盘趋势分析

    生成 sheet:
      - 大盘情绪概览: 看多/看空/中性 人数分布
      - 博主大盘观点明细: 每位博主的大盘判断
      - 指数多空分布: 各指数的多空提及
      - 板块热度: 板块提及频率 + 情绪
      - 市场风格共识: 大盘蓝筹/小盘成长等
      - 个股观点: 股票维度观点
      - 一致看多/看空大盘: 明确看多/看空大盘的博主
    """
    if not opinions:
        log.warning("无观点数据可汇总")
        return {}

    # ═══ 1. 大盘情绪统计 ═══
    sentiment_counts: dict[str, int] = {"看多": 0, "看空": 0, "中性/震荡": 0, "无明确观点": 0}
    high_conf_bull: list[dict] = []  # 高置信度看多博主
    high_conf_bear: list[dict] = []

    for op in opinions:
        s = op.get("大盘观点倾向", "无明确观点")
        sentiment_counts[s] = sentiment_counts.get(s, 0) + 1
        if s == "看多" and op.get("大盘置信度") == "高":
            high_conf_bull.append(op)
        if s == "看空" and op.get("大盘置信度") == "高":
            high_conf_bear.append(op)

    total = len(opinions)
    bull_pct = sentiment_counts["看多"] / total * 100 if total else 0
    bear_pct = sentiment_counts["看空"] / total * 100 if total else 0
    neutral_pct = sentiment_counts.get("中性/震荡", 0) / total * 100 if total else 0

    market_mood = "偏多" if bull_pct > bear_pct + 10 else (
        "偏空" if bear_pct > bull_pct + 10 else (
            "多空均衡" if abs(bull_pct - bear_pct) <= 10 else "分歧较大"))

    df_sentiment = pd.DataFrame([{
        "总样本": total,
        "看多大盘": sentiment_counts["看多"],
        "看多大盘占比": f"{bull_pct:.1f}%",
        "看空大盘": sentiment_counts["看空"],
        "看空大盘占比": f"{bear_pct:.1f}%",
        "中性震荡": sentiment_counts.get("中性/震荡", 0),
        "中性占比": f"{neutral_pct:.1f}%",
        "无明确观点": sentiment_counts.get("无明确观点", 0),
        "高置信看多人": len(high_conf_bull),
        "高置信看空人": len(high_conf_bear),
        "市场情绪判断": market_mood,
    }])

    # ═══ 2. 博主大盘观点明细 ═══
    blogger_rows = []
    for op in opinions:
        blogger_rows.append({
            "博主昵称": op.get("博主昵称", ""),
            "粉丝数量": op.get("粉丝数量", 0),
            "大盘观点": op.get("大盘观点倾向", ""),
            "置信度": op.get("大盘置信度", ""),
            "提及指数": op.get("提及指数", ""),
            "指数观点": op.get("指数观点", ""),
            "市场风格": op.get("市场风格", ""),
            "资金面判断": op.get("资金面判断", ""),
            "政策面判断": op.get("政策面判断", ""),
            "时间维度": op.get("时间维度", ""),
            "提及板块": op.get("提及板块", ""),
            "核心观点": (op.get("大盘核心观点", "") or "")[:150],
            "视频链接": op.get("视频链接", ""),
            "发布时间": op.get("发布时间", ""),
        })
    df_bloggers = pd.DataFrame(blogger_rows)

    # ═══ 3. 指数多空分布 ═══
    index_stats: dict[str, dict] = {}
    for op in opinions:
        idx_str = op.get("提及指数", "")
        if not idx_str:
            continue
        for idx in idx_str.split("、"):
            idx = idx.strip()
            if not idx:
                continue
            if idx not in index_stats:
                index_stats[idx] = {"提及次数": 0, "看多": 0, "看空": 0}
            index_stats[idx]["提及次数"] += 1
            sentiment = op.get("大盘观点倾向", "")
            if "看多" in sentiment:
                index_stats[idx]["看多"] += 1
            elif "看空" in sentiment:
                index_stats[idx]["看空"] += 1

    index_rows = []
    for idx, data in sorted(index_stats.items(), key=lambda x: x[1]["提及次数"], reverse=True):
        mention = data["提及次数"]
        bull = data["看多"]
        bear = data["看空"]
        mood = "偏多" if bull > bear else ("偏空" if bear > bull else "中性")
        index_rows.append({
            "指数": idx, "提及次数": mention,
            "看多提及": bull, "看空提及": bear,
            "情绪倾向": mood,
        })
    df_index = pd.DataFrame(index_rows)

    # ═══ 4. 板块热度 ═══
    sector_stats: dict[str, dict] = {}
    for op in opinions:
        sec_str = op.get("提及板块", "")
        if not sec_str:
            continue
        sentiment = op.get("大盘观点倾向", "")
        for sec in sec_str.split("、"):
            sec = sec.strip()
            if not sec:
                continue
            if sec not in sector_stats:
                sector_stats[sec] = {"提及次数": 0, "看多": 0, "看空": 0}
            sector_stats[sec]["提及次数"] += 1
            if "看多" in sentiment:
                sector_stats[sec]["看多"] += 1
            elif "看空" in sentiment:
                sector_stats[sec]["看空"] += 1

    sector_rows = []
    for sec, data in sorted(sector_stats.items(), key=lambda x: x[1]["提及次数"], reverse=True):
        mention = data["提及次数"]
        bull = data["看多"]
        bear = data["看空"]
        mood = "偏多" if bull > bear else ("偏空" if bear > bull else "中性")
        sector_rows.append({
            "板块": sec, "提及次数": mention,
            "看多": bull, "看空": bear,
            "情绪倾向": mood,
        })
    df_sector = pd.DataFrame(sector_rows)

    # ═══ 5. 市场风格共识 ═══
    style_counts: dict[str, int] = {}
    for op in opinions:
        style_str = op.get("市场风格", "")
        if style_str:
            for s in style_str.split("、"):
                s = s.strip()
                if s:
                    style_counts[s] = style_counts.get(s, 0) + 1
    df_style = pd.DataFrame(
        [{"市场风格": k, "提及次数": v} for k, v in sorted(style_counts.items(), key=lambda x: x[1], reverse=True)]
    )

    # ═══ 6. 个股观点（辅助维度，保留原逻辑）═══
    stock_views: dict[str, dict] = {}
    for op in opinions:
        stock_names = op.get("涉及股票", "")
        if not stock_names:
            continue
        nickname = op.get("博主昵称", "")
        view_text = op.get("大盘核心观点", "")
        for sname in stock_names.split("、"):
            sname = sname.strip()
            if not sname or sname not in STOCK_DICT:
                continue
            if sname not in stock_views:
                stock_views[sname] = {
                    "code": STOCK_DICT.get(sname, ""),
                    "看多": [], "看空": [], "中性": [], "无明确观点": [],
                }
            cat = op.get("大盘观点倾向", "无明确观点")
            cat = cat if cat in stock_views[sname] else "无明确观点"
            stock_views[sname][cat].append({
                "博主": nickname, "观点": (view_text or "")[:120]
            })

    stock_rows = []
    for sname, data in sorted(stock_views.items(),
                               key=lambda x: len(x[1]["看多"]) + len(x[1]["看空"]),
                               reverse=True):
        bull_n = len(data["看多"])
        bear_n = len(data["看空"])
        neut_n = len(data["中性"])
        total = bull_n + bear_n + neut_n + len(data["无明确观点"])

        if bull_n > bear_n and bull_n > neut_n:
            mainstream = "看多为主"
        elif bear_n > bull_n and bear_n > neut_n:
            mainstream = "看空为主"
        elif neut_n > bull_n and neut_n > bear_n:
            mainstream = "中性观望"
        else:
            mainstream = "分歧较大" if bull_n > 0 and bear_n > 0 else "关注度低"

        rep_bloggers = []
        for cat in ["看多", "看空", "中性"]:
            for item in data[cat][:2]:
                tag = {"看多": "📈", "看空": "📉", "中性": "➡️"}.get(cat, "")
                rep_bloggers.append(f"{tag}{item['博主']}")

        stock_rows.append({
            "股票名称": sname, "股票代码": data["code"],
            "提及次数": total, "看多人数": bull_n,
            "看空人数": bear_n, "中性人数": neut_n,
            "主流倾向": mainstream,
            "代表性博主": "、".join(rep_bloggers[:8]),
        })

    df_stock = pd.DataFrame(stock_rows)
    df_top_stock = df_stock.head(20).copy() if len(df_stock) > 0 else pd.DataFrame()

    bullish_stocks = df_stock[(df_stock["看多人数"] >= 2) & (df_stock["看空人数"] == 0)] \
        .sort_values("看多人数", ascending=False) if len(df_stock) > 0 else pd.DataFrame()
    bearish_stocks = df_stock[(df_stock["看空人数"] >= 2) & (df_stock["看多人数"] == 0)] \
        .sort_values("看空人数", ascending=False) if len(df_stock) > 0 else pd.DataFrame()
    divergent_stocks = df_stock[(df_stock["看多人数"] > 0) & (df_stock["看空人数"] > 0)] \
        .sort_values("提及次数", ascending=False) if len(df_stock) > 0 else pd.DataFrame()

    # ═══ 7. 一致看多/看空大盘的博主 ═══
    df_bull_bloggers = pd.DataFrame(high_conf_bull)[["博主昵称", "大盘核心观点", "视频链接"]] \
        if high_conf_bull else pd.DataFrame()
    df_bear_bloggers = pd.DataFrame(high_conf_bear)[["博主昵称", "大盘核心观点", "视频链接"]] \
        if high_conf_bear else pd.DataFrame()

    return {
        # ★ 大盘情绪
        "大盘情绪概览": df_sentiment,
        "博主大盘观点明细": df_bloggers,
        # ★ 指数
        "指数多空分布": df_index,
        # ★ 板块/风格
        "板块热度": df_sector,
        "市场风格共识": df_style,
        # ★ 个股（辅助）
        "个股观点汇总": df_stock,
        "最受关注个股TOP20": df_top_stock,
        "一致看多个股": bullish_stocks,
        "一致看空个股": bearish_stocks,
        "最多分歧个股": divergent_stocks,
        # ★ 大盘一致观点
        "一致看多大盘博主": df_bull_bloggers,
        "一致看空大盘博主": df_bear_bloggers,
    }


# ==================== 主流程 ====================

async def main() -> None:
    start_time = time.time()

    ckpt = CheckpointManager(cfg.checkpoint_dir) if cfg.enable_checkpoint else None

    log.info("=" * 50)
    log.info("明日大盘走势预测 — 抖音视频分析")
    log.info("  关键词: %s + %d 个备选 | 目标: %d 条视频 | 并发: %d",
             cfg.search_keyword, len(cfg.search_fallback_keywords),
             cfg.target_video_count, cfg.max_concurrent_authors)
    log.info("=" * 50)

    # ── 启动浏览器 ──
    system_chrome_dir = os.path.expandvars(r"%LOCALAPPDATA%\Google\Chrome\User Data")

    if cfg.copy_chrome_profile and os.path.isdir(system_chrome_dir):
        cfg.chrome_profile_dir = _copy_chrome_profile(system_chrome_dir)
    elif os.path.isdir(system_chrome_dir):
        cfg.chrome_profile_dir = system_chrome_dir
    else:
        cfg.chrome_profile_dir = None

    async with async_playwright() as p:
        launch_args = [
            "--disable-blink-features=AutomationControlled",
            "--mute-audio", "--no-first-run",
            "--no-default-browser-check",
            "--disable-features=TranslateUI",
            "--disable-extensions",
        ]

        if cfg.chrome_profile_dir:
            try:
                log.info("正在启动 Chromium（使用用户数据）…")
                context = await p.chromium.launch_persistent_context(
                    user_data_dir=cfg.chrome_profile_dir,
                    headless=cfg.headless,
                    user_agent=cfg.user_agent,
                    viewport={"width": cfg.viewport_width, "height": cfg.viewport_height},
                    args=launch_args,
                )
            except Exception as e:
                log.warning("无法使用用户数据启动: %s，使用内置 Chromium…", str(e)[:80])
                browser = await p.chromium.launch(
                    headless=cfg.headless,
                    args=launch_args + ["--no-sandbox", "--disable-dev-shm-usage"],
                )
                context = await browser.new_context(
                    user_agent=cfg.user_agent,
                    viewport={"width": cfg.viewport_width, "height": cfg.viewport_height},
                )
        else:
            browser = await p.chromium.launch(
                headless=cfg.headless,
                args=launch_args + ["--no-sandbox", "--disable-dev-shm-usage"],
            )
            context = await browser.new_context(
                user_agent=cfg.user_agent,
                viewport={"width": cfg.viewport_width, "height": cfg.viewport_height},
            )

        # 注入反检测
        await context.add_init_script(STEALTH_JS)
        log.info("✓ 已注入反检测脚本")

        # 打开主页面
        main_page: Page = await context.new_page()
        await main_page.goto("https://www.douyin.com", wait_until="domcontentloaded", timeout=30000)

        # ── 等待 60 秒让用户登录 ──
        log.info("=" * 50)
        log.info("⏳ 等待 60 秒，请趁现在登录抖音…")
        log.info("   脚本将在 %s 自动开始采集",
                 datetime.now().strftime("%H:%M:%S"))
        for remaining in range(60, 0, -5):
            if _shutdown_flag:
                break
            await asyncio.sleep(5)
            try:
                current_url = main_page.url
                if "douyin.com" not in current_url:
                    await main_page.goto("https://www.douyin.com",
                                        wait_until="commit", timeout=15000)
                    await asyncio.sleep(1)
                login_ok_str = await main_page.evaluate(
                    "() => window.localStorage.getItem('HasUserLogin')"
                )
                if login_ok_str == "1":
                    log.info("  ✓ 已检测到登录（剩余 %d 秒），继续等待…", remaining)
            except Exception:
                pass
        if not _shutdown_flag:
            log.info("  倒计时结束，开始采集！")
        log.info("=" * 50)

        if _shutdown_flag:
            await context.close()
            return

        # 确保页面在抖音（倒计时期间可能被导航走）
        if "douyin.com" not in main_page.url:
            await main_page.goto("https://www.douyin.com",
                                wait_until="domcontentloaded", timeout=15000)
            await asyncio.sleep(2)

        # ════════════════════════════════════════════════════════
        # 阶段 1: ★ 并行搜索视频（多页面同时搜，极速采集）
        # ════════════════════════════════════════════════════════
        all_keywords = [cfg.search_keyword] + cfg.search_fallback_keywords
        all_video_data: list[dict] = []
        seen_descs: set[str] = set()
        # 锁保护共享数据结构
        _lock = asyncio.Lock()

        async def _search_one_keyword(kw: str) -> int:
            """在独立页面中搜索一个关键词，返回新增视频数"""
            if _shutdown_flag or len(all_video_data) >= cfg.target_video_count:
                return 0
            search_page = await context.new_page()
            try:
                search_videos, _ = await search_videos_via_browser(
                    search_page, kw, cfg.target_video_count, ckpt
                )
                new_count = 0
                async with _lock:
                    for v in search_videos:
                        desc = v.get("视频完整发布文案", "")
                        if not desc or desc in seen_descs:
                            continue
                        seen_descs.add(desc)
                        v["搜索关键词"] = kw
                        all_video_data.append(v)
                        new_count += 1
                if new_count:
                    log.info("  「%s」: +%d 条（累计 %d）", kw, new_count, len(all_video_data))
                return new_count
            finally:
                await search_page.close()

        # ★ 并行搜索：每次 cfg.parallel_search 个关键词同时进行
        log.info("\n[阶段 1/3] 并行搜索 %d 个关键词（%d 路并发）…",
                 len(all_keywords), cfg.parallel_search)
        for batch_start in range(0, len(all_keywords), cfg.parallel_search):
            if _shutdown_flag:
                break
            if len(all_video_data) >= cfg.target_video_count:
                break
            batch = all_keywords[batch_start:batch_start + cfg.parallel_search]
            await asyncio.gather(*[_search_one_keyword(kw) for kw in batch])
            log.info("  已搜 %d/%d 关键词，累计 %d 条视频",
                     min(batch_start + cfg.parallel_search, len(all_keywords)),
                     len(all_keywords), len(all_video_data))

        await context.close()

        if not all_video_data:
            log.error("未搜索到任何视频！")
            return

        # 全局排序：新发布优先
        if cfg.sort_by_time:
            all_video_data.sort(key=lambda x: x.get("发布时间", ""), reverse=True)

        # ★ 时效性过滤：只保留最近 3 天
        cutoff = datetime.now() - timedelta(days=3)
        cutoff_str = cutoff.strftime("%Y-%m-%d")
        before_time = len(all_video_data)
        all_video_data = [
            d for d in all_video_data
            if d.get("发布时间", "") >= cutoff_str
        ]
        log.info("\n✓ 视频采集完成: %d 条（时效过滤: %d→%d，只保留 %s 之后）",
                 len(all_video_data), before_time, len(all_video_data), cutoff_str)
        times = [d.get("发布时间", "") for d in all_video_data if d.get("发布时间")]
        if times:
            log.info("  时间范围: %s ~ %s", times[-1][:16] if times else "?", times[0][:16] if times else "?")

    if _shutdown_flag:
        log.warning("用户中断，已保存进度")
        return

    if not all_video_data:
        log.warning("未采集到任何数据")
        return

    # ════════════════════════════════════════════════════════════
    # 阶段 2: 分析每一条视频，判断明日涨跌
    # ════════════════════════════════════════════════════════════
    log.info("\n[阶段 2/3] 分析 %d 条视频，判断明日大盘涨跌…", len(all_video_data))

    batch_size = cfg.sentiment_batch_size
    batches = [all_video_data[i:i + batch_size] for i in range(0, len(all_video_data), batch_size)]

    loop = asyncio.get_running_loop()
    predictions: list[dict] = []
    with ProcessPoolExecutor(max_workers=cfg.sentiment_workers) as pool:
        futures = [loop.run_in_executor(pool, _analyze_prediction_batch, batch) for batch in batches]
        completed = 0
        for future in asyncio.as_completed(futures):
            batch_results = await future
            predictions.extend(batch_results)
            completed += 1
            if completed % 4 == 0 or completed == len(batches):
                log.info("  分析: %d/%d 批 (%d条, %.0f%%)",
                         completed, len(batches), len(predictions),
                         completed / len(batches) * 100)

    # ════════════════════════════════════════════════════════════
    # 阶段 3: 汇总预测结论
    # ════════════════════════════════════════════════════════════
    log.info("\n[阶段 3/3] 汇总预测结论…")
    conclusion = aggregate_predictions(predictions)

    # ── 保存结果 ──
    save_to_excel(predictions, cfg.output_excel)
    save_to_excel(all_video_data, cfg.output_raw_excel)

    if conclusion is not None and len(conclusion) > 0:
        with pd.ExcelWriter(cfg.output_summary_excel, engine="openpyxl") as writer:
            conclusion["预测汇总"].to_excel(writer, sheet_name="预测汇总", index=False)
            if len(conclusion.get("看多明细", pd.DataFrame())) > 0:
                conclusion["看多明细"].to_excel(writer, sheet_name="看多明细", index=False)
            if len(conclusion.get("看空明细", pd.DataFrame())) > 0:
                conclusion["看空明细"].to_excel(writer, sheet_name="看空明细", index=False)
        log.info("预测结论已保存 → %s", cfg.output_summary_excel)

    # ── ★ 打印核心结论 ──
    _print_prediction_conclusion(conclusion, len(all_video_data))

    # ── 清理 ──
    if ckpt:
        ckpt.clear_all(cfg.search_keyword)
        log.info("✓ 断点已清理")

    if cfg.copy_chrome_profile and cfg.chrome_profile_dir:
        tmp_root = os.path.join(os.environ.get("TEMP", os.path.expanduser("~")),
                                "douyin_chrome_profile_v2")
        if cfg.chrome_profile_dir == tmp_root and os.path.exists(tmp_root):
            try:
                shutil.rmtree(tmp_root, ignore_errors=True)
                log.info("已清理临时 Chrome 配置目录")
            except Exception:
                pass

    elapsed = time.time() - start_time
    log.info("\n分析完成 | 视频: %d 条 | 耗时: %.1f 分钟",
             len(all_video_data), elapsed / 60)
    log.info("  预测明细: %s", cfg.output_excel)
    log.info("  预测结论: %s", cfg.output_summary_excel)


if __name__ == "__main__":
    asyncio.run(main())
